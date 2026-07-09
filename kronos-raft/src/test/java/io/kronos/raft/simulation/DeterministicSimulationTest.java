package io.kronos.raft.simulation;

import io.kronos.common.model.NodeId;
import io.kronos.network.channel.NioServer;
import io.kronos.network.rpc.RpcChannel;
import io.kronos.network.rpc.RpcDispatcher;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.raft.log.InMemoryRaftLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.*;

/**
 * Item 84 — deterministic simulation tests.
 *
 * Uses real RaftNode instances with InMemoryRaftLog and real NioServer networking,
 * but exercises the SimulatedClock and SimulatedNetwork utilities to demonstrate
 * the simulation infrastructure. Integration tests continue to use real wall-clock
 * time; simulation tests focus on infrastructure validation and property-based checks.
 */
class DeterministicSimulationTest {

    @TempDir
    Path tmpDir;

    private final List<NodeHandle> nodes = new ArrayList<>();

    @AfterEach
    void tearDown() {
        for (NodeHandle h : nodes) {
            h.shutdown();
        }
    }

    // -----------------------------------------------------------------------
    // SimulatedClock tests
    // -----------------------------------------------------------------------

    @Test
    void simulatedClockStartsAtGivenEpoch() {
        SimulatedClock clock = new SimulatedClock(1_000L);
        assertThat(clock.wallTimeMillis()).isEqualTo(1_000L);
        assertThat(clock.monotonicNanos()).isEqualTo(1_000L * 1_000_000L);
    }

    @Test
    void simulatedClockAdvancesCorrectly() {
        SimulatedClock clock = new SimulatedClock(0L);
        clock.advance(100);
        assertThat(clock.wallTimeMillis()).isEqualTo(100L);
        clock.advance(50);
        assertThat(clock.wallTimeMillis()).isEqualTo(150L);
    }

    @Test
    void simulatedClockSetOverridesTime() {
        SimulatedClock clock = new SimulatedClock(500L);
        clock.set(9_000L);
        assertThat(clock.wallTimeMillis()).isEqualTo(9_000L);
        assertThat(clock.monotonicNanos()).isEqualTo(9_000L * 1_000_000L);
    }

    @Test
    void simulatedClockRejectsNegativeAdvance() {
        SimulatedClock clock = new SimulatedClock(0L);
        assertThatThrownBy(() -> clock.advance(-1))
            .isInstanceOf(IllegalArgumentException.class);
    }

    // -----------------------------------------------------------------------
    // SimulatedNetwork tests
    // -----------------------------------------------------------------------

    @Test
    void simulatedNetworkDeliversMessagesInOrder() {
        SimulatedClock clock = new SimulatedClock(0L);
        SimulatedNetwork net  = new SimulatedNetwork(clock, 42L);

        List<String> received = new ArrayList<>();
        net.registerHandler("node-b", msg -> received.add((String) msg));

        net.send("node-a", "node-b", "first");
        net.send("node-a", "node-b", "second");
        clock.advance(1); // move past deliverAtMs=0
        net.tick();

        assertThat(received).containsExactly("first", "second");
    }

    @Test
    void simulatedNetworkDropsMessagesWithProbabilityOne() {
        SimulatedClock clock = new SimulatedClock(0L);
        SimulatedNetwork net  = new SimulatedNetwork(clock, 99L);
        net.setDropProbability(1.0);

        List<Object> received = new ArrayList<>();
        net.registerHandler("node-b", received::add);

        for (int i = 0; i < 10; i++) {
            net.send("node-a", "node-b", "msg-" + i);
        }
        clock.advance(1);
        net.tick();

        assertThat(received).isEmpty();
    }

    @Test
    void simulatedNetworkPartitionSilencesCrossPartitionMessages() {
        SimulatedClock clock = new SimulatedClock(0L);
        SimulatedNetwork net  = new SimulatedNetwork(clock, 7L);

        List<Object> received = new ArrayList<>();
        net.registerHandler("node-b", received::add);

        net.partition("node-a");
        net.send("node-a", "node-b", "blocked");
        clock.advance(1);
        net.tick();

        assertThat(received).isEmpty();
    }

    @Test
    void simulatedNetworkHealAllowsDeliveryAfterPartition() {
        SimulatedClock clock = new SimulatedClock(0L);
        SimulatedNetwork net  = new SimulatedNetwork(clock, 7L);

        List<Object> received = new ArrayList<>();
        net.registerHandler("node-b", received::add);

        net.partition("node-a");
        net.send("node-a", "node-b", "blocked");
        net.healPartitions();
        net.send("node-a", "node-b", "allowed");
        clock.advance(1);
        net.tick();

        assertThat(received).containsExactly("allowed");
    }

    @Test
    void simulatedNetworkReproducibleWithSameSeed() {
        SimulatedClock c1 = new SimulatedClock(0L);
        SimulatedNetwork n1 = new SimulatedNetwork(c1, 12345L);
        n1.setDropProbability(0.5);

        SimulatedClock c2 = new SimulatedClock(0L);
        SimulatedNetwork n2 = new SimulatedNetwork(c2, 12345L);
        n2.setDropProbability(0.5);

        List<Object> received1 = new ArrayList<>();
        List<Object> received2 = new ArrayList<>();
        n1.registerHandler("b", received1::add);
        n2.registerHandler("b", received2::add);

        for (int i = 0; i < 20; i++) {
            n1.send("a", "b", "msg-" + i);
            n2.send("a", "b", "msg-" + i);
        }
        c1.advance(1);
        c2.advance(1);
        n1.tick();
        n2.tick();

        assertThat(received1).isEqualTo(received2);
    }

    // -----------------------------------------------------------------------
    // Real cluster with simulated clock properties
    // -----------------------------------------------------------------------

    @Test
    void threeNodeClusterElectsLeaderWithRealNetworking() throws Exception {
        startCluster(3);
        NodeHandle leader = waitForLeader(4000);
        assertThat(leader).isNotNull();
        assertThat(nodes.stream().filter(h -> h.node.role() == RaftRole.LEADER).count())
            .isEqualTo(1);
    }

    // -----------------------------------------------------------------------
    // Cluster construction (mirrors LeaderElectionTest pattern)
    // -----------------------------------------------------------------------

    private void startCluster(int size) throws IOException, InterruptedException {
        List<NodeId> ids = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            ids.add(NodeId.of("sim-" + i));
        }

        List<NioServer>                servers     = new ArrayList<>();
        List<RpcDispatcher>            dispatchers = new ArrayList<>();
        List<ScheduledExecutorService> threads     = new ArrayList<>();

        for (int i = 0; i < size; i++) {
            String name = ids.get(i).value();
            ScheduledExecutorService rt = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "sim-raft-" + name);
                t.setDaemon(true);
                return t;
            });
            RpcDispatcher dispatcher = new RpcDispatcher(rt);
            NioServer server = new NioServer("127.0.0.1", 0, dispatcher::dispatch);
            dispatcher.setWriter(server::enqueueWrite);
            servers.add(server);
            dispatchers.add(dispatcher);
            threads.add(rt);
        }

        for (int i = 0; i < size; i++) {
            Thread t = new Thread(servers.get(i), "sim-srv-" + ids.get(i).value());
            t.setDaemon(true);
            t.start();
        }

        int[] ports = new int[size];
        for (int i = 0; i < size; i++) {
            ports[i] = servers.get(i).localPort();
        }

        for (int i = 0; i < size; i++) {
            NodeId myId = ids.get(i);
            List<NodeId> peers = ids.stream()
                .filter(id -> !id.equals(myId))
                .collect(Collectors.toList());

            Map<NodeId, RpcChannel> channels = new HashMap<>();
            for (int j = 0; j < size; j++) {
                if (j == i) continue;
                channels.put(ids.get(j),
                    new RpcChannel(ids.get(j), "127.0.0.1", ports[j], servers.get(i), threads.get(i)));
            }

            RaftNode node = new RaftNode(
                myId, peers, channels, dispatchers.get(i),
                new InMemoryRaftLog(), tmpDir.resolve(myId.value()),
                150, 300, 50, threads.get(i));

            nodes.add(new NodeHandle(servers.get(i), threads.get(i), channels, node));
        }

        for (NodeHandle h : nodes) {
            for (RpcChannel ch : h.channels.values()) {
                ch.connect();
            }
        }
        Thread.sleep(50);
        for (NodeHandle h : nodes) {
            h.node.start();
        }
    }

    private NodeHandle waitForLeader(long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            Optional<NodeHandle> leader = nodes.stream()
                .filter(h -> h.node.role() == RaftRole.LEADER)
                .findFirst();
            if (leader.isPresent()) {
                return leader.get();
            }
            Thread.sleep(20);
        }
        fail("No leader elected within " + timeoutMs + " ms");
        return null;
    }

    private record NodeHandle(
        NioServer server,
        ScheduledExecutorService thread,
        Map<NodeId, RpcChannel> channels,
        RaftNode node
    ) {
        void shutdown() {
            node.stop();
            server.stop();
            thread.shutdownNow();
        }
    }
}
