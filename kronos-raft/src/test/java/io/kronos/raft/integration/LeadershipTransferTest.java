package io.kronos.raft.integration;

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
 * Integration tests for Item 33 — leadership transfer via TimeoutNow RPC.
 */
class LeadershipTransferTest {

    @TempDir
    Path tmpDir;

    private final List<NodeHandle> cluster = new ArrayList<>();

    @AfterEach
    void tearDown() {
        for (NodeHandle h : cluster) {
            h.shutdown();
        }
    }

    @Test
    void transferLeadershipCausesNewLeaderElected() throws Exception {
        startCluster(3);
        NodeHandle leader = waitForLeader(4000);

        // Choose a follower as the transfer target
        NodeHandle target = cluster.stream()
            .filter(h -> !h.equals(leader))
            .findFirst().orElseThrow();

        // Initiate leadership transfer — should complete without throwing
        Boolean sent = leader.node.transferLeadership(target.node.id())
            .get(5, TimeUnit.SECONDS);
        assertThat(sent).isTrue();

        // After transfer the original leader should step down
        // (it sends the TimeoutNow and immediately transitions to follower)
        long deadline = System.currentTimeMillis() + 3000;
        while (System.currentTimeMillis() < deadline && leader.node.role() == RaftRole.LEADER) {
            Thread.sleep(20);
        }
        assertThat(leader.node.role())
            .as("transferring leader must step down")
            .isNotEqualTo(RaftRole.LEADER);

        // A new leader must eventually emerge
        NodeHandle newLeader = waitForLeaderExcluding(3000, leader);
        assertThat(newLeader).isNotNull();
    }

    @Test
    void transferLeadershipFailsWhenNotLeader() throws Exception {
        startCluster(3);
        NodeHandle leader = waitForLeader(4000);
        NodeHandle follower = cluster.stream()
            .filter(h -> !h.equals(leader))
            .findFirst().orElseThrow();

        // A follower cannot initiate a transfer
        CompletableFuture<Boolean> f = follower.node.transferLeadership(leader.node.id());
        assertThatThrownBy(() -> f.get(2, TimeUnit.SECONDS))
            .isInstanceOf(ExecutionException.class)
            .cause()
            .isInstanceOf(io.kronos.raft.core.NotLeaderException.class);
    }

    @Test
    void transferLeadershipFailsForUnknownTarget() throws Exception {
        startCluster(3);
        NodeHandle leader = waitForLeader(4000);

        CompletableFuture<Boolean> f = leader.node.transferLeadership(NodeId.of("unknown-node"));
        assertThatThrownBy(() -> f.get(2, TimeUnit.SECONDS))
            .isInstanceOf(ExecutionException.class)
            .cause()
            .isInstanceOf(IllegalArgumentException.class);
    }

    // -----------------------------------------------------------------------

    private void startCluster(int size) throws IOException, InterruptedException {
        List<NodeId> ids = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            ids.add(NodeId.of("node-" + i));
        }

        List<NioServer>                servers     = new ArrayList<>();
        List<RpcDispatcher>            dispatchers = new ArrayList<>();
        List<ScheduledExecutorService> threads     = new ArrayList<>();

        for (int i = 0; i < size; i++) {
            final String nodeName = ids.get(i).value();
            ScheduledExecutorService rt = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "raft-" + nodeName);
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
            Thread t = new Thread(servers.get(i), "srv-" + ids.get(i).value());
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

            Path dataDir = tmpDir.resolve(myId.value());
            RaftNode node = new RaftNode(myId, peers, channels, dispatchers.get(i),
                new InMemoryRaftLog(), dataDir, 150, 300, 50, threads.get(i));

            cluster.add(new NodeHandle(servers.get(i), threads.get(i), channels, node));
        }

        for (NodeHandle h : cluster) {
            for (RpcChannel ch : h.channels.values()) ch.connect();
        }
        Thread.sleep(50);
        for (NodeHandle h : cluster) h.node.start();
    }

    private NodeHandle waitForLeader(long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (NodeHandle h : cluster) {
                if (h.node.role() == RaftRole.LEADER) return h;
            }
            Thread.sleep(20);
        }
        fail("No leader within " + timeoutMs + " ms");
        return null;
    }

    private NodeHandle waitForLeaderExcluding(long timeoutMs, NodeHandle excluded)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (NodeHandle h : cluster) {
                if (!h.equals(excluded) && h.node.role() == RaftRole.LEADER) return h;
            }
            Thread.sleep(20);
        }
        return null;
    }

    static final class NodeHandle {
        final NioServer                server;
        final ScheduledExecutorService raftThread;
        final Map<NodeId, RpcChannel>  channels;
        final RaftNode                 node;

        NodeHandle(NioServer server, ScheduledExecutorService raftThread,
                   Map<NodeId, RpcChannel> channels, RaftNode node) {
            this.server     = server;
            this.raftThread = raftThread;
            this.channels   = channels;
            this.node       = node;
        }

        void shutdown() {
            node.stop();
            try { server.close(); } catch (java.io.IOException ignored) {}
            raftThread.shutdownNow();
        }
    }
}
