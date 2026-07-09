package io.kronos.raft.integration;

import io.kronos.common.model.NodeId;
import io.kronos.network.channel.NioServer;
import io.kronos.network.rpc.RpcChannel;
import io.kronos.network.rpc.RpcDispatcher;
import io.kronos.raft.core.NotLeaderException;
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
 * Verifies the linearizable-read leadership confirmation (ReadIndex) added to
 * {@link RaftNode#confirmLeadership()}: a leader must reach a quorum of fresh
 * heartbeat acks before a read is served, so a partitioned former leader cannot
 * serve stale data.
 */
class ReadIndexConfirmationTest {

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
    void leaderConfirmsLeadershipWithQuorum() throws Exception {
        startCluster(3);
        NodeHandle leader = waitForLeader(3000);

        // ReadIndex new-leader barrier: the leader must commit a current-term entry
        // before its commitIndex is a safe read bound. Commit one write first.
        leader.node.appendCommand("k=v".getBytes()).get(3, TimeUnit.SECONDS);

        // A healthy leader collects a quorum of heartbeat acks and confirms quickly.
        leader.node.confirmLeadership().get(2, TimeUnit.SECONDS);
    }

    @Test
    void freshLeaderBlocksReadUntilCurrentTermCommit() throws Exception {
        startCluster(3);
        NodeHandle leader = waitForLeader(3000);

        // Before the leader commits any current-term entry, the inherited commitIndex
        // is not a safe read bound (Figure-8 / Leader Completeness): a prior-term acked
        // write may sit above it. The read must NOT be served — it times out as
        // NotLeaderException rather than risk returning stale data.
        CompletableFuture<Void> early = leader.node.confirmLeadership();
        assertThatThrownBy(() -> early.get(3, TimeUnit.SECONDS))
            .isInstanceOf(ExecutionException.class)
            .cause()
            .isInstanceOf(NotLeaderException.class);

        // After a current-term commit the barrier lifts and reads confirm normally.
        leader.node.appendCommand("k=v".getBytes()).get(3, TimeUnit.SECONDS);
        leader.node.confirmLeadership().get(2, TimeUnit.SECONDS);
    }

    @Test
    void readParkedBeforeBarrierCompletesWhenWriteCommits() throws Exception {
        startCluster(3);
        NodeHandle leader = waitForLeader(3000);

        // Register a read while the barrier is still unmet, then commit a write. The
        // parked read must complete once the current-term commit lifts the barrier,
        // proving liveness for reads that race just ahead of the first write.
        CompletableFuture<Void> read = leader.node.confirmLeadership();
        leader.node.appendCommand("k=v".getBytes()).get(3, TimeUnit.SECONDS);
        read.get(2, TimeUnit.SECONDS); // must not throw
    }

    @Test
    void singleNodeConfirmsImmediately() throws Exception {
        startCluster(1);
        NodeHandle leader = waitForLeader(3000);

        // No peers: the node is its own quorum and must confirm without blocking.
        leader.node.confirmLeadership().get(500, TimeUnit.MILLISECONDS);
    }

    @Test
    void isolatedLeaderFailsLeadershipConfirmation() throws Exception {
        startCluster(3);
        NodeHandle leader = waitForLeader(3000);

        // Partition the leader: stop both followers so no acks can come back.
        for (NodeHandle h : cluster) {
            if (!h.equals(leader)) {
                h.shutdown();
            }
        }

        // The leader still *believes* it leads (its election timer is stopped while
        // leader), but it can no longer prove it — confirmation must fail.
        CompletableFuture<Void> confirm = leader.node.confirmLeadership();
        assertThatThrownBy(() -> confirm.get(3, TimeUnit.SECONDS))
            .isInstanceOf(ExecutionException.class)
            .cause()
            .isInstanceOf(NotLeaderException.class);
    }

    // -----------------------------------------------------------------------
    // Harness (mirrors LogReplicationTest)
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
            final String name = ids.get(i).value();
            ScheduledExecutorService rt = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "raft-" + name);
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
                if (j == i) {
                    continue;
                }
                channels.put(ids.get(j),
                    new RpcChannel(ids.get(j), "127.0.0.1", ports[j],
                                   servers.get(i), threads.get(i)));
            }

            Path dataDir = tmpDir.resolve(myId.value());
            // Wide election window (500–1000 ms vs the 50 ms heartbeat) keeps leadership
            // rock-stable for the duration of these reads. The barrier/parking behaviour
            // under test is independent of election timing, and a tight window makes the
            // leader flap under full-suite CPU load (issue 267: fsync + heartbeats share
            // the raft thread), spuriously failing reads with NotLeaderException.
            RaftNode node = new RaftNode(myId, peers, channels, dispatchers.get(i),
                new InMemoryRaftLog(), dataDir, 500, 1000, 50, threads.get(i));
            cluster.add(new NodeHandle(servers.get(i), node, channels));
        }

        for (NodeHandle h : cluster) {
            for (RpcChannel ch : h.channels()) {
                ch.connect();
            }
        }
        Thread.sleep(50);
        for (NodeHandle h : cluster) {
            h.node.start();
        }
    }

    private NodeHandle waitForLeader(long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (NodeHandle h : cluster) {
                if (h.node.role() == RaftRole.LEADER) {
                    return h;
                }
            }
            Thread.sleep(20);
        }
        fail("No leader elected within " + timeoutMs + " ms");
        return null;
    }

    static final class NodeHandle {
        final NioServer               server;
        final RaftNode                node;
        final Map<NodeId, RpcChannel> channels;

        NodeHandle(NioServer server, RaftNode node, Map<NodeId, RpcChannel> channels) {
            this.server   = server;
            this.node     = node;
            this.channels = channels;
        }

        Collection<RpcChannel> channels() { return channels.values(); }

        void shutdown() {
            try { node.stop(); }    catch (Exception ignored) {}
            try { server.close(); } catch (IOException ignored) {}
        }
    }
}
