package io.kronos.raft.integration;

import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;
import io.kronos.network.channel.NioServer;
import io.kronos.network.rpc.RpcChannel;
import io.kronos.network.rpc.RpcDispatcher;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.raft.core.SnapshotableStateMachine;
import io.kronos.raft.log.PersistentRaftLog;
import io.kronos.storage.snapshot.SnapshotManager;
import io.kronos.storage.wal.WriteAheadLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.*;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.*;

/**
 * End-to-end test for chunked InstallSnapshot streaming. A node that joins after
 * the leader has already snapshotted (and compacted its WAL past that node's
 * needs) must catch up by receiving the snapshot in multiple 256 KB chunks, then
 * the remaining tail via AppendEntries.
 */
class SnapshotInstallIntegrationTest {

    // Commands stay tiny so the WAL/heartbeat path is fast and leadership is stable;
    // the state machine pads its snapshot past several 256 KB chunks so the
    // InstallSnapshot transfer is genuinely multi-chunk.
    private static final int FILLER_BYTES = 700 * 1024;
    private static final int THRESHOLD    = 5;
    private static final int TOTAL_CMDS   = 8;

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
    void lateNodeCatchesUpViaChunkedSnapshot() throws Exception {
        // Wire 3 nodes; start only the first two so the third joins "late".
        startPartialCluster(3, 2);
        waitForLeader(3000);

        // Commit enough entries that the leader snapshots (threshold 5). Re-resolve the
        // leader each write so a transient leadership change doesn't fail the test.
        for (int i = 0; i < TOTAL_CMDS; i++) {
            appendOnLeader(("v" + i).getBytes());
        }

        // Some leader must have compacted its log (snapshot taken).
        long deadline = System.currentTimeMillis() + 3000;
        NodeHandle leader = waitForLeader(3000);
        while (leader.node.commitIndex().value() < TOTAL_CMDS
               && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
            leader = waitForLeader(3000);
        }
        // Snapshot persistence happens on a background writer thread — wait for it.
        deadline = System.currentTimeMillis() + 3000;
        while (leader.snapshotMgr.latestSnapshot() == null
               && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
            leader = waitForLeader(3000);
        }
        assertThat(leader.snapshotMgr.latestSnapshot())
            .as("leader should have taken a snapshot")
            .isNotNull();

        // Start the late node — it has an empty log, so the leader can only bring it
        // current by streaming the snapshot (its needed entries are compacted away).
        NodeHandle late = cluster.get(2);
        late.node.start();

        deadline = System.currentTimeMillis() + 8000;
        while (late.node.commitIndex().value() < TOTAL_CMDS
               && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }

        assertThat(late.node.commitIndex().value())
            .as("late node must reach the committed index via snapshot + tail")
            .isEqualTo(TOTAL_CMDS);
        assertThat(late.sm.appliedCount())
            .as("late node's state machine must hold all entries")
            .isEqualTo(TOTAL_CMDS);
    }

    // -----------------------------------------------------------------------
    // Harness
    // -----------------------------------------------------------------------

    private void startPartialCluster(int size, int activeCount)
            throws IOException, InterruptedException {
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
            // Active nodes use moderately generous timeouts so the synchronous
            // snapshot fsync never starves heartbeats into a spurious election.
            int electionMin = (i < activeCount) ? 300 : 60_000;
            int electionMax = (i < activeCount) ? 600 : 120_000;

            SnapshotManager snapMgr = new SnapshotManager(dataDir.resolve("snapshots"));
            WriteAheadLog   wal     = new WriteAheadLog(dataDir.resolve("wal"));
            PersistentRaftLog log   = new PersistentRaftLog(wal);
            CountingKvStateMachine sm = new CountingKvStateMachine();

            RaftNode node = new RaftNode(myId, peers, channels, dispatchers.get(i),
                log, dataDir, electionMin, electionMax, 50, threads.get(i),
                sm, snapMgr, THRESHOLD, -1L);

            cluster.add(new NodeHandle(servers.get(i), wal, node, channels, snapMgr, sm));
        }

        for (NodeHandle h : cluster) {
            for (RpcChannel ch : h.channels.values()) {
                ch.connect();
            }
        }
        Thread.sleep(50);

        for (int i = 0; i < activeCount; i++) {
            cluster.get(i).node.start();
        }
    }

    /** Append one command, re-resolving the current leader and retrying on leadership change. */
    private void appendOnLeader(byte[] command) throws Exception {
        long deadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadline) {
            NodeHandle leader = waitForLeader(3000);
            try {
                leader.node.appendCommand(command).get(5, TimeUnit.SECONDS);
                return;
            } catch (ExecutionException e) {
                if (e.getCause() instanceof io.kronos.raft.core.NotLeaderException) {
                    Thread.sleep(50); // leadership moved — find the new leader and retry
                    continue;
                }
                throw e;
            }
        }
        fail("could not commit command within deadline");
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

    // -----------------------------------------------------------------------
    // A snapshotable state machine whose snapshot grows with the data, so a few
    // 64 KB entries produce a snapshot larger than one chunk.
    // -----------------------------------------------------------------------

    static final class CountingKvStateMachine implements SnapshotableStateMachine {
        private final List<byte[]> entries = new ArrayList<>();
        private final AtomicInteger count = new AtomicInteger();

        @Override
        public synchronized void apply(LogIndex index, byte[] command) {
            entries.add(command);
            count.set(entries.size());
        }

        @Override
        public synchronized byte[] takeSnapshot() {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            try (DataOutputStream dos = new DataOutputStream(baos)) {
                dos.writeInt(entries.size());
                for (byte[] e : entries) {
                    dos.writeInt(e.length);
                    dos.write(e);
                }
                // Pad so the serialized snapshot spans several 256 KB chunks.
                byte[] filler = new byte[FILLER_BYTES];
                Arrays.fill(filler, (byte) 'p');
                dos.writeInt(filler.length);
                dos.write(filler);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return baos.toByteArray();
        }

        @Override
        public synchronized void installSnapshot(byte[] snapshot) {
            entries.clear();
            try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(snapshot))) {
                int n = dis.readInt();
                for (int i = 0; i < n; i++) {
                    byte[] e = new byte[dis.readInt()];
                    dis.readFully(e);
                    entries.add(e);
                }
                // Drain the filler so the assembly is fully validated.
                int padLen = dis.readInt();
                dis.readFully(new byte[padLen]);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            count.set(entries.size());
        }

        int appliedCount() { return count.get(); }
    }

    // -----------------------------------------------------------------------

    static final class NodeHandle {
        final NioServer                server;
        final WriteAheadLog            wal;
        final RaftNode                 node;
        final Map<NodeId, RpcChannel>  channels;
        final SnapshotManager          snapshotMgr;
        final CountingKvStateMachine   sm;

        NodeHandle(NioServer server, WriteAheadLog wal, RaftNode node,
                   Map<NodeId, RpcChannel> channels, SnapshotManager snapshotMgr,
                   CountingKvStateMachine sm) {
            this.server      = server;
            this.wal         = wal;
            this.node        = node;
            this.channels    = channels;
            this.snapshotMgr = snapshotMgr;
            this.sm          = sm;
        }

        void shutdown() {
            try { node.stop(); }    catch (Exception ignored) {}
            try { wal.close(); }    catch (Exception ignored) {}
            try { server.close(); } catch (IOException ignored) {}
        }
    }
}
