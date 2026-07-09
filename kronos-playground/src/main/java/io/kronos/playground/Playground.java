package io.kronos.playground;

import io.kronos.common.config.KronosConfig;
import io.kronos.common.config.PeerConfig;
import io.kronos.common.model.NodeId;
import io.kronos.server.KronosNode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Stream;

/**
 * Item 87 — In-process cluster playground.
 *
 * <p>Starts three Kronos nodes in a single JVM, wired over real loopback TCP sockets
 * (Raft ports 17001-17003, HTTP ports 18081-18083). All node data lives in temporary
 * directories that are deleted on shutdown.
 *
 * <p>Run via: {@code java -jar kronos-playground-all.jar}
 */
public final class Playground {

    private static final int NODE_COUNT = 3;
    private static final String[] NODE_IDS   = {"pg-1",  "pg-2",  "pg-3"};
    private static final int[]    RAFT_PORTS  = {17001,   17002,   17003};
    private static final int[]    HTTP_PORTS  = {18081,   18082,   18083};

    /** Election / timing constants chosen to satisfy KronosConfig validation:
     *  rpcTimeout(100) < electionMin(300) >= 3*heartbeat(75). */
    private static final int ELECTION_TIMEOUT_MIN_MS = 300;
    private static final int ELECTION_TIMEOUT_MAX_MS = 600;
    private static final int HEARTBEAT_INTERVAL_MS   = 75;
    private static final int RPC_TIMEOUT_MS          = 100;

    /** How long to wait for a leader before giving up and printing a warning. */
    private static final long LEADER_WAIT_MS = 15_000;

    private Playground() { }

    /** Entry point. */
    public static void main(String[] args) throws Exception {

        // ── 1. Temp data directories ─────────────────────────────────────────
        Path[] dataDirs = new Path[NODE_COUNT];
        for (int i = 0; i < NODE_COUNT; i++) {
            dataDirs[i] = Files.createTempDirectory("kronos-playground-" + NODE_IDS[i] + "-");
        }

        // ── 2. Build one KronosConfig per node ───────────────────────────────
        KronosConfig[] configs = new KronosConfig[NODE_COUNT];
        for (int i = 0; i < NODE_COUNT; i++) {
            KronosConfig.Builder b = KronosConfig.builder()
                .nodeId(NodeId.of(NODE_IDS[i]))
                .bindHost("127.0.0.1")
                .raftPort(RAFT_PORTS[i])
                .httpPort(HTTP_PORTS[i])
                .dataDir(dataDirs[i])
                .electionTimeoutMinMs(ELECTION_TIMEOUT_MIN_MS)
                .electionTimeoutMaxMs(ELECTION_TIMEOUT_MAX_MS)
                .heartbeatIntervalMs(HEARTBEAT_INTERVAL_MS)
                .rpcTimeoutMs(RPC_TIMEOUT_MS)
                .snapshotThreshold(10_000)
                .debugEnabled(true);

            // Add the other two nodes as peers.
            for (int j = 0; j < NODE_COUNT; j++) {
                if (j != i) {
                    b.addPeer(new PeerConfig(NodeId.of(NODE_IDS[j]), "127.0.0.1", RAFT_PORTS[j]));
                    // Also register HTTP addresses so 307 redirects carry a valid Location.
                    b.addPeerHttpAddress(NodeId.of(NODE_IDS[j]),
                        "127.0.0.1:" + HTTP_PORTS[j]);
                }
            }
            configs[i] = b.build();
        }

        // ── 3. Start all nodes ───────────────────────────────────────────────
        System.out.println();
        KronosNode[] nodes = new KronosNode[NODE_COUNT];
        for (int i = 0; i < NODE_COUNT; i++) {
            System.out.printf("[playground] starting node %-4s  raft=:%d  http=:%d%n",
                NODE_IDS[i], RAFT_PORTS[i], HTTP_PORTS[i]);
            try {
                nodes[i] = KronosNode.start(configs[i]);
            } catch (IOException e) {
                System.err.println("[playground] FATAL: failed to start node " + NODE_IDS[i]
                    + ": " + e.getMessage());
                // Stop any already-started nodes before exiting.
                for (int k = i - 1; k >= 0; k--) {
                    try { nodes[k].stop(); } catch (Exception ignored) { }
                }
                System.exit(2);
            }
        }

        // ── 4. Print banner ──────────────────────────────────────────────────
        System.out.println();
        System.out.println("============================================");
        System.out.println("   Kronos In-Process Playground — 3 nodes  ");
        System.out.println("============================================");
        for (int i = 0; i < NODE_COUNT; i++) {
            System.out.printf("   Node %-5s  http://127.0.0.1:%d%n",
                NODE_IDS[i], HTTP_PORTS[i]);
        }
        System.out.println("============================================");
        System.out.println();

        // ── 5. Wait for a leader ─────────────────────────────────────────────
        System.out.println("[playground] waiting for leader election ...");
        String leader = waitForLeader(nodes, LEADER_WAIT_MS);
        if (leader != null) {
            System.out.println("[playground] leader elected: " + leader);
        } else {
            System.out.println("[playground] WARNING: no leader after "
                + (LEADER_WAIT_MS / 1000) + "s — cluster may still be electing");
        }
        System.out.println();
        System.out.println("[playground] cluster is ready. Press Ctrl-C to stop.");
        System.out.println();

        // ── 6. Shutdown hook ─────────────────────────────────────────────────
        // NodeBootstrap registers its own per-node hook for WAL cleanup.
        // This hook handles graceful stop (in reverse order) and temp-dir deletion.
        final KronosNode[] nodesFinal   = nodes;
        final Path[]       dataDirsFinal = dataDirs;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("[playground] shutting down all nodes ...");
            for (int i = nodesFinal.length - 1; i >= 0; i--) {
                try {
                    nodesFinal[i].stop();
                } catch (Exception e) {
                    System.err.println("[playground] error stopping node "
                        + NODE_IDS[i] + ": " + e.getMessage());
                }
            }
            // Brief pause so the NodeBootstrap WAL-flush hooks can finish
            // before we remove the directories they write to.
            try { Thread.sleep(500); } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
            for (Path dir : dataDirsFinal) {
                deleteTree(dir);
            }
            System.out.println("[playground] stopped. Goodbye.");
        }, "playground-shutdown"));

        // ── 7. Block main thread ─────────────────────────────────────────────
        new CountDownLatch(1).await();
    }

    /**
     * Polls all nodes until one reports LEADER role or the timeout expires.
     *
     * @return the node-id of the first node seen as leader, or {@code null} on timeout
     */
    private static String waitForLeader(KronosNode[] nodes, long timeoutMs)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (int i = 0; i < nodes.length; i++) {
                if ("LEADER".equals(nodes[i].raftNode().role().name())) {
                    return NODE_IDS[i];
                }
            }
            Thread.sleep(200);
        }
        return null;
    }

    /** Recursively deletes a directory tree, best-effort. */
    private static void deleteTree(Path root) {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (Stream<Path> stream = Files.walk(root)) {
            stream.sorted(Comparator.reverseOrder())
                  .forEach(p -> {
                      try {
                          Files.delete(p);
                      } catch (Exception ignored) {
                          // best-effort — OS will clean temp dirs eventually
                      }
                  });
        } catch (IOException ignored) {
            // best-effort
        }
    }
}
