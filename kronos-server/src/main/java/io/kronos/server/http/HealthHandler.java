package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.network.channel.NioServer;
import io.kronos.raft.core.RaftNode;

import java.io.IOException;

/**
 * Liveness and readiness probes (for orchestrators such as Kubernetes):
 *
 * <ul>
 *   <li>{@code GET /health} — liveness: 200 as long as the process can serve HTTP.</li>
 *   <li>{@code GET /ready}  — readiness: 200 only when this node currently recognises a
 *       leader (the cluster can make progress); 503 otherwise.</li>
 * </ul>
 */
final class HealthHandler implements HttpHandler {

    private final RaftNode  raft;
    private final boolean   readiness;
    private final NioServer nioServer; // may be null (e.g. in tests)

    HealthHandler(RaftNode raft, boolean readiness) {
        this(raft, readiness, null);
    }

    HealthHandler(RaftNode raft, boolean readiness, NioServer nioServer) {
        this.raft      = raft;
        this.readiness = readiness;
        this.nioServer = nioServer;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
                return;
            }

            // The NIO thread is one of the three essential threads. If it crashes the
            // node is deaf at the consensus layer while appearing healthy to HTTP probes.
            // Fail /health (not just /ready) so the orchestrator restarts the process.
            boolean nioAlive = nioServer == null || nioServer.isAlive();

            if (!readiness) {
                if (!nioAlive) {
                    KeysHandler.sendJson(ex, 503,
                        "{\"status\":\"degraded\",\"nioAlive\":false}");
                } else {
                    KeysHandler.sendJson(ex, 200, "{\"status\":\"alive\"}");
                }
                return;
            }
            boolean degraded   = raft.storageDegraded();
            boolean contactStale = raft.followerLeaderContactStale();
            // Ready = NIO alive AND has a known leader AND storage is healthy AND
            // (leader OR recently heard from leader).
            boolean ready = nioAlive
                && raft.currentLeader() != null && !degraded && !contactStale;
            long lag = raft.applyLag();
            KeysHandler.sendJson(ex, ready ? 200 : 503,
                "{\"ready\":" + ready
                + ",\"nioAlive\":" + nioAlive
                + ",\"role\":\"" + raft.role() + "\""
                + ",\"storageDegraded\":" + degraded
                + ",\"leaderContactStale\":" + contactStale
                + ",\"applyLag\":" + lag
                + ",\"leader\":" + (raft.currentLeader() != null
                    ? "\"" + KeysHandler.escape(raft.currentLeader().value()) + "\"" : "null")
                + "}");
        } finally {
            ex.close();
        }
    }
}
