package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.config.PeerConfig;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.RaftNode;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Handles {@code GET /debug/raft} — a detailed Raft state inspector for debugging.
 *
 * <p>Assembles from {@code raft.clusterSnapshot()} (a raft-thread consistent view)
 * plus volatile accessors for storage/health diagnostics. Only registered when
 * {@code debug.enabled=true}.
 */
final class RaftInspectorHandler implements HttpHandler {

    private final RaftNode         raft;
    private final List<PeerConfig> peerConfigs;

    RaftInspectorHandler(RaftNode raft, List<PeerConfig> peerConfigs) {
        this.raft        = raft;
        this.peerConfigs = peerConfigs;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
                return;
            }
            if (!ex.getRequestURI().getPath().equals("/debug/raft")) {
                KeysHandler.sendText(ex, 404, "{\"error\":\"not found\"}");
                return;
            }

            RaftNode.ClusterSnapshot snap;
            try {
                snap = raft.clusterSnapshot().get(2, SECONDS);
            } catch (ExecutionException | TimeoutException e) {
                KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
                return;
            }

            long nowMs = snap.capturedAtMs();
            StringBuilder sb = new StringBuilder(512);
            sb.append("{\"nodeId\":\"").append(esc(snap.nodeId().value())).append('"');
            sb.append(",\"role\":\"").append(snap.role()).append('"');
            sb.append(",\"term\":").append(snap.term().value());
            sb.append(",\"commitIndex\":").append(snap.commitIndex().value());
            sb.append(",\"lastApplied\":").append(snap.lastApplied().value());
            sb.append(",\"applyLag\":").append(raft.applyLag());
            sb.append(",\"logSize\":").append(raft.logSize());
            sb.append(",\"logSizeBytes\":").append(raft.logSizeBytes());
            sb.append(",\"storageDegraded\":").append(raft.storageDegraded());
            sb.append(",\"leaderContactStale\":").append(raft.followerLeaderContactStale());
            sb.append(",\"peers\":[");

            boolean first = true;
            for (PeerConfig pc : peerConfigs) {
                if (!first) {
                    sb.append(',');
                }
                first = false;
                NodeId   peerId   = pc.nodeId();
                LogIndex match    = snap.matchIndexes().getOrDefault(peerId, LogIndex.ZERO);
                LogIndex next     = snap.nextIndexes().getOrDefault(peerId, LogIndex.ONE);
                long     lastSeen = snap.peerLastSeenMs().getOrDefault(peerId, -1L);
                long     lagMs    = lastSeen < 0 ? -1 : nowMs - lastSeen;
                sb.append("{\"nodeId\":\"").append(esc(peerId.value())).append('"');
                sb.append(",\"matchIndex\":").append(match.value());
                sb.append(",\"nextIndex\":").append(next.value());
                sb.append(",\"lastSeenMs\":").append(lastSeen);
                sb.append(",\"lagMs\":").append(lagMs);
                sb.append('}');
            }
            sb.append("]}");
            KeysHandler.sendJson(ex, 200, sb.toString());
        } finally {
            ex.close();
        }
    }

    private static String esc(String s) {
        return KeysHandler.escape(s);
    }
}
