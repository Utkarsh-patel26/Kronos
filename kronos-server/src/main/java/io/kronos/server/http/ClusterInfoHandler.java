package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.config.PeerConfig;
import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.RaftNode;

import java.io.IOException;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class ClusterInfoHandler implements HttpHandler {

    private static final int  LOG_LIMIT              = 50;
    private static final long PEER_LAG_UNHEALTHY_MS  = 5_000L;
    private static final String UNAVAILABLE           = "{\"error\":\"cluster unavailable\"}";

    private final RaftNode         raft;
    private final List<PeerConfig> peerConfigs;

    ClusterInfoHandler(RaftNode raft, List<PeerConfig> peerConfigs) {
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
            String path = ex.getRequestURI().getPath();
            if (path.startsWith("/cluster/log")) {
                handleLog(ex);
            } else if (path.startsWith("/cluster/health")) {
                handleHealth(ex);
            } else {
                handleCluster(ex);
            }
        } finally {
            ex.close();
        }
    }

    private void handleHealth(HttpExchange ex) throws IOException {
        RaftNode.ClusterSnapshot snap;
        try {
            snap = raft.clusterSnapshot().get(2, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException e) {
            KeysHandler.sendText(ex, 503, UNAVAILABLE);
            return;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, UNAVAILABLE);
            return;
        }

        boolean leaderKnown     = snap.leaderId() != null;
        boolean storageDegraded = raft.storageDegraded();
        long    nowMs           = snap.capturedAtMs();

        StringBuilder peersSb = new StringBuilder();
        boolean anyLagging = false;
        boolean first = true;
        for (PeerConfig pc : peerConfigs) {
            if (!first) {
                peersSb.append(',');
            }
            first = false;
            NodeId  peerId  = pc.nodeId();
            long    lastSeen = snap.peerLastSeenMs().getOrDefault(peerId, -1L);
            long    lagMs    = lastSeen < 0 ? -1L : nowMs - lastSeen;
            boolean healthy  = lagMs >= 0 && lagMs <= PEER_LAG_UNHEALTHY_MS;
            if (!healthy) {
                anyLagging = true;
            }
            // Item 175 — matchLag for health endpoint
            LogIndex matchIdx = snap.matchIndexes().getOrDefault(peerId, LogIndex.ZERO);
            long matchLag = snap.commitIndex().value() - matchIdx.value();
            peersSb.append("{\"nodeId\":\"").append(esc(peerId.value())).append('"');
            peersSb.append(",\"lagMs\":").append(lagMs);
            peersSb.append(",\"healthy\":").append(healthy);
            peersSb.append(",\"matchLag\":").append(matchLag);
            peersSb.append('}');
        }

        String status;
        if (!leaderKnown) {
            status = "critical";
        } else if (anyLagging || storageDegraded) {
            status = "degraded";
        } else {
            status = "ok";
        }

        // Item 175 — enhanced health fields
        long localApplyLag = raft.commitIndex().value() - raft.lastApplied().value();
        Runtime rt = Runtime.getRuntime();
        int localHeapUsedPct = (int) ((rt.totalMemory() - rt.freeMemory()) * 100L / rt.maxMemory());
        boolean clockSkewAlarm = ClockSkewState.isAnyAlarm();

        KeysHandler.sendJson(ex, "ok".equals(status) ? 200 : 503,
            "{\"status\":\"" + status + "\""
            + ",\"storageDegraded\":" + storageDegraded
            + ",\"leaderKnown\":" + leaderKnown
            + ",\"localApplyLag\":" + localApplyLag
            + ",\"localHeapUsedPct\":" + localHeapUsedPct
            + ",\"clockSkewAlarm\":" + clockSkewAlarm
            + ",\"peers\":[" + peersSb + "]}");
    }

    private void handleLog(HttpExchange ex) throws IOException {
        List<LogEntry> entries;
        try {
            entries = raft.recentEntries(LOG_LIMIT).get(2, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException e) {
            KeysHandler.sendText(ex, 503, UNAVAILABLE);
            return;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, UNAVAILABLE);
            return;
        }

        StringBuilder sb = new StringBuilder(512);
        sb.append("{\"nodeId\":\"").append(esc(raft.id().value())).append('"');
        sb.append(",\"commitIndex\":").append(raft.commitIndex().value());
        sb.append(",\"entries\":[");

        boolean first = true;
        for (LogEntry e : entries) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            sb.append("{\"index\":").append(e.index().value());
            sb.append(",\"term\":").append(e.term().value());
            sb.append(",\"payloadBytes\":").append(e.payloadLength());
            sb.append(",\"payload\":\"")
              .append(Base64.getEncoder().encodeToString(e.payload()))
              .append('"');
            sb.append('}');
        }
        sb.append("]}");
        KeysHandler.sendJson(ex, 200, sb.toString());
    }

    private void handleCluster(HttpExchange ex) throws IOException {
        RaftNode.ClusterSnapshot snap;
        try {
            snap = raft.clusterSnapshot().get(2, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException e) {
            KeysHandler.sendText(ex, 503, UNAVAILABLE);
            return;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, UNAVAILABLE);
            return;
        }
        KeysHandler.sendJson(ex, 200, buildClusterJson(snap));
    }

    private String buildClusterJson(RaftNode.ClusterSnapshot snap) {
        long          nowMs = snap.capturedAtMs();
        StringBuilder sb    = new StringBuilder(512);

        sb.append("{\"nodeId\":\"").append(esc(snap.nodeId().value())).append('"');
        sb.append(",\"role\":\"").append(snap.role()).append('"');
        NodeId leader = snap.leaderId();
        sb.append(",\"leaderId\":").append(
            leader != null ? "\"" + esc(leader.value()) + "\"" : "null");
        sb.append(",\"term\":").append(snap.term().value());
        sb.append(",\"commitIndex\":").append(snap.commitIndex().value());
        sb.append(",\"lastApplied\":").append(snap.lastApplied().value());
        sb.append(",\"peers\":[");

        boolean first = true;
        for (PeerConfig pc : peerConfigs) {
            if (!first) {
                sb.append(',');
            }
            first = false;

            NodeId   peerId  = pc.nodeId();
            LogIndex match   = snap.matchIndexes().getOrDefault(peerId, LogIndex.ZERO);
            LogIndex next    = snap.nextIndexes().getOrDefault(peerId, LogIndex.ONE);
            long     lastSeen = snap.peerLastSeenMs().getOrDefault(peerId, -1L);
            long     lagMs    = lastSeen < 0 ? -1 : nowMs - lastSeen;

            sb.append("{\"nodeId\":\"").append(esc(peerId.value())).append('"');
            sb.append(",\"host\":\"").append(esc(pc.host())).append('"');
            sb.append(",\"raftPort\":").append(pc.raftPort());
            sb.append(",\"matchIndex\":").append(match.value());
            sb.append(",\"nextIndex\":").append(next.value());
            sb.append(",\"lastSeenMs\":").append(lastSeen);
            sb.append(",\"lagMs\":").append(lagMs);
            sb.append('}');
        }

        sb.append("]}");
        return sb.toString();
    }

    private static String esc(String s) {
        return KeysHandler.escape(s);
    }
}
