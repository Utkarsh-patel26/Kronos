package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.util.HybridLogicalClock;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.server.kv.KvStateMachine;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

/**
 * Serves GET /metrics — Prometheus text-format scrape endpoint.
 */
final class MetricsHandler implements HttpHandler {

    private final RaftNode       raft;
    private final KvStateMachine sm;

    MetricsHandler(RaftNode raft, KvStateMachine sm) {
        this.raft = raft;
        this.sm   = sm;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
                return;
            }
            byte[] body = buildMetrics().getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type",
                "text/plain; version=0.0.4; charset=utf-8");
            ex.sendResponseHeaders(200, body.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(body);
            }
        } finally {
            ex.close();
        }
    }

    private String buildMetrics() {
        String node = raft.id().value();
        boolean isLeader = RaftRole.LEADER == raft.role();

        return gauge("kronos_current_term",
                     "Current Raft term",
                     node, raft.currentTerm().value())
             + gauge("kronos_commit_index",
                     "Raft commit index",
                     node, raft.commitIndex().value())
             + gauge("kronos_last_applied",
                     "Last applied log index",
                     node, raft.lastApplied().value())
             + gauge("kronos_log_size",
                     "Number of in-memory log entries (uncompacted)",
                     node, raft.logSize())
             + gauge("kronos_log_size_bytes",
                     "Approximate in-memory log payload bytes (uncompacted)",
                     node, raft.logSizeBytes())
             + gauge("kronos_kv_keys",
                     "Number of keys in the KV store",
                     node, sm.size())
             + gauge("kronos_kv_store_bytes",
                     "Approximate total value bytes in the KV store (sum of all value lengths);"
                     + " approaching 2 GiB risks snapshot overflow — scale out or increase"
                     + " snapshot frequency",
                     node, sm.storeSizeBytes())
             + gauge("kronos_watch_count",
                     "Number of currently-registered watch futures",
                     node, sm.watcherCount())
             + gauge("kronos_is_leader",
                     "1 if this node is the current leader, 0 otherwise",
                     node, isLeader ? 1 : 0)
             // Item 37 — additional metrics gaps
             + gauge("raft_apply_lag",
                     "Gap between commitIndex and lastApplied (entries committed but not yet applied)",
                     node, raft.applyLag())
             + gauge("raft_storage_degraded",
                     "1 if the node's storage layer has encountered a non-fatal error, 0 otherwise",
                     node, raft.storageDegraded() ? 1 : 0)
             + gauge("kv_dedup_sessions",
                     "Number of tracked client dedup sessions in the KV state machine",
                     node, sm.sessionCount())
             + gauge("raft_leader_contact_stale",
                     "1 if this follower has not heard from the leader within the election timeout, 0 otherwise",
                     node, raft.followerLeaderContactStale() ? 1 : 0)
             + counter("kv_malformed_commands_total",
                       "Committed log entries that could not be decoded by the KV state machine"
                       + " — non-zero means replica state may have diverged",
                       node, sm.malformedCommandCount())
             // Item 174 — JVM heap metrics
             + gauge("jvm_heap_used_bytes",
                     "JVM heap bytes currently in use",
                     node, HeapGuard.usedBytes())
             + gauge("jvm_heap_max_bytes",
                     "JVM heap maximum bytes (configured -Xmx or default)",
                     node, HeapGuard.maxBytes())
             // Item 125 — integrity scrub errors
             + counter("raft_integrity_errors_total",
                       "Number of CRC/magic errors found during background integrity scrubs",
                       node, AdminHandler.scrubErrorCount())
             // Item 53 — incremental snapshot dirty key tracking
             + gauge("kv_dirty_keys",
                     "Number of keys modified since the last snapshot (dirty tracking)",
                     node, sm.dirtyKeyCount())
             // Item 173 — clock skew alarm
             + gauge("raft_clock_skew_detected",
                     "1 if any peer clock skew alarm is active, 0 otherwise",
                     node, ClockSkewState.isAnyAlarm() ? 1 : 0)
             // Item 117 — self-tuning election timeout: P95 peer RTT
             + gaugeDouble("kronos_peer_rtt_p95_ms",
                     "Observed P95 round-trip latency to peers in milliseconds",
                     node, raft.p95PeerRttMs())
             // Item 121 — Hybrid Logical Clock
             + hlcMetrics(node)
             // Append the Raft engine's own registry (counters + histograms):
             // raft_elections_total, raft_leader_changes_total,
             // raft_entries_committed_total, raft_commit_latency_ms, etc.
             + raft.metrics().scrape();
    }

    private static String gauge(String name, String help, String node, long value) {
        return "# HELP " + name + " " + help + "\n"
             + "# TYPE " + name + " gauge\n"
             + name + "{node=\"" + escapeLabel(node) + "\"} " + value + "\n";
    }

    private String hlcMetrics(String node) {
        long packed = raft.hlcTimestamp();
        return gauge("kronos_hlc_wall_ms",
                     "HLC wall-clock millisecond component",
                     node, HybridLogicalClock.wallMs(packed))
             + gauge("kronos_hlc_counter",
                     "HLC logical counter (sub-ms ticks within current wall ms)",
                     node, HybridLogicalClock.counter(packed));
    }

    private static String gaugeDouble(String name, String help, String node, double value) {
        return "# HELP " + name + " " + help + "\n"
             + "# TYPE " + name + " gauge\n"
             + name + "{node=\"" + escapeLabel(node) + "\"} " + String.format("%.3f", value) + "\n";
    }

    private static String counter(String name, String help, String node, long value) {
        return "# HELP " + name + " " + help + "\n"
             + "# TYPE " + name + " counter\n"
             + name + "{node=\"" + escapeLabel(node) + "\"} " + value + "\n";
    }

    /** Escapes a Prometheus label value (backslash, quote, newline) per the exposition format. */
    private static String escapeLabel(String v) {
        return v.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }
}
