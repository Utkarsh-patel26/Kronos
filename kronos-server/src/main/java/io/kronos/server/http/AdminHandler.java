package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.raft.core.CommitResult;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.raft.membership.ConfigChangeCommand;
import io.kronos.common.model.NodeId;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;
import io.kronos.server.security.SealManager;

import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Handles admin and recovery-status endpoints on {@code /admin/...}.
 *
 * <ul>
 *   <li>{@code POST /admin/maintenance?enabled=true|false} — enable/disable maintenance mode</li>
 *   <li>{@code GET  /admin/maintenance} — query maintenance status</li>
 *   <li>{@code GET  /admin/status} — recovery-readiness info (issue 299)</li>
 *   <li>{@code POST /admin/drain} — put node into drain mode (item 169)</li>
 *   <li>{@code POST /admin/undrain} — take node out of drain mode (item 169)</li>
 *   <li>{@code GET  /admin/drain} — query drain status (item 169)</li>
 *   <li>{@code POST /admin/scrub} — trigger integrity scrub (item 125)</li>
 *   <li>{@code GET  /admin/scrub} — scrub status (item 125)</li>
 *   <li>{@code POST /admin/unseal} — unseal the node (item 135)</li>
 *   <li>{@code POST /admin/seal} — re-seal the node (item 135)</li>
 * </ul>
 *
 * <p>Maintenance mode is stored as the key {@code /sys/maintenance} in the KV store
 * (value = epoch-ms of activation). When the key is present, write handlers (PUT,
 * DELETE, CAS, batch) reject requests with 503 before appending to the Raft log.
 */
public final class AdminHandler implements HttpHandler {

    /** Key used to record maintenance-mode activation in the KV store. */
    static final String MAINTENANCE_KEY = "/sys/maintenance";

    // Item 125 — scrubber state shared between the handler and the background task
    enum ScrubStatus { IDLE, RUNNING, DONE, ERRORS }

    /** Scrub state visible from the handler. */
    private static final AtomicReference<ScrubStatus> scrubStatus =
        new AtomicReference<>(ScrubStatus.IDLE);
    private static final AtomicLong scrubLastRunMs  = new AtomicLong(0);
    private static final AtomicLong scrubErrorCount = new AtomicLong(0);

    /** Returns the cumulative scrub error count (for metrics). */
    public static long scrubErrorCount() { return scrubErrorCount.get(); }

    /** Runnable installed by NodeBootstrap to trigger the scrubber. */
    private static volatile Runnable scrubTrigger;

    /** Register the scrubber trigger (called from NodeBootstrap). */
    public static void setScrubTrigger(Runnable trigger) {
        scrubTrigger = trigger;
    }

    public static void recordScrubResult(boolean errors) {
        scrubStatus.set(errors ? ScrubStatus.ERRORS : ScrubStatus.DONE);
        scrubLastRunMs.set(System.currentTimeMillis());
    }

    public static void incrementScrubErrors() {
        scrubErrorCount.incrementAndGet();
    }

    public static void setScrubRunning() {
        scrubStatus.set(ScrubStatus.RUNNING);
    }

    private final RaftNode       raft;
    private final KvStateMachine sm;
    private final Map<NodeId, String> peerHttpAddresses;
    /** Item 135 — seal manager; null when seal mode is not configured. */
    private volatile SealManager sealManager;

    AdminHandler(RaftNode raft, KvStateMachine sm, Map<NodeId, String> peerHttpAddresses) {
        this.raft = raft;
        this.sm   = sm;
        this.peerHttpAddresses = peerHttpAddresses;
    }

    /** Item 135 — called from NodeBootstrap when seal mode is configured. */
    public void setSealManager(SealManager sealManager) {
        this.sealManager = sealManager;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            String path = ex.getRequestURI().getPath();
            if (path.startsWith("/admin/maintenance")) {
                handleMaintenance(ex);
            } else if (path.startsWith("/admin/status")) {
                handleStatus(ex);
            } else if (path.startsWith("/admin/drain")) {
                handleDrain(ex);
            } else if (path.startsWith("/admin/undrain")) {
                handleUndrain(ex);
            } else if (path.startsWith("/admin/scrub")) {
                handleScrub(ex);
            } else if (path.startsWith("/admin/compact")) {
                handleCompact(ex);
            } else if (path.startsWith("/admin/trace")) {
                handleTrace(ex);
            } else if (path.startsWith("/admin/clock")) {
                handleClock(ex);
            } else if (path.startsWith("/admin/transfer-leadership")) {
                handleTransferLeadership(ex);
            } else if (path.startsWith("/admin/members")) {
                handleMembers(ex);
            } else if (path.startsWith("/admin/unseal")) {
                handleUnseal(ex);
            } else if (path.startsWith("/admin/seal")) {
                handleSeal(ex);
            } else if (path.startsWith("/admin/backup")) {
                handleBackup(ex);
            } else {
                KeysHandler.sendText(ex, 404, "{\"error\":\"not found\"}");
            }
        } finally {
            ex.close();
        }
    }

    // -----------------------------------------------------------------------
    // /admin/maintenance
    // -----------------------------------------------------------------------

    private void handleMaintenance(HttpExchange ex) throws IOException {
        String method = ex.getRequestMethod();
        if ("GET".equals(method)) {
            byte[] raw = sm.get(MAINTENANCE_KEY);
            if (raw == null) {
                KeysHandler.sendJson(ex, 200, "{\"enabled\":false,\"since\":null}");
            } else {
                String sinceStr = new String(raw, StandardCharsets.UTF_8).trim();
                long since = -1L;
                try {
                    since = Long.parseLong(sinceStr);
                } catch (NumberFormatException ignored) { /* treat as unknown */ }
                KeysHandler.sendJson(ex, 200,
                    "{\"enabled\":true,\"since\":" + since + "}");
            }
        } else if ("POST".equals(method)) {
            if (raft.role() != RaftRole.LEADER) {
                ex.getResponseHeaders().set("Retry-After", "1");
                KeysHandler.sendText(ex, 503, "{\"error\":\"not leader\"}");
                return;
            }
            Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
            boolean enable = Boolean.parseBoolean(q.getOrDefault("enabled", "true"));

            byte[] command;
            if (enable) {
                byte[] value = Long.toString(System.currentTimeMillis())
                    .getBytes(StandardCharsets.UTF_8);
                command = CommandEncoder.encodePut(MAINTENANCE_KEY, value);
            } else {
                command = CommandEncoder.encodeDelete(MAINTENANCE_KEY);
            }
            try {
                CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
                KeysHandler.sendJson(ex, 200,
                    "{\"enabled\":" + enable
                    + ",\"index\":" + res.index().value()
                    + "}");
            } catch (ExecutionException e) {
                if (e.getCause() instanceof NotLeaderException) {
                    ex.getResponseHeaders().set("Retry-After", "1");
                    KeysHandler.sendText(ex, 503, "{\"error\":\"not leader\"}");
                } else {
                    KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
                }
            } catch (TimeoutException e) {
                KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
            }
        } else {
            KeysHandler.sendText(ex, 405, "Method Not Allowed");
        }
    }

    // -----------------------------------------------------------------------
    // /admin/drain and /admin/undrain (item 169)
    // -----------------------------------------------------------------------

    private void handleDrain(HttpExchange ex) throws IOException {
        String method = ex.getRequestMethod();
        if ("GET".equals(method)) {
            KeysHandler.sendJson(ex, 200,
                "{\"draining\":" + DrainState.isDraining() + "}");
        } else if ("POST".equals(method)) {
            DrainState.setDraining(true);
            KeysHandler.sendJson(ex, 200, "{\"status\":\"draining\"}");
        } else {
            KeysHandler.sendText(ex, 405, "Method Not Allowed");
        }
    }

    private void handleUndrain(HttpExchange ex) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) {
            KeysHandler.sendText(ex, 405, "Method Not Allowed");
            return;
        }
        DrainState.setDraining(false);
        KeysHandler.sendJson(ex, 200, "{\"status\":\"active\"}");
    }

    // -----------------------------------------------------------------------
    // /admin/scrub (item 125)
    // -----------------------------------------------------------------------

    private void handleScrub(HttpExchange ex) throws IOException {
        String method = ex.getRequestMethod();
        if ("GET".equals(method)) {
            ScrubStatus st = scrubStatus.get();
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"" + st.name().toLowerCase(java.util.Locale.ROOT) + "\""
                + ",\"lastRunMs\":" + scrubLastRunMs.get()
                + ",\"errors\":" + scrubErrorCount.get() + "}");
        } else if ("POST".equals(method)) {
            Runnable trigger = scrubTrigger;
            if (trigger == null) {
                KeysHandler.sendText(ex, 503, "{\"error\":\"scrubber not available\"}");
                return;
            }
            ScrubStatus st = scrubStatus.get();
            if (st == ScrubStatus.RUNNING) {
                KeysHandler.sendJson(ex, 202, "{\"status\":\"running\"}");
                return;
            }
            Thread scrubThread = new Thread(trigger, "integrity-scrubber-manual");
            scrubThread.setDaemon(true);
            scrubThread.start();
            KeysHandler.sendJson(ex, 202, "{\"status\":\"started\"}");
        } else {
            KeysHandler.sendText(ex, 405, "Method Not Allowed");
        }
    }

    // -----------------------------------------------------------------------
    // /admin/compact (item 73)
    // -----------------------------------------------------------------------

    private void handleCompact(HttpExchange ex) throws IOException {
        String method = ex.getRequestMethod();
        if ("POST".equals(method)) {
            int pruned = sm.compact();
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"ok\",\"pruned\":" + pruned + "}");
        } else if ("GET".equals(method)) {
            KeysHandler.sendJson(ex, 200,
                "{\"keyCount\":" + sm.size()
                + ",\"expiryEntries\":" + sm.expiryEntryCount()
                + ",\"aliasEntries\":" + sm.aliasCount() + "}");
        } else {
            KeysHandler.sendText(ex, 405, "Method Not Allowed");
        }
    }

    // -----------------------------------------------------------------------
    // /admin/trace (item 88)
    // -----------------------------------------------------------------------

    private void handleTrace(HttpExchange ex) throws IOException {
        String method = ex.getRequestMethod();
        if ("POST".equals(method)) {
            Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
            boolean enabled = Boolean.parseBoolean(q.getOrDefault("enabled", "false"));
            raft.setTraceEnabled(enabled);
            KeysHandler.sendJson(ex, 200, "{\"traceEnabled\":" + enabled + "}");
        } else if ("GET".equals(method)) {
            KeysHandler.sendJson(ex, 200, "{\"traceEnabled\":" + raft.isTraceEnabled() + "}");
        } else {
            KeysHandler.sendText(ex, 405, "Method Not Allowed");
        }
    }

    // -----------------------------------------------------------------------
    // /admin/clock (item 173)
    // -----------------------------------------------------------------------

    private void handleClock(HttpExchange ex) throws IOException {
        if (!"GET".equals(ex.getRequestMethod())) {
            KeysHandler.sendText(ex, 405, "Method Not Allowed");
            return;
        }
        long localTimeMs = System.currentTimeMillis();
        java.util.Map<String, Long> offsets = ClockSkewState.offsets();
        StringBuilder sb = new StringBuilder();
        sb.append("{\"localTimeMs\":").append(localTimeMs);
        sb.append(",\"peers\":[");
        boolean first = true;
        for (java.util.Map.Entry<String, Long> e : offsets.entrySet()) {
            if (!first) sb.append(',');
            first = false;
            long off = e.getValue();
            long alarmMs = Long.getLong("kronos.clock.skew.alarm.ms", 5000L);
            boolean alarm = Math.abs(off) > alarmMs;
            sb.append("{\"nodeId\":\"").append(KeysHandler.escape(e.getKey())).append('"');
            sb.append(",\"offsetMs\":").append(off);
            sb.append(",\"alarm\":").append(alarm).append('}');
        }
        sb.append("]}");
        KeysHandler.sendJson(ex, 200, sb.toString());
    }

    // -----------------------------------------------------------------------
    // /admin/status — recovery readiness (issue 299)
    // -----------------------------------------------------------------------

    private void handleStatus(HttpExchange ex) throws IOException {
        if (!"GET".equals(ex.getRequestMethod())) {
            KeysHandler.sendText(ex, 405, "Method Not Allowed");
            return;
        }
        String   nodeId         = raft.id().value();
        RaftRole role           = raft.role();
        long     term           = raft.currentTerm().value();
        boolean  leaderKnown    = raft.currentLeader() != null;
        boolean  leaderStale    = raft.followerLeaderContactStale();
        boolean  storageDeg     = raft.storageDegraded();
        boolean  quorumHealthy  = leaderKnown && !leaderStale;
        // Advise recovery if no quorum and storage is also degraded
        boolean  recoveryAdvised = !quorumHealthy && storageDeg;

        KeysHandler.sendJson(ex, 200,
            "{\"nodeId\":\"" + KeysHandler.escape(nodeId) + "\""
            + ",\"role\":\"" + role + "\""
            + ",\"term\":" + term
            + ",\"quorumHealthy\":" + quorumHealthy
            + ",\"leaderStale\":" + leaderStale
            + ",\"storageDegraded\":" + storageDeg
            + ",\"recoveryAdvised\":" + recoveryAdvised
            + "}");
    }

    // -----------------------------------------------------------------------
    // Item 32 — POST /admin/members?action=add|remove&nodeId=...&host=...&raftPort=...&httpPort=...
    // -----------------------------------------------------------------------

    /**
     * Add or remove a voter via a committed Raft config-change entry.
     *
     * <p>Request (POST): {@code /admin/members?action=add|remove&nodeId=N1&host=h&raftPort=7000&httpPort=8080}
     * <br>Response 200: {@code {"status":"committed","index":N,"action":"add","nodeId":"N1"}}
     * <br>Response 202: {@code {"status":"pending"}} — write may still commit
     * <br>Response 307: to leader when not leader
     */
    private void handleMembers(HttpExchange ex) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) {
            KeysHandler.sendText(ex, 405, "{\"error\":\"Method Not Allowed\"}");
            return;
        }
        Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
        String action  = q.get("action");
        String nodeId  = q.get("nodeId");
        if (action == null || nodeId == null || nodeId.isBlank()) {
            KeysHandler.sendJson(ex, 400,
                "{\"error\":\"required: action (add|remove) and nodeId\"}");
            return;
        }
        byte changeAction;
        if ("add".equalsIgnoreCase(action)) {
            changeAction = ConfigChangeCommand.ADD_VOTER;
        } else if ("remove".equalsIgnoreCase(action)) {
            changeAction = ConfigChangeCommand.REMOVE_VOTER;
        } else {
            KeysHandler.sendJson(ex, 400, "{\"error\":\"action must be add or remove\"}");
            return;
        }
        String host     = q.getOrDefault("host", "");
        int    raftPort = 0;
        int    httpPort = 0;
        try {
            if (q.containsKey("raftPort")) raftPort = Integer.parseInt(q.get("raftPort"));
            if (q.containsKey("httpPort")) httpPort = Integer.parseInt(q.get("httpPort"));
        } catch (NumberFormatException e) {
            KeysHandler.sendJson(ex, 400, "{\"error\":\"raftPort/httpPort must be integers\"}");
            return;
        }
        byte[] cmd = ConfigChangeCommand.encode(changeAction, nodeId.trim(), host, raftPort, httpPort);
        try {
            CommitResult res = raft.appendCommandWithResult(cmd).get(5, SECONDS);
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"committed\",\"index\":" + res.index().value()
                + ",\"action\":\"" + action.toLowerCase(java.util.Locale.ROOT) + "\""
                + ",\"nodeId\":\"" + KeysHandler.escape(nodeId.trim()) + "\"}");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof NotLeaderException nle) {
                io.kronos.common.model.NodeId leader = nle.knownLeader();
                if (leader != null) {
                    ex.getResponseHeaders().set("Location",
                        "http://" + leader.value() + "/admin/members");
                    KeysHandler.sendJson(ex, 307,
                        "{\"error\":\"not leader\",\"leader\":\"" + KeysHandler.escape(leader.value()) + "\"}");
                } else {
                    KeysHandler.sendJson(ex, 503, "{\"error\":\"not leader\"}");
                }
            } else {
                KeysHandler.sendJson(ex, 503, "{\"error\":\"cluster unavailable\"}");
            }
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendJson(ex, 503, "{\"error\":\"interrupted\"}");
        }
    }

    // -----------------------------------------------------------------------
    // Item 135 — POST /admin/unseal  and  POST /admin/seal
    // -----------------------------------------------------------------------

    private void handleUnseal(HttpExchange ex) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) {
            KeysHandler.sendText(ex, 405, "{\"error\":\"POST required\"}");
            return;
        }
        SealManager sm2 = sealManager;
        if (sm2 == null) {
            KeysHandler.sendJson(ex, 400, "{\"error\":\"seal mode not configured\"}");
            return;
        }
        byte[] body = ex.getRequestBody().readAllBytes();
        String token = extractField(new String(body, StandardCharsets.UTF_8), "token");
        if (token == null || token.isEmpty()) {
            KeysHandler.sendJson(ex, 400, "{\"error\":\"token required\"}");
            return;
        }
        try {
            sm2.unseal(token);
            KeysHandler.sendJson(ex, 200, "{\"status\":\"unsealed\"}");
        } catch (IllegalStateException e) {
            KeysHandler.sendJson(ex, 400,
                "{\"error\":\"" + KeysHandler.escape(e.getMessage()) + "\"}");
        } catch (SecurityException e) {
            KeysHandler.sendJson(ex, 403, "{\"error\":\"invalid unseal token\"}");
        }
    }

    private void handleSeal(HttpExchange ex) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) {
            KeysHandler.sendText(ex, 405, "{\"error\":\"POST required\"}");
            return;
        }
        SealManager sm2 = sealManager;
        if (sm2 == null) {
            KeysHandler.sendJson(ex, 400, "{\"error\":\"seal mode not configured\"}");
            return;
        }
        sm2.seal();
        KeysHandler.sendJson(ex, 200, "{\"status\":\"sealed\"}");
    }

    /** Extracts a JSON string field value by naive pattern match. */
    private static String extractField(String json, String field) {
        String search = "\"" + field + "\"";
        int ki = json.indexOf(search);
        if (ki < 0) return null;
        int ci = json.indexOf(':', ki + search.length());
        if (ci < 0) return null;
        int qi = json.indexOf('"', ci + 1);
        if (qi < 0) return null;
        int qe = qi + 1;
        while (qe < json.length()) {
            char ch = json.charAt(qe);
            if (ch == '\\') { qe += 2; continue; }
            if (ch == '"') break;
            qe++;
        }
        return qe < json.length() ? json.substring(qi + 1, qe) : null;
    }

    // -----------------------------------------------------------------------
    // Item 33 — POST /admin/transfer-leadership?target=<nodeId>
    // -----------------------------------------------------------------------

    private void handleTransferLeadership(HttpExchange ex) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) {
            KeysHandler.sendText(ex, 405, "{\"error\":\"Method Not Allowed\"}");
            return;
        }
        if (raft.role() != RaftRole.LEADER) {
            KeysHandler.sendJson(ex, 503, "{\"error\":\"not leader\"}");
            return;
        }
        Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
        String target = q.get("target");
        if (target == null || target.isBlank()) {
            KeysHandler.sendJson(ex, 400, "{\"error\":\"missing query parameter: target\"}");
            return;
        }
        io.kronos.common.model.NodeId targetId = io.kronos.common.model.NodeId.of(target.trim());
        try {
            boolean sent = raft.transferLeadership(targetId).get(5, SECONDS);
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"transfer initiated\",\"target\":\"" + KeysHandler.escape(target) + "\""
                + ",\"accepted\":" + sent + "}");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof NotLeaderException) {
                KeysHandler.sendJson(ex, 503, "{\"error\":\"not leader\"}");
            } else if (cause instanceof IllegalArgumentException) {
                KeysHandler.sendJson(ex, 400,
                    "{\"error\":\"" + KeysHandler.escape(cause.getMessage()) + "\"}");
            } else {
                KeysHandler.sendJson(ex, 503,
                    "{\"error\":\"transfer failed: " + KeysHandler.escape(String.valueOf(cause)) + "\"}");
            }
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202,
                "{\"status\":\"pending\",\"target\":\"" + KeysHandler.escape(target) + "\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendJson(ex, 503, "{\"error\":\"interrupted\"}");
        }
    }

    private void handleBackup(HttpExchange ex) throws IOException {
        if (!"GET".equals(ex.getRequestMethod())) {
            KeysHandler.sendText(ex, 405, "{\"error\":\"Method Not Allowed\"}");
            return;
        }
        Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
        String atStr = q.get("at");
        if (atStr == null) {
            KeysHandler.sendJson(ex, 400, "{\"error\":\"'at' parameter is required\"}");
            return;
        }
        long logIndex;
        try {
            logIndex = Long.parseLong(atStr.trim());
            if (logIndex < 0) throw new NumberFormatException();
        } catch (NumberFormatException e) {
            KeysHandler.sendJson(ex, 400, "{\"error\":\"invalid 'at' parameter\"}");
            return;
        }

        long commitIndex = raft.commitIndex().value();
        if (logIndex > commitIndex) {
            if (raft.role() != io.kronos.raft.core.RaftRole.LEADER) {
                redirectToLeader(ex, logIndex);
                return;
            } else {
                KeysHandler.sendJson(ex, 400, "{\"error\":\"requested revision is ahead of commitIndex " + commitIndex + "\"}");
                return;
            }
        }
        long minRev = sm.minRevision();
        if (logIndex < minRev) {
            KeysHandler.sendJson(ex, 410, "{\"error\":\"requested revision " + logIndex + " is compacted. minRev=" + minRev + "\"}");
            return;
        }

        List<String> keys = sm.keysAtRevision(null, null, Integer.MAX_VALUE, logIndex);

        ex.getResponseHeaders().set("Content-Type", "application/zip");
        ex.getResponseHeaders().set("Content-Disposition", "attachment; filename=\"kronos-backup-" + logIndex + ".zip\"");
        ex.sendResponseHeaders(200, 0);

        try (ZipOutputStream zos = new ZipOutputStream(ex.getResponseBody())) {
            zos.putNextEntry(new ZipEntry("backup.json"));

            Writer writer = new OutputStreamWriter(zos, StandardCharsets.UTF_8);
            writer.write("{\n");
            writer.write("  \"metadata\": {\n");
            writer.write("    \"revision\": " + logIndex + ",\n");
            writer.write("    \"timestamp\": " + System.currentTimeMillis() + ",\n");
            writer.write("    \"count\": " + keys.size() + "\n");
            writer.write("  },\n");
            writer.write("  \"entries\": [\n");

            Base64.Encoder b64 = Base64.getEncoder();
            for (int idx = 0; idx < keys.size(); idx++) {
                String key = keys.get(idx);
                byte[] val = sm.getAtRevision(key, logIndex).orElse(null);
                if (val != null) {
                    String keyB64 = b64.encodeToString(key.getBytes(StandardCharsets.UTF_8));
                    String valB64 = b64.encodeToString(val);
                    writer.write("    {\n");
                    writer.write("      \"key\": \"" + keyB64 + "\",\n");
                    writer.write("      \"value\": \"" + valB64 + "\"\n");
                    if (idx < keys.size() - 1) {
                        writer.write("    },\n");
                    } else {
                        writer.write("    }\n");
                    }
                }
            }
            writer.write("  ]\n");
            writer.write("}\n");
            writer.flush();
            zos.closeEntry();
        }
    }

    private void redirectToLeader(HttpExchange ex, long logIndex) throws IOException {
        NodeId leader = raft.currentLeader();
        if (leader != null) {
            String httpAddr = peerHttpAddresses.get(leader);
            if (httpAddr != null) {
                String location = KeysHandler.toUrl(httpAddr) + "/admin/backup?at=" + logIndex;
                ex.getResponseHeaders().set("Location", location);
                KeysHandler.sendText(ex, 307,
                    "{\"error\":\"not leader\",\"leader\":\""
                    + KeysHandler.escape(leader.value()) + "\"}");
                return;
            }
        }
        KeysHandler.sendJson(ex, 503, "{\"error\":\"not leader\"}");
    }
}
