package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.json.Json;
import io.kronos.common.json.JsonException;
import io.kronos.common.json.JsonNode;
import io.kronos.common.model.NodeId;
import io.kronos.common.util.CRC32Util;
import io.kronos.raft.core.CommitResult;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;

import java.io.IOException;
import java.io.OutputStream;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Handles /keys/{key} — GET (linearizable read), PUT (write), DELETE, and
 * POST /keys/{key}/cas (compare-and-swap).
 *
 * Non-leader nodes return 307 with a Location header pointing to the leader's
 * HTTP address when it is known, or an X-Raft-Leader header otherwise.
 */
final class KeysHandler implements HttpHandler {

    private static final String PREFIX                  = "/keys/";
    private static final String CLUSTER_UNAVAILABLE_JSON = "{\"error\":\"cluster unavailable\"}";

    /**
     * Upper bound on a request body. Kept well below the 64 MiB RPC frame limit
     * (which is the hard cap on what can be replicated), with margin for AppendEntries
     * framing overhead (prev-index, term, commit-index fields) so a max-body PUT is
     * always encodeable as a single AppendEntries frame without overflow.
     */
    private static final int MAX_BODY_BYTES = 32 * 1024 * 1024; // 32 MiB

    /**
     * Maximum encoded command size that is guaranteed to fit inside the 64 MiB
     * RPC frame after adding AppendEntries framing overhead (~100 B). A value or
     * batch that encodes larger must be rejected at the API edge: the leader would
     * commit it locally, then every replication attempt would throw on encode and
     * the entry could never reach followers — permanently wedging the cluster.
     */
    static final int MAX_COMMAND_BYTES = 60 * 1024 * 1024; // 60 MiB (leaves 4 MiB headroom)

    /**
     * Upper bound on a key's UTF-8 byte length. The command encoding uses
     * {@code writeUTF}, which hard-fails above 65535 bytes — without this check at
     * the edge, an oversized key turns into an opaque 500 deep in encoding (or, in
     * a batch, a whole-batch failure) instead of a clean 400 here.
     */
    static final int MAX_KEY_BYTES = 65_535;

    /**
     * Threshold above which a PUT body is automatically split into multiple chunk
     * entries committed to the Raft log sequentially, followed by a manifest entry
     * that assembles them on apply (item 133). Values at or below this threshold use
     * the existing single-entry PUT path. The threshold is set to 8 MiB so each chunk
     * fits comfortably inside the 64 MiB frame limit and the Raft batch byte budget.
     */
    private static final int CHUNK_THRESHOLD = 8 * 1024 * 1024; // 8 MiB

    /**
     * Maximum length of an {@code Idempotency-Key} header value. Bounds the per-command
     * overhead the dedup wrapper adds and stops an attacker bloating log entries.
     */
    static final int MAX_IDEMPOTENCY_KEY_LEN = 256;

    /**
     * If the request carries an {@code Idempotency-Key} header (items 4/148), wraps the
     * encoded command so a retried request with the same key is recognised at apply time
     * and returns the original result instead of re-applying — making PUT/DELETE/CAS/batch
     * retries safe after an HTTP timeout. Clients must use a fresh, globally-unique key
     * (e.g. a UUID) per logical operation. Returns the possibly-wrapped command, or null
     * after sending a 400 when the key is malformed (caller must then stop).
     */
    static byte[] applyIdempotency(HttpExchange ex, byte[] command) throws IOException {
        String idem = ex.getRequestHeaders().getFirst("Idempotency-Key");
        if (idem == null || idem.isEmpty()) {
            return command;
        }
        if (idem.length() > MAX_IDEMPOTENCY_KEY_LEN) {
            sendText(ex, 400, "{\"error\":\"Idempotency-Key too long\"}");
            return null;
        }
        return CommandEncoder.encodeDedup(idem, 1L, command);
    }

    private final RaftNode       raft;
    private final KvStateMachine sm;
    private final Map<NodeId, String> peerHttpAddresses;
    private final WriteThrottle  throttle;

    KeysHandler(RaftNode raft, KvStateMachine sm, Map<NodeId, String> peerHttpAddresses) {
        this(raft, sm, peerHttpAddresses, new WriteThrottle(Integer.MAX_VALUE));
    }

    KeysHandler(RaftNode raft, KvStateMachine sm, Map<NodeId, String> peerHttpAddresses,
                WriteThrottle throttle) {
        this.raft              = raft;
        this.sm                = sm;
        this.peerHttpAddresses = peerHttpAddresses;
        this.throttle          = throttle;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            String path = ex.getRequestURI().getPath();
            String rest = path.substring(PREFIX.length()); // everything after "/keys/"

            // Item 50 — key history endpoint
            boolean isHistory      = rest.endsWith("/history");
            // Item 141 — get-and-set / get-and-delete endpoints
            boolean isGetAndSet    = !isHistory && rest.endsWith("/get-and-set");
            boolean isGetAndDelete = !isHistory && rest.endsWith("/get-and-delete");
            // Item 150 — alias endpoint
            boolean isAlias        = !isHistory && rest.endsWith("/alias");
            boolean isCas          = !isHistory && rest.endsWith("/cas");

            String key;
            if (isHistory) {
                key = rest.substring(0, rest.length() - "/history".length());
            } else if (isGetAndSet) {
                key = rest.substring(0, rest.length() - "/get-and-set".length());
            } else if (isGetAndDelete) {
                key = rest.substring(0, rest.length() - "/get-and-delete".length());
            } else if (isAlias) {
                key = rest.substring(0, rest.length() - "/alias".length());
            } else if (isCas) {
                key = rest.substring(0, rest.length() - 4);
            } else {
                key = rest;
            }

            if (key.isEmpty()) {
                sendText(ex, 400, "Key must not be empty");
                return;
            }
            if (key.getBytes(StandardCharsets.UTF_8).length > MAX_KEY_BYTES) {
                sendText(ex, 400, "{\"error\":\"key exceeds " + MAX_KEY_BYTES + " bytes\"}");
                return;
            }

            // Item 152 — sys/ keys are read-only synthetic keys
            if (key.startsWith("sys/") || key.startsWith("/sys/")) {
                handleSysKey(ex, key);
                return;
            }

            String method = ex.getRequestMethod();
            if (isHistory) {
                if ("GET".equals(method)) {
                    handleHistory(ex, key);
                } else {
                    sendText(ex, 405, "{\"error\":\"Method Not Allowed\"}");
                }
            } else if (isGetAndSet && "POST".equals(method)) {
                handleGetAndSet(ex, key);
            } else if (isGetAndDelete && "POST".equals(method)) {
                handleGetAndDelete(ex, key);
            } else if (isAlias && "POST".equals(method)) {
                handleCreateAlias(ex, key);
            } else if (isCas) {
                if ("POST".equals(method)) {
                    handleCas(ex, key);
                } else {
                    // Any path ending "/cas" is routed to CAS, so a key literally
                    // named "x/cas" is unreachable — reject explicitly rather than
                    // confusing the caller with a generic 405.
                    sendText(ex, 400, "{\"error\":\"keys ending in /cas are reserved "
                        + "for the compare-and-swap endpoint (POST /keys/{key}/cas)\"}");
                }
            } else {
                switch (method) {
                    case "GET"    -> handleGet(ex, key);
                    case "HEAD"   -> handleHead(ex, key);
                    case "PUT"    -> handlePut(ex, key);
                    case "DELETE" -> handleDelete(ex, key);
                    default       -> sendText(ex, 405, "Method Not Allowed");
                }
            }
        } finally {
            ex.close();
        }
    }

    // -----------------------------------------------------------------------

    /** Item 50 — GET /keys/{key}/history?limit=N */
    private void handleHistory(HttpExchange ex, String key) throws IOException {
        if (key.isEmpty()) {
            sendText(ex, 400, "{\"error\":\"key required\"}");
            return;
        }
        int limit = 50;
        String rawQuery = ex.getRequestURI().getRawQuery();
        if (rawQuery != null) {
            for (String param : rawQuery.split("&")) {
                if (param.startsWith("limit=")) {
                    try {
                        limit = Math.min(100, Math.max(1, Integer.parseInt(param.substring(6))));
                    } catch (NumberFormatException ignored) { /* use default */ }
                }
            }
        }
        List<KvStateMachine.HistoryEntry> history = sm.getHistory(key, limit);
        Base64.Encoder b64 = Base64.getEncoder();
        StringBuilder sb = new StringBuilder();
        sb.append("{\"key\":\"").append(escape(key)).append("\",\"history\":[");
        boolean first = true;
        for (KvStateMachine.HistoryEntry entry : history) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            sb.append("{\"rev\":").append(entry.rev())
              .append(",\"op\":\"").append(entry.op()).append("\"");
            if (entry.value() != null) {
                sb.append(",\"value\":\"").append(b64.encodeToString(entry.value())).append("\"");
            } else {
                sb.append(",\"value\":null");
            }
            sb.append('}');
        }
        sb.append("],\"count\":").append(history.size()).append('}');
        sendText(ex, 200, sb.toString());
    }

    // -----------------------------------------------------------------------

    private void handleGet(HttpExchange ex, String key) throws IOException {
        String rawQuery = ex.getRequestURI().getRawQuery();
        Map<String, String> q = QueryParams.parse(rawQuery);

        // Item 145 — read-your-writes: wait until lastApplied >= minIndex
        String minIdxStr = q.get("min-index");
        if (minIdxStr != null) {
            try {
                long minIndex = Long.parseLong(minIdxStr);
                if (!waitForIndex(ex, minIndex)) {
                    return; // 503 already sent
                }
            } catch (NumberFormatException e) {
                sendText(ex, 400, "{\"error\":\"min-index must be a number\"}");
                return;
            }
        }

        // ?consistency=stale: serve straight from the local store. Works on any
        // node (followers included) and skips the leadership round-trip, at the
        // cost of possibly returning slightly out-of-date data.
        if (QueryParams.wantsStale(rawQuery)) {
            ex.getResponseHeaders().set("X-Kronos-Consistency", "stale");
            serveValue(ex, key, q);
            return;
        }

        try {
            raft.confirmLeadership().get(2, SECONDS);
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), key);
            return;
        } catch (TimeoutException e) {
            sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
            return;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
            return;
        }

        serveValue(ex, key, q);
    }

    /**
     * Item 145 — read-your-writes: busy-poll until lastApplied >= minIndex or
     * timeout (5s). Returns true if the condition is met; false if 503 was sent.
     */
    private boolean waitForIndex(HttpExchange ex, long minIndex) throws IOException {
        int maxIter = 500; // 500 * 10ms = 5s
        for (int i = 0; i < maxIter; i++) {
            if (raft.lastApplied().value() >= minIndex) {
                return true;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
                return false;
            }
        }
        long current = raft.lastApplied().value();
        sendJson(ex, 503,
            "{\"error\":\"index not yet applied\",\"required\":" + minIndex
            + ",\"current\":" + current + "}");
        return false;
    }

    private void serveValue(HttpExchange ex, String key, Map<String, String> q) throws IOException {
        // Item 48 — MVCC time-travel read: ?at=<logIndex>
        String atParam = q.get("at");
        if (atParam != null) {
            serveValueAtRevision(ex, key, atParam);
            return;
        }
        // Item 150 — alias resolution: ?follow-alias=false skips it
        boolean followAlias = !"false".equals(q.get("follow-alias"));
        byte[] value = sm.get(key, followAlias);
        if (value == null) {
            sendText(ex, 404, "{\"error\":\"not found\"}");
        } else {
            // Item 55 — add CRC32 checksum header so clients can detect corruption
            // in the HTTP transport layer independently of TLS integrity.
            long crc = CRC32Util.compute(value) & 0xFFFFFFFFL;
            ex.getResponseHeaders().set("X-Kronos-Checksum",
                "crc32=" + String.format("%08x", crc));
            // Item 147 — ETag based on last-modified revision
            long keyRev = sm.keyRevision(key);
            ex.getResponseHeaders().set("ETag", "\"" + keyRev + "\"");
            // Item 65 — per-key metadata headers
            ex.getResponseHeaders().set("X-Kronos-Rev", String.valueOf(keyRev));
            long createdAt = sm.keyCreatedAt(key);
            if (createdAt > 0) {
                ex.getResponseHeaders().set("X-Kronos-Created", String.valueOf(createdAt));
            }
            long version = sm.keyVersion(key);
            if (version > 0) {
                ex.getResponseHeaders().set("X-Kronos-Version", String.valueOf(version));
            }
            ex.getResponseHeaders().set("X-Kronos-Size", String.valueOf(value.length));
            ex.getResponseHeaders().set("Content-Type", "application/octet-stream");
            ex.sendResponseHeaders(200, value.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(value);
            }
        }
    }

    /** Item 48 — serves the value of a key at a historical Raft log index. */
    private void serveValueAtRevision(HttpExchange ex, String key, String atParam)
            throws IOException {
        long logIndex;
        try {
            logIndex = Long.parseLong(atParam.trim());
            if (logIndex < 0) {
                throw new NumberFormatException("negative");
            }
        } catch (NumberFormatException e) {
            sendJson(ex, 400, "{\"error\":\"invalid 'at' parameter\"}");
            return;
        }
        long minRev = sm.getMvccMinRevision();
        if (logIndex < minRev) {
            sendJson(ex, 410,
                "{\"error\":\"revision compacted\",\"minRevision\":" + minRev + "}");
            return;
        }
        java.util.Optional<byte[]> valueOpt = sm.getAtRevision(key, logIndex);
        if (valueOpt.isEmpty()) {
            sendJson(ex, 404, "{\"error\":\"not found at revision " + logIndex + "\"}");
            return;
        }
        byte[] value = valueOpt.get();
        ex.getResponseHeaders().set("X-Kronos-Rev", String.valueOf(logIndex));
        ex.getResponseHeaders().set("Content-Type", "application/octet-stream");
        ex.sendResponseHeaders(200, value.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(value);
        }
    }

    /**
     * Item 65/147 — HEAD /keys/{key}: returns metadata headers without the body.
     */
    private void handleHead(HttpExchange ex, String key) throws IOException {
        byte[] value = sm.get(key);
        if (value == null) {
            ex.sendResponseHeaders(404, -1);
        } else {
            long keyRev   = sm.keyRevision(key);
            long createdAt = sm.keyCreatedAt(key);
            long version   = sm.keyVersion(key);
            ex.getResponseHeaders().set("ETag",             "\"" + keyRev + "\"");
            ex.getResponseHeaders().set("X-Kronos-Rev",     String.valueOf(keyRev));
            ex.getResponseHeaders().set("X-Kronos-Size",    String.valueOf(value.length));
            if (createdAt > 0) {
                ex.getResponseHeaders().set("X-Kronos-Created", String.valueOf(createdAt));
            }
            if (version > 0) {
                ex.getResponseHeaders().set("X-Kronos-Version", String.valueOf(version));
            }
            ex.getResponseHeaders().set("Content-Type", "application/octet-stream");
            ex.sendResponseHeaders(200, -1);
        }
    }

    /**
     * Item 176 — maintenance mode guard. Returns true (and sends 503) if the cluster
     * is in maintenance mode. Skips the check for keys under {@code /sys/} so admin
     * operations can still toggle maintenance mode even while it is active.
     */
    private boolean isMaintenanceMode(HttpExchange ex, String key) throws IOException {
        if (key.startsWith("sys/") || key.startsWith("/sys/")) {
            return false; // admin keys are exempt
        }
        byte[] flag = sm.get(AdminHandler.MAINTENANCE_KEY);
        if (flag != null) {
            sendText(ex, 503, "{\"error\":\"cluster in maintenance mode\"}");
            return true;
        }
        return false;
    }

    private void handlePut(HttpExchange ex, String key) throws IOException {
        // Quick non-leader check BEFORE reading the body. Reading up to 32 MiB then
        // discarding it to send a 307 wastes bandwidth and ties up the worker thread.
        // The definitive not-leader check still happens inside appendCommand; this is
        // only a best-effort early bail-out for the common case.
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()), key);
            return;
        }
        if (isMaintenanceMode(ex, key)) {
            return;
        }
        // Item 169 — drain mode check for writes
        if (DrainState.isDraining()) {
            ex.getResponseHeaders().set("Retry-After", "5");
            sendText(ex, 503, "{\"error\":\"node draining\"}");
            return;
        }

        // Check for ?ttl=<ms> param to use TTL_PUT instead of a plain PUT (item 34)
        String rawQuery = ex.getRequestURI().getRawQuery();
        Map<String, String> q = QueryParams.parse(rawQuery);
        String ttlStr = q.get("ttl");

        try {
            byte[] value = readBoundedBody(ex);

            // Item 64 — write-time value schema check. Schema stored under
            // "sys/schemas/<key>" as a regex pattern (UTF-8). Reject with 409
            // when the incoming value does not match.
            String schemaRejection = checkSchema(key, value);
            if (schemaRejection != null) {
                sendText(ex, 409, schemaRejection);
                return;
            }

            byte[] command;

            // Item 147 — If-None-Match: * means create-if-absent
            String ifNoneMatch = ex.getRequestHeaders().getFirst("If-None-Match");
            // Item 147 — If-Match: "<N>" means CAS on current value
            String ifMatch = ex.getRequestHeaders().getFirst("If-Match");
            // Item 151 — write-once
            boolean writeOnce = "true".equals(q.get("write-once"));

            if (writeOnce) {
                command = CommandEncoder.encodeWriteOncePut(key, value);
            } else if (ifNoneMatch != null) {
                // If-None-Match: * => key must be absent (CAS with empty expected)
                command = CommandEncoder.encodeCas(key, new byte[0], value);
            } else if (ifMatch != null) {
                // If-Match: "<N>" => read current, CAS if value matches or 412
                byte[] current = sm.get(key);
                if (current == null) {
                    // Key doesn't exist; If-Match fails
                    sendText(ex, 412, "{\"error\":\"precondition failed\"}");
                    return;
                }
                // Extract the revision from If-Match (we use CAS on the actual bytes)
                command = CommandEncoder.encodeCas(key, current, value);
            } else if (ttlStr != null) {
                long ttlMs;
                try {
                    ttlMs = Long.parseLong(ttlStr);
                } catch (NumberFormatException nfe) {
                    sendText(ex, 400, "{\"error\":\"ttl must be a number of milliseconds\"}");
                    return;
                }
                if (ttlMs <= 0) {
                    sendText(ex, 400, "{\"error\":\"ttl must be positive\"}");
                    return;
                }
                command = CommandEncoder.encodeTtlPut(key, value, System.currentTimeMillis() + ttlMs);
            } else if (value.length > CHUNK_THRESHOLD) {
                // Item 133 — large-value chunking: split into multiple Raft entries so
                // no single entry approaches the 64 MiB RPC frame limit.
                String idempotencyKey = ex.getRequestHeaders().getFirst("Idempotency-Key");
                if (idempotencyKey != null && idempotencyKey.length() > MAX_IDEMPOTENCY_KEY_LEN) {
                    sendText(ex, 400, "{\"error\":\"Idempotency-Key too long\"}");
                    return;
                }
                long manifestIndex = commitChunked(ex, key, value, idempotencyKey);
                if (manifestIndex >= 0) {
                    ex.getResponseHeaders().set("X-Kronos-Index", String.valueOf(manifestIndex));
                    ex.getResponseHeaders().set("X-Kronos-Chunked", "true");
                    sendJson(ex, 200,
                        "{\"status\":\"committed\",\"index\":" + manifestIndex
                        + ",\"chunked\":true"
                        + ",\"leader\":\"" + escape(String.valueOf(raft.id().value())) + "\"}");
                }
                return;
            } else {
                command = CommandEncoder.encodePut(key, value);
            }
            if (command.length > MAX_COMMAND_BYTES) {
                sendText(ex, 413, "{\"error\":\"encoded command exceeds replication frame limit\"}");
                return;
            }
            if (writeOnce) {
                // Use commitCasAndRespond-style to report 409 if key already exists
                commitWriteOnceAndRespond(ex, command, key);
            } else {
                commitAndRespondWithIndex(ex, command, key);
            }
        } catch (RequestBodyTooLargeException e) {
            sendText(ex, 413, "{\"error\":\"request body too large\"}");
        }
    }

    /**
     * Item 133 — commits a value too large for a single PUT entry by splitting it
     * into sequential CHUNK_DATA entries followed by a CHUNK_MANIFEST entry. Each
     * chunk is committed synchronously before the next is sent, so a partial failure
     * leaves orphaned chunk entries in the log — harmless because they are only
     * assembled on CHUNK_MANIFEST and are excluded from client listings and snapshots.
     * Returns the manifest's committed index for the response body, or sends an error
     * and returns -1 if any commit fails.
     */
    private long commitChunked(HttpExchange ex, String key, byte[] value, String idempotencyKey)
            throws IOException {
        int chunkSize = CHUNK_THRESHOLD;
        int totalChunks = (value.length + chunkSize - 1) / chunkSize;

        if (!throttle.tryAcquire()) {
            sendOverloaded(ex);
            return -1;
        }
        try {
            // Commit each chunk as an independent log entry
            for (int i = 0; i < totalChunks; i++) {
                int start = i * chunkSize;
                int end   = Math.min(start + chunkSize, value.length);
                byte[] chunkData = java.util.Arrays.copyOfRange(value, start, end);
                byte[] cmd = CommandEncoder.encodeChunkData(key, i, chunkData);
                // If an Idempotency-Key was provided, wrap each chunk command so that
                // a retry with the same key is deduplicated. We append "!ci<i>" to
                // distinguish individual chunks from one another and from the manifest.
                if (idempotencyKey != null) {
                    cmd = CommandEncoder.encodeDedup(idempotencyKey + "!ci" + i, 1L, cmd);
                }
                try {
                    raft.appendCommandWithResult(cmd).get(5, java.util.concurrent.TimeUnit.SECONDS);
                } catch (ExecutionException e) {
                    redirectToLeader(ex, e.getCause(), key);
                    return -1;
                } catch (java.util.concurrent.TimeoutException e) {
                    sendJson(ex, 202,
                        "{\"status\":\"pending\","
                        + "\"message\":\"chunk commit in progress — retry with Idempotency-Key\"}");
                    return -1;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
                    return -1;
                }
            }

            // Commit the manifest — this triggers assembly on all nodes
            byte[] manifest = CommandEncoder.encodeChunkManifest(key, totalChunks, value.length);
            if (idempotencyKey != null) {
                manifest = CommandEncoder.encodeDedup(idempotencyKey + "!cm", 1L, manifest);
            }
            try {
                CommitResult res = raft.appendCommandWithResult(manifest)
                    .get(5, java.util.concurrent.TimeUnit.SECONDS);
                return res.index().value();
            } catch (ExecutionException e) {
                redirectToLeader(ex, e.getCause(), key);
                return -1;
            } catch (java.util.concurrent.TimeoutException e) {
                sendJson(ex, 202,
                    "{\"status\":\"pending\","
                    + "\"message\":\"manifest commit in progress — poll /cluster commitIndex\"}");
                return -1;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
                return -1;
            }
        } finally {
            throttle.release();
        }
    }

    private void handleDelete(HttpExchange ex, String key) throws IOException {
        if (isMaintenanceMode(ex, key)) {
            return;
        }
        // Item 169 — drain mode check
        if (DrainState.isDraining()) {
            ex.getResponseHeaders().set("Retry-After", "5");
            sendText(ex, 503, "{\"error\":\"node draining\"}");
            return;
        }
        // Item 147 — If-Match: ensure key exists (we can't atomically check-on-revision without
        // a new command type, so we do a stale read here; TOCTOU window is acceptable)
        String ifMatch = ex.getRequestHeaders().getFirst("If-Match");
        if (ifMatch != null) {
            byte[] current = sm.get(key);
            if (current == null) {
                sendText(ex, 412, "{\"error\":\"precondition failed\"}");
                return;
            }
        }
        byte[] command = CommandEncoder.encodeDelete(key);
        commitAndRespondWithIndex(ex, command, key);
    }

    private void handleCas(HttpExchange ex, String key) throws IOException {
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()), key);
            return;
        }
        if (isMaintenanceMode(ex, key)) {
            return;
        }
        byte[] body;
        try {
            body = readBoundedBody(ex);
        } catch (RequestBodyTooLargeException e) {
            sendText(ex, 413, "{\"error\":\"request body too large\"}");
            return;
        }
        String json = new String(body, StandardCharsets.UTF_8);

        byte[] expected;
        byte[] newValue;
        try {
            JsonNode root = Json.parse(json);
            expected = base64Field(root, "expected");
            newValue = base64Field(root, "value");
        } catch (JsonException | IllegalArgumentException e) {
            expected = null;
            newValue = null;
        }
        if (expected == null || newValue == null) {
            sendText(ex, 400, "{\"error\":\"body must be {\\\"expected\\\":\\\"<base64>\\\",\\\"value\\\":\\\"<base64>\\\"}"
                + " (empty expected = key must be absent)\"}");
            return;
        }

        byte[] command = CommandEncoder.encodeCas(key, expected, newValue);
        commitCasAndRespond(ex, command, key);
    }

    private static byte[] base64Field(JsonNode root, String field) {
        if (!root.has(field)) {
            return null;
        }
        String raw = root.get(field).asString(null);
        return raw == null ? null : Base64.getDecoder().decode(raw);
    }

    // -----------------------------------------------------------------------

    /**
     * Reads the request body, refusing anything larger than {@link #MAX_BODY_BYTES}.
     * Throws {@link RequestBodyTooLargeException} instead of buffering an unbounded
     * amount of attacker-controlled data. Package-visible so sibling handlers
     * (e.g. {@link BatchHandler}) share the same bound.
     */
    static byte[] readBoundedBody(HttpExchange ex) throws IOException, RequestBodyTooLargeException {
        // Read one byte past the limit; if we get it, the body is over the cap.
        byte[] bytes = ex.getRequestBody().readNBytes(MAX_BODY_BYTES + 1);
        if (bytes.length > MAX_BODY_BYTES) {
            throw new RequestBodyTooLargeException();
        }
        return bytes;
    }

    /**
     * Item 142 — range delete: DELETE /keys?prefix=foo/ deletes all matching keys
     * atomically as a single BATCH command.
     */
    void handleRangeDelete(HttpExchange ex) throws IOException {
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()), "");
            return;
        }
        if (DrainState.isDraining()) {
            ex.getResponseHeaders().set("Retry-After", "5");
            sendText(ex, 503, "{\"error\":\"node draining\"}");
            return;
        }
        Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
        String prefix = q.get("prefix");
        if (prefix == null || prefix.isEmpty()) {
            sendText(ex, 400, "{\"error\":\"prefix parameter required for DELETE /keys\"}");
            return;
        }
        java.util.List<String> keys = sm.keys(prefix, null, 10_001);
        if (keys.size() > 10_000) {
            sendText(ex, 400, "{\"error\":\"too many keys — paginate\"}");
            return;
        }
        if (keys.isEmpty()) {
            sendJson(ex, 200, "{\"deleted\":0,\"status\":\"committed\",\"index\":0}");
            return;
        }
        java.util.List<CommandEncoder.BatchOp> ops = new java.util.ArrayList<>(keys.size());
        for (String k : keys) {
            ops.add(CommandEncoder.BatchOp.delete(k));
        }
        byte[] command = CommandEncoder.encodeBatch(ops);
        command = applyIdempotency(ex, command);
        if (command == null) {
            return;
        }
        if (!throttle.tryAcquire()) {
            sendOverloaded(ex);
            return;
        }
        try {
            CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
            ex.getResponseHeaders().set("X-Kronos-Index", String.valueOf(res.index().value()));
            sendJson(ex, 200,
                "{\"deleted\":" + keys.size()
                + ",\"status\":\"committed\",\"index\":" + res.index().value() + "}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), "");
        } catch (TimeoutException e) {
            sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        } finally {
            throttle.release();
        }
    }

    private void handleGetAndSet(HttpExchange ex, String key) throws IOException {
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()), key);
            return;
        }
        if (DrainState.isDraining()) {
            ex.getResponseHeaders().set("Retry-After", "5");
            sendText(ex, 503, "{\"error\":\"node draining\"}");
            return;
        }
        byte[] newValue;
        try {
            newValue = readBoundedBody(ex);
        } catch (RequestBodyTooLargeException e) {
            sendText(ex, 413, "{\"error\":\"request body too large\"}");
            return;
        }
        byte[] command = applyIdempotency(ex, CommandEncoder.encodeGetAndSet(key, newValue));
        if (command == null) {
            return;
        }
        if (!throttle.tryAcquire()) {
            sendOverloaded(ex);
            return;
        }
        try {
            CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
            Object prior = res.result();
            String priorB64 = prior instanceof byte[] bytes
                ? "\"" + java.util.Base64.getEncoder().encodeToString(bytes) + "\""
                : "null";
            ex.getResponseHeaders().set("X-Kronos-Index", String.valueOf(res.index().value()));
            sendJson(ex, 200,
                "{\"priorValue\":" + priorB64
                + ",\"status\":\"committed\",\"index\":" + res.index().value() + "}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), key);
        } catch (TimeoutException e) {
            sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        } finally {
            throttle.release();
        }
    }

    private void handleGetAndDelete(HttpExchange ex, String key) throws IOException {
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()), key);
            return;
        }
        if (DrainState.isDraining()) {
            ex.getResponseHeaders().set("Retry-After", "5");
            sendText(ex, 503, "{\"error\":\"node draining\"}");
            return;
        }
        byte[] command = applyIdempotency(ex, CommandEncoder.encodeGetAndDelete(key));
        if (command == null) {
            return;
        }
        if (!throttle.tryAcquire()) {
            sendOverloaded(ex);
            return;
        }
        try {
            CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
            Object prior = res.result();
            String priorB64 = prior instanceof byte[] bytes
                ? "\"" + java.util.Base64.getEncoder().encodeToString(bytes) + "\""
                : "null";
            ex.getResponseHeaders().set("X-Kronos-Index", String.valueOf(res.index().value()));
            sendJson(ex, 200,
                "{\"priorValue\":" + priorB64
                + ",\"status\":\"committed\",\"index\":" + res.index().value() + "}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), key);
        } catch (TimeoutException e) {
            sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        } finally {
            throttle.release();
        }
    }

    private void handleCreateAlias(HttpExchange ex, String key) throws IOException {
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()), key);
            return;
        }
        if (DrainState.isDraining()) {
            ex.getResponseHeaders().set("Retry-After", "5");
            sendText(ex, 503, "{\"error\":\"node draining\"}");
            return;
        }
        Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
        String target = q.get("target");
        if (target == null || target.isEmpty()) {
            sendText(ex, 400, "{\"error\":\"target query parameter required\"}");
            return;
        }
        byte[] command = CommandEncoder.encodeAlias(key, target);
        if (!throttle.tryAcquire()) {
            sendOverloaded(ex);
            return;
        }
        try {
            CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
            ex.getResponseHeaders().set("X-Kronos-Index", String.valueOf(res.index().value()));
            sendJson(ex, 200,
                "{\"status\":\"committed\",\"alias\":\"" + escape(key)
                + "\",\"target\":\"" + escape(target)
                + "\",\"index\":" + res.index().value() + "}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), key);
        } catch (TimeoutException e) {
            sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        } finally {
            throttle.release();
        }
    }

    /**
     * Item 152 — sys/ synthetic read-only keys. Returns computed cluster state
     * as plain text without going to the Raft log.
     */
    private void handleSysKey(HttpExchange ex, String key) throws IOException {
        // PUT/DELETE/CAS on sys/ keys → 403
        String method = ex.getRequestMethod();
        if (!"GET".equals(method) && !"HEAD".equals(method)) {
            sendText(ex, 403, "{\"error\":\"sys keys are read-only\"}");
            return;
        }
        // Strip leading slash and "sys/" prefix
        String name = key.startsWith("/") ? key.substring(1) : key;
        String value = switch (name) {
            case "sys/cluster/role"         -> raft.role().toString();
            case "sys/cluster/leader"       -> raft.currentLeader() != null
                                                ? raft.currentLeader().value() : "";
            case "sys/cluster/term"         -> String.valueOf(raft.currentTerm().value());
            case "sys/cluster/commit_index" -> String.valueOf(raft.commitIndex().value());
            case "sys/cluster/node_id"      -> raft.id().value();
            case "sys/version"              -> "1.0.0";
            default                         -> null;
        };
        if (value == null) {
            sendText(ex, 404, "{\"error\":\"not found\"}");
            return;
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        ex.getResponseHeaders().set("X-Kronos-Consistency", "stale");
        if ("HEAD".equals(method)) {
            ex.sendResponseHeaders(200, -1);
        } else {
            ex.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(bytes);
            }
        }
    }

    /**
     * Item 145 — add X-Kronos-Index header to write responses and send 200.
     */
    private void commitAndRespondWithIndex(HttpExchange ex, byte[] command, String key)
            throws IOException {
        command = applyIdempotency(ex, command);
        if (command == null) {
            return;
        }
        if (!throttle.tryAcquire()) {
            sendOverloaded(ex);
            return;
        }
        try {
            CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
            ex.getResponseHeaders().set("X-Kronos-Index", String.valueOf(res.index().value()));
            sendJson(ex, 200,
                "{\"status\":\"committed\",\"index\":" + res.index().value()
                + ",\"leader\":\"" + escape(String.valueOf(raft.id().value())) + "\"}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), key);
        } catch (TimeoutException e) {
            sendJson(ex, 202,
                "{\"status\":\"pending\","
                + "\"message\":\"commit in progress — poll /cluster commitIndex or retry\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        } finally {
            throttle.release();
        }
    }

    /**
     * Item 151 — write-once commit: reports 200 on success, 409 if key already exists.
     */
    private void commitWriteOnceAndRespond(HttpExchange ex, byte[] command, String key)
            throws IOException {
        command = applyIdempotency(ex, command);
        if (command == null) {
            return;
        }
        if (!throttle.tryAcquire()) {
            sendOverloaded(ex);
            return;
        }
        try {
            CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
            boolean written = Boolean.TRUE.equals(res.result());
            if (written) {
                ex.getResponseHeaders().set("X-Kronos-Index", String.valueOf(res.index().value()));
                sendJson(ex, 200,
                    "{\"status\":\"committed\",\"index\":" + res.index().value()
                    + ",\"leader\":\"" + escape(String.valueOf(raft.id().value())) + "\"}");
            } else {
                sendJson(ex, 409, "{\"error\":\"key is immutable\"}");
            }
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), key);
        } catch (TimeoutException e) {
            sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        } finally {
            throttle.release();
        }
    }

    private void commitAndRespond(HttpExchange ex, byte[] command, String key) throws IOException {
        commitAndRespondWithIndex(ex, command, key);
    }

    /**
     * Like {@link #commitAndRespond} but reports the CAS outcome: 200 when the swap
     * matched, 409 when the compare failed — previously the client could not tell.
     */
    private void commitCasAndRespond(HttpExchange ex, byte[] command, String key) throws IOException {
        command = applyIdempotency(ex, command);
        if (command == null) {
            return; // malformed Idempotency-Key — 400 already sent
        }
        if (!throttle.tryAcquire()) {
            sendOverloaded(ex);
            return;
        }
        try {
            CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
            boolean swapped = Boolean.TRUE.equals(res.result());
            ex.getResponseHeaders().set("X-Kronos-Index", String.valueOf(res.index().value()));
            sendJson(ex, swapped ? 200 : 409,
                "{\"status\":\"" + (swapped ? "committed" : "compare_failed")
                + "\",\"swapped\":" + swapped
                + ",\"index\":" + res.index().value()
                + ",\"leader\":\"" + escape(String.valueOf(raft.id().value())) + "\"}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), key);
        } catch (TimeoutException e) {
            sendJson(ex, 202,
                "{\"status\":\"pending\","
                + "\"message\":\"commit in progress — poll /cluster commitIndex or retry\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        } finally {
            throttle.release();
        }
    }

    private static void sendOverloaded(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Retry-After", "1");
        sendText(ex, 429, "{\"error\":\"too many in-flight writes\"}");
    }

    private void redirectToLeader(HttpExchange ex, Throwable cause, String key) throws IOException {
        if (cause instanceof NotLeaderException nle) {
            NodeId leader = nle.knownLeader();
            if (leader != null) {
                String httpAddr = peerHttpAddresses.get(leader);
                if (httpAddr != null) {
                    // Re-encode the key: it was URL-decoded out of the request path, so
                    // a key with reserved characters would otherwise produce a malformed
                    // (or subtly wrong) redirect URL.
                    String encodedKey = URLEncoder.encode(key, StandardCharsets.UTF_8)
                        .replace("+", "%20");
                    ex.getResponseHeaders().set("Location",
                        toUrl(httpAddr) + "/keys/" + encodedKey);
                    sendText(ex, 307, "{\"error\":\"not leader\","
                        + "\"leader\":\"" + escape(leader.value()) + "\"}");
                    return;
                }
                ex.getResponseHeaders().set("X-Raft-Leader", leader.value());
            }
            // A 307 without a Location header is a protocol violation that clients
            // handle unpredictably (hang, retry the same node, error). When we cannot
            // name a redirect target, say "try again shortly" honestly instead.
            ex.getResponseHeaders().set("Retry-After", "1");
            sendText(ex, 503, "{\"error\":\"not leader\","
                + "\"leader\":\"" + (leader != null ? escape(leader.value()) : "") + "\"}");
        } else {
            sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        }
    }

    // -----------------------------------------------------------------------

    /**
     * Produces the base URL for a {@code peers.http} address value, which may be
     * either a bare {@code host:port} (legacy) or a full URL with an explicit scheme
     * such as {@code https://host:port}. The explicit-scheme form lets operators
     * that front Kronos with TLS termination get correct redirect Location headers
     * instead of hard-coded {@code http://} URLs.
     */
    static String toUrl(String httpAddr) {
        if (httpAddr.startsWith("http://") || httpAddr.startsWith("https://")) {
            return httpAddr;
        }
        return "http://" + httpAddr;
    }

    static void sendJson(HttpExchange ex, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    static void sendText(HttpExchange ex, int status, String body) throws IOException {
        sendJson(ex, status, body);
    }

    /**
     * Escapes a string for safe inclusion inside a JSON string literal. Handles the
     * mandatory escapes plus any control character below 0x20, which a naive
     * {@code replace} of only quote/backslash would emit raw and produce invalid JSON.
     */
    static String escape(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 8);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"'  -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                default   -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.toString();
    }

    // -----------------------------------------------------------------------
    // Item 64 — write-time value schema validation
    // -----------------------------------------------------------------------

    /**
     * Checks whether {@code value} conforms to the schema registered for {@code key}.
     * Schemas are stored as UTF-8 regex patterns under {@code sys/schemas/<key>}.
     * Returns a JSON error string when the value fails validation, or {@code null}
     * when validation passes (or no schema is registered).
     */
    private String checkSchema(String key, byte[] value) {
        byte[] schemaBytes = sm.get("sys/schemas/" + key);
        if (schemaBytes == null) {
            return null; // no schema — allow anything
        }
        String pattern = new String(schemaBytes, StandardCharsets.UTF_8).trim();
        String candidate;
        try {
            candidate = new String(value, StandardCharsets.UTF_8);
        } catch (Exception e) {
            return "{\"error\":\"schema validation failed: value is not valid UTF-8\"}";
        }
        try {
            if (!candidate.matches(pattern)) {
                return "{\"error\":\"schema validation failed: value does not match registered pattern\""
                    + ",\"pattern\":\"" + escape(pattern) + "\"}";
            }
        } catch (java.util.regex.PatternSyntaxException e) {
            // Malformed schema stored in KV — log and allow the write to proceed
            return null;
        }
        return null; // validation passed
    }

    // -----------------------------------------------------------------------

    static final class RequestBodyTooLargeException extends Exception {
        private static final long serialVersionUID = 1L;
        RequestBodyTooLargeException() { super("request body too large"); }
    }
}
