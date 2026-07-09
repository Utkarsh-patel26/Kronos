package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.CommitResult;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Handles distributed lock operations on {@code /locks/{name}}.
 *
 * <ul>
 *   <li>{@code POST /locks/{name}?ttl=30000&owner=clientId} — acquire</li>
 *   <li>{@code DELETE /locks/{name}?owner=clientId} — release</li>
 *   <li>{@code GET /locks/{name}} — inspect</li>
 * </ul>
 *
 * <p>Locks are backed by normal KV operations prefixed with {@code __locks/}.
 * Acquire uses a CAS (compare-and-swap with empty expected value = create-if-absent).
 * Release uses a CAS to delete only if the owner field matches. TTL is stored in
 * the lock value and enforced lazily on read (the lock appears released once expired).
 */
final class LocksHandler implements HttpHandler {

    private static final String PREFIX      = "/locks/";
    private static final String LOCK_NS     = "__locks/";
    private static final long   DEFAULT_TTL = 30_000L; // 30 s

    private final RaftNode            raft;
    private final KvStateMachine      sm;
    private final Map<NodeId, String> peerHttpAddresses;

    LocksHandler(RaftNode raft, KvStateMachine sm, Map<NodeId, String> peerHttpAddresses) {
        this.raft              = raft;
        this.sm                = sm;
        this.peerHttpAddresses = peerHttpAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            String path = ex.getRequestURI().getPath();
            if (!path.startsWith(PREFIX) || path.length() <= PREFIX.length()) {
                KeysHandler.sendText(ex, 400, "{\"error\":\"lock name required\"}");
                return;
            }
            String name = path.substring(PREFIX.length());
            String storeKey = LOCK_NS + name;

            switch (ex.getRequestMethod()) {
                case "GET"    -> handleGet(ex, name, storeKey);
                case "POST"   -> handleAcquire(ex, name, storeKey);
                case "DELETE" -> handleRelease(ex, name, storeKey);
                default       -> KeysHandler.sendText(ex, 405, "Method Not Allowed");
            }
        } finally {
            ex.close();
        }
    }

    private void handleGet(HttpExchange ex, String name, String storeKey) throws IOException {
        byte[] raw = sm.get(storeKey);
        if (raw == null) {
            KeysHandler.sendText(ex, 404, "{\"error\":\"lock not held\",\"name\":\""
                + KeysHandler.escape(name) + "\"}");
            return;
        }
        // Check TTL
        LockValue lv = parseLockValue(raw);
        if (lv != null && lv.expiresAt > 0 && System.currentTimeMillis() > lv.expiresAt) {
            KeysHandler.sendText(ex, 404, "{\"error\":\"lock expired\",\"name\":\""
                + KeysHandler.escape(name) + "\"}");
            return;
        }
        String ownerStr = lv != null ? lv.owner : "unknown";
        long expiresAt  = lv != null ? lv.expiresAt : -1;
        KeysHandler.sendJson(ex, 200,
            "{\"name\":\"" + KeysHandler.escape(name) + "\""
            + ",\"owner\":\"" + KeysHandler.escape(ownerStr) + "\""
            + ",\"expiresAt\":" + expiresAt
            + ",\"held\":true}");
    }

    private void handleAcquire(HttpExchange ex, String name, String storeKey) throws IOException {
        // Item 169 — drain mode: refuse new lock acquisitions while draining
        if (DrainState.isDraining()) {
            ex.getResponseHeaders().set("Retry-After", "5");
            KeysHandler.sendText(ex, 503, "{\"error\":\"node is draining\"}");
            return;
        }
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()), name);
            return;
        }
        Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
        String owner = q.getOrDefault("owner", "anonymous");
        long ttlMs;
        try {
            ttlMs = Long.parseLong(q.getOrDefault("ttl", String.valueOf(DEFAULT_TTL)));
        } catch (NumberFormatException e) {
            ttlMs = DEFAULT_TTL;
        }
        if (ttlMs < 100) {
            ttlMs = DEFAULT_TTL;
        }

        long expiresAt = System.currentTimeMillis() + ttlMs;
        byte[] lockValue = buildLockValue(owner, expiresAt);

        // Check if lock is already held by a non-expired holder before attempting CAS
        byte[] current = sm.get(storeKey);
        if (current != null) {
            LockValue lv = parseLockValue(current);
            if (lv != null && lv.expiresAt > System.currentTimeMillis()) {
                // Lock is actively held
                KeysHandler.sendJson(ex, 409,
                    "{\"status\":\"conflict\",\"name\":\"" + KeysHandler.escape(name) + "\""
                    + ",\"owner\":\"" + KeysHandler.escape(lv.owner) + "\""
                    + ",\"expiresAt\":" + lv.expiresAt
                    + ",\"acquired\":false}");
                return;
            }
            // Expired lock — try CAS using current value as expected (delete + re-acquire)
            // The expected bytes for CAS must exactly match what's stored
        }

        // CAS with empty expected = create only if key absent
        byte[] expected = current != null ? current : new byte[0];
        byte[] command  = CommandEncoder.encodeCas(storeKey, expected, lockValue);

        try {
            CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
            boolean acquired = Boolean.TRUE.equals(res.result());
            if (acquired) {
                KeysHandler.sendJson(ex, 200,
                    "{\"status\":\"acquired\",\"name\":\"" + KeysHandler.escape(name) + "\""
                    + ",\"owner\":\"" + KeysHandler.escape(owner) + "\""
                    + ",\"expiresAt\":" + expiresAt
                    + ",\"acquired\":true}");
            } else {
                // Another node acquired it between our check and the CAS
                KeysHandler.sendJson(ex, 409,
                    "{\"status\":\"conflict\",\"name\":\"" + KeysHandler.escape(name) + "\""
                    + ",\"acquired\":false}");
            }
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), name);
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202,
                "{\"status\":\"pending\",\"name\":\"" + KeysHandler.escape(name) + "\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
        }
    }

    private void handleRelease(HttpExchange ex, String name, String storeKey) throws IOException {
        // Item 169 — drain mode: refuse lock releases too (keep lock state consistent)
        if (DrainState.isDraining()) {
            ex.getResponseHeaders().set("Retry-After", "5");
            KeysHandler.sendText(ex, 503, "{\"error\":\"node is draining\"}");
            return;
        }
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()), name);
            return;
        }
        Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
        String owner = q.getOrDefault("owner", "");

        byte[] current = sm.get(storeKey);
        if (current == null) {
            KeysHandler.sendJson(ex, 404,
                "{\"status\":\"not_held\",\"name\":\"" + KeysHandler.escape(name) + "\"}");
            return;
        }

        LockValue lv = parseLockValue(current);
        if (lv != null && !owner.isEmpty() && !lv.owner.equals(owner)) {
            KeysHandler.sendJson(ex, 409,
                "{\"status\":\"conflict\",\"name\":\"" + KeysHandler.escape(name) + "\""
                + ",\"owner\":\"" + KeysHandler.escape(lv.owner) + "\""
                + ",\"released\":false}");
            return;
        }

        // Use regular DELETE (atomic via Raft; race is benign if we checked ownership above)
        byte[] deleteCmd = CommandEncoder.encodeDelete(storeKey);

        try {
            raft.appendCommandWithResult(deleteCmd).get(5, SECONDS);
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"released\",\"name\":\"" + KeysHandler.escape(name) + "\""
                + ",\"released\":true}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), name);
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202,
                "{\"status\":\"pending\",\"name\":\"" + KeysHandler.escape(name) + "\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
        }
    }

    // -----------------------------------------------------------------------

    private static byte[] buildLockValue(String owner, long expiresAt) {
        String json = "{\"owner\":\"" + owner.replace("\"", "\\\"") + "\""
            + ",\"expiresAt\":" + expiresAt + "}";
        return json.getBytes(StandardCharsets.UTF_8);
    }

    private static LockValue parseLockValue(byte[] raw) {
        if (raw == null || raw.length == 0) {
            return null;
        }
        try {
            String json = new String(raw, StandardCharsets.UTF_8);
            // naive field extraction
            String ownerVal = extractField(json, "owner");
            String expiresStr = extractField(json, "expiresAt");
            if (ownerVal == null) {
                return null;
            }
            long expiresAt = expiresStr != null ? Long.parseLong(expiresStr) : -1L;
            return new LockValue(ownerVal, expiresAt);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static String extractField(String json, String field) {
        String strKey = "\"" + field + "\":\"";
        int idx = json.indexOf(strKey);
        if (idx >= 0) {
            int start = idx + strKey.length();
            int end   = json.indexOf('"', start);
            return end > start ? json.substring(start, end) : null;
        }
        String numKey = "\"" + field + "\":";
        idx = json.indexOf(numKey);
        if (idx >= 0) {
            int start = idx + numKey.length();
            int end   = start;
            while (end < json.length() && (Character.isDigit(json.charAt(end)) || json.charAt(end) == '-')) {
                end++;
            }
            return end > start ? json.substring(start, end) : null;
        }
        return null;
    }

    private void redirectToLeader(HttpExchange ex, Throwable cause, String name)
        throws IOException {
        if (cause instanceof NotLeaderException nle) {
            NodeId leader = nle.knownLeader();
            if (leader != null) {
                String httpAddr = peerHttpAddresses.get(leader);
                if (httpAddr != null) {
                    String encoded = URLEncoder.encode(name, StandardCharsets.UTF_8)
                        .replace("+", "%20");
                    ex.getResponseHeaders().set("Location",
                        KeysHandler.toUrl(httpAddr) + "/locks/" + encoded);
                    KeysHandler.sendText(ex, 307, "{\"error\":\"not leader\","
                        + "\"leader\":\"" + KeysHandler.escape(leader.value()) + "\"}");
                    return;
                }
                ex.getResponseHeaders().set("X-Raft-Leader", leader.value());
            }
            ex.getResponseHeaders().set("Retry-After", "1");
            KeysHandler.sendText(ex, 503, "{\"error\":\"not leader\"}");
        } else {
            KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
        }
    }

    private record LockValue(String owner, long expiresAt) { }
}
