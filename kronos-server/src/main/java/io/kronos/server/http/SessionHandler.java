package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * HTTP handler for first-class replicated client sessions (item 144).
 *
 * <pre>
 * POST   /sessions          – create a new session
 * PUT    /sessions/{id}/heartbeat – renew session TTL
 * DELETE /sessions/{id}     – expire session immediately
 * GET    /sessions/{id}     – query session liveness (stale read)
 * </pre>
 *
 * All mutating endpoints flow through the Raft log so every replica agrees on
 * session state. The GET endpoint reads from local state and may return stale
 * data — it is intended for cheap liveness checks only.
 */
final class SessionHandler implements HttpHandler {

    private static final String PREFIX_SESSIONS     = "/sessions";
    private static final String SUFFIX_HEARTBEAT    = "/heartbeat";

    /** Default TTL when the client does not supply one (30 seconds). */
    private static final long DEFAULT_TTL_MS = 30_000L;
    /** Maximum allowed TTL (5 minutes). */
    private static final long MAX_TTL_MS     = 300_000L;

    private static final String CLUSTER_UNAVAILABLE_JSON = "{\"error\":\"cluster unavailable\"}";

    private final RaftNode        raft;
    private final KvStateMachine  sm;
    private final Map<NodeId, String> peerHttpAddresses;

    SessionHandler(RaftNode raft, KvStateMachine sm,
                   Map<NodeId, String> peerHttpAddresses) {
        this.raft              = raft;
        this.sm                = sm;
        this.peerHttpAddresses = peerHttpAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            String path   = ex.getRequestURI().getPath();
            String method = ex.getRequestMethod();

            // POST /sessions  — create
            if ("POST".equals(method) && path.equals(PREFIX_SESSIONS)) {
                handleCreate(ex);
                return;
            }

            // Strip /sessions/ prefix
            if (!path.startsWith(PREFIX_SESSIONS + "/")) {
                KeysHandler.sendText(ex, 404, "{\"error\":\"not found\"}");
                return;
            }
            String rest = path.substring(PREFIX_SESSIONS.length() + 1); // after "/sessions/"

            // PUT /sessions/{id}/heartbeat
            if ("PUT".equals(method) && rest.endsWith(SUFFIX_HEARTBEAT)) {
                String sessionId = rest.substring(0, rest.length() - SUFFIX_HEARTBEAT.length());
                handleHeartbeat(ex, sessionId);
                return;
            }

            // Extract bare session ID for GET / DELETE
            String sessionId = rest;

            switch (method) {
                case "GET"    -> handleGet(ex, sessionId);
                case "DELETE" -> handleDelete(ex, sessionId);
                default       -> KeysHandler.sendText(ex, 405,
                                     "{\"error\":\"Method Not Allowed\"}");
            }
        } finally {
            ex.close();
        }
    }

    // -----------------------------------------------------------------------

    /**
     * POST /sessions — create a new session.
     * Optional body JSON: {@code {"ttlMs":30000}}. Returns the new sessionId and TTL.
     */
    private void handleCreate(HttpExchange ex) throws IOException {
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()));
            return;
        }

        long ttlMs = DEFAULT_TTL_MS;
        try {
            byte[] body = ex.getRequestBody().readNBytes(1024);
            if (body.length > 0) {
                String json = new String(body, StandardCharsets.UTF_8).trim();
                // Parse {"ttlMs":N} — minimal extraction, no external dependency
                int idx = json.indexOf("\"ttlMs\"");
                if (idx >= 0) {
                    int colon = json.indexOf(':', idx);
                    if (colon >= 0) {
                        int start = colon + 1;
                        while (start < json.length() && Character.isWhitespace(json.charAt(start))) {
                            start++;
                        }
                        int end = start;
                        while (end < json.length()
                               && (Character.isDigit(json.charAt(end)) || json.charAt(end) == '-')) {
                            end++;
                        }
                        if (end > start) {
                            ttlMs = Long.parseLong(json.substring(start, end));
                        }
                    }
                }
            }
        } catch (Exception ignored) {
            // Malformed body — use default TTL
        }

        if (ttlMs <= 0) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"ttlMs must be positive\"}");
            return;
        }
        if (ttlMs > MAX_TTL_MS) {
            KeysHandler.sendText(ex, 400,
                "{\"error\":\"ttlMs exceeds maximum " + MAX_TTL_MS + " ms\"}");
            return;
        }

        String sessionId = UUID.randomUUID().toString();
        byte[] command   = CommandEncoder.encodeSessionCreate(sessionId, ttlMs);

        try {
            raft.appendCommandWithResult(command).get(5, SECONDS);
            KeysHandler.sendJson(ex, 200,
                "{\"sessionId\":\"" + sessionId + "\",\"ttlMs\":" + ttlMs + "}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause());
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        }
    }

    /**
     * PUT /sessions/{id}/heartbeat — renew the session's TTL.
     */
    private void handleHeartbeat(HttpExchange ex, String sessionId) throws IOException {
        if (sessionId.isEmpty()) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"sessionId required\"}");
            return;
        }
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()));
            return;
        }

        byte[] command = CommandEncoder.encodeSessionHeartbeat(sessionId);
        try {
            raft.appendCommandWithResult(command).get(5, SECONDS);
            KeysHandler.sendJson(ex, 200,
                "{\"sessionId\":\"" + KeysHandler.escape(sessionId) + "\",\"ok\":true}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause());
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        }
    }

    /**
     * DELETE /sessions/{id} — expire the session immediately.
     */
    private void handleDelete(HttpExchange ex, String sessionId) throws IOException {
        if (sessionId.isEmpty()) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"sessionId required\"}");
            return;
        }
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()));
            return;
        }

        byte[] command = CommandEncoder.encodeSessionExpire(sessionId);
        try {
            raft.appendCommandWithResult(command).get(5, SECONDS);
            KeysHandler.sendJson(ex, 200,
                "{\"sessionId\":\"" + KeysHandler.escape(sessionId) + "\",\"deleted\":true}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause());
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        }
    }

    /**
     * GET /sessions/{id} — query session liveness from local state machine (stale read).
     */
    private void handleGet(HttpExchange ex, String sessionId) throws IOException {
        if (sessionId.isEmpty()) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"sessionId required\"}");
            return;
        }

        KvStateMachine.ClientSession session = sm.getSession(sessionId);
        if (session == null) {
            KeysHandler.sendText(ex, 404, "{\"error\":\"session not found\"}");
            return;
        }

        boolean alive = sm.isSessionAlive(sessionId);
        KeysHandler.sendJson(ex, 200,
            "{\"sessionId\":\"" + KeysHandler.escape(sessionId)
            + "\",\"ttlMs\":" + session.ttlMs()
            + ",\"alive\":" + alive
            + ",\"lastHeartbeatMs\":" + session.lastHeartbeatMs()
            + "}");
    }

    // -----------------------------------------------------------------------

    private void redirectToLeader(HttpExchange ex, Throwable cause) throws IOException {
        if (cause instanceof NotLeaderException nle) {
            NodeId leader = nle.knownLeader();
            if (leader != null) {
                String httpAddr = peerHttpAddresses.get(leader);
                if (httpAddr != null) {
                    // Redirect to leader's /sessions (without a specific session path,
                    // callers need to re-post to the same relative path on the leader)
                    String encodedPath = URLEncoder.encode(
                        ex.getRequestURI().getPath(), StandardCharsets.UTF_8)
                        .replace("+", "%20");
                    ex.getResponseHeaders().set("Location",
                        KeysHandler.toUrl(httpAddr) + encodedPath);
                    KeysHandler.sendText(ex, 307,
                        "{\"error\":\"not leader\",\"leader\":\""
                        + KeysHandler.escape(leader.value()) + "\"}");
                    return;
                }
                ex.getResponseHeaders().set("X-Raft-Leader", leader.value());
            }
            ex.getResponseHeaders().set("Retry-After", "1");
            KeysHandler.sendText(ex, 503,
                "{\"error\":\"not leader\",\"leader\":\""
                + (leader != null ? KeysHandler.escape(leader.value()) : "") + "\"}");
        } else {
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        }
    }
}
