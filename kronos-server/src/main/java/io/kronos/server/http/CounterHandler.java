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
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Handles atomic counters (improvement.md item 60):
 *
 * <ul>
 *   <li>{@code POST /counters/{key}/incr?by=N} — atomically add the signed integer
 *       {@code N} (default 1) to the counter and return its new value. Because the
 *       increment is one serial state-machine op, concurrent clients never race the
 *       read-modify-write that a CAS loop would otherwise need.</li>
 *   <li>{@code GET /counters/{key}} — linearizable read of the current value (0 when the
 *       key is absent); {@code ?consistency=stale} serves the local replica's view.</li>
 * </ul>
 *
 * Non-leader nodes answer 307 with a {@code Location} pointing at the leader when known.
 */
final class CounterHandler implements HttpHandler {

    private static final String PREFIX = "/counters/";
    private static final String INCR_SUFFIX = "/incr";
    private static final String CLUSTER_UNAVAILABLE_JSON = "{\"error\":\"cluster unavailable\"}";

    private final RaftNode             raft;
    private final KvStateMachine       sm;
    private final Map<NodeId, String>  peerHttpAddresses;
    private final WriteThrottle        throttle;

    CounterHandler(RaftNode raft, KvStateMachine sm, Map<NodeId, String> peerHttpAddresses,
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
            if (!path.startsWith(PREFIX) || path.length() <= PREFIX.length()) {
                KeysHandler.sendText(ex, 400, "{\"error\":\"key must not be empty\"}");
                return;
            }
            String rest = path.substring(PREFIX.length());
            String method = ex.getRequestMethod();

            if (rest.endsWith(INCR_SUFFIX)) {
                String key = rest.substring(0, rest.length() - INCR_SUFFIX.length());
                if (!"POST".equals(method)) {
                    KeysHandler.sendText(ex, 405, "Method Not Allowed");
                    return;
                }
                handleIncr(ex, decodeKey(key));
            } else {
                if (!"GET".equals(method)) {
                    KeysHandler.sendText(ex, 405, "Method Not Allowed");
                    return;
                }
                handleGet(ex, decodeKey(rest));
            }
        } finally {
            ex.close();
        }
    }

    private void handleIncr(HttpExchange ex, String key) throws IOException {
        // Item 169 — drain mode: refuse new increments while draining
        if (DrainState.isDraining()) {
            ex.getResponseHeaders().set("Retry-After", "5");
            KeysHandler.sendText(ex, 503, "{\"error\":\"node is draining\"}");
            return;
        }
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()), key);
            return;
        }
        long by;
        try {
            String raw = QueryParams.parse(ex.getRequestURI().getRawQuery()).get("by");
            by = raw == null ? 1L : Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"by must be an integer\"}");
            return;
        }

        byte[] command = KeysHandler.applyIdempotency(ex, CommandEncoder.encodeIncr(key, by));
        if (command == null) {
            return; // malformed Idempotency-Key — 400 already sent
        }
        if (!throttle.tryAcquire()) {
            ex.getResponseHeaders().set("Retry-After", "1");
            KeysHandler.sendText(ex, 429, "{\"error\":\"too many in-flight writes\"}");
            return;
        }
        try {
            CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
            Object result = res.result();
            String valueField = result instanceof Long
                ? ",\"value\":" + result
                : ""; // dedup retry can't replay the numeric result; the increment still applied once
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"committed\",\"index\":" + res.index().value() + valueField + "}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), key);
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202,
                "{\"status\":\"pending\",\"message\":\"commit in progress — retry\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        } finally {
            throttle.release();
        }
    }

    private void handleGet(HttpExchange ex, String key) throws IOException {
        boolean stale = "stale".equals(
            QueryParams.parse(ex.getRequestURI().getRawQuery()).get("consistency"));
        if (!stale) {
            try {
                raft.confirmLeadership().get(2, SECONDS);
            } catch (ExecutionException e) {
                redirectToLeader(ex, e.getCause(), key);
                return;
            } catch (TimeoutException e) {
                KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
                return;
            }
        } else {
            ex.getResponseHeaders().set("X-Kronos-Consistency", "stale");
        }
        byte[] cur = sm.get(key);
        long value = 0L;
        if (cur != null) {
            try {
                value = Long.parseLong(new String(cur, StandardCharsets.UTF_8));
            } catch (NumberFormatException e) {
                KeysHandler.sendText(ex, 409, "{\"error\":\"key is not a counter\"}");
                return;
            }
        }
        KeysHandler.sendJson(ex, 200, "{\"value\":" + value + "}");
    }

    private static String decodeKey(String encoded) {
        return java.net.URLDecoder.decode(encoded, StandardCharsets.UTF_8);
    }

    private void redirectToLeader(HttpExchange ex, Throwable cause, String key) throws IOException {
        if (cause instanceof NotLeaderException nle) {
            NodeId leader = nle.knownLeader();
            if (leader != null) {
                String httpAddr = peerHttpAddresses.get(leader);
                if (httpAddr != null) {
                    String encKey = java.net.URLEncoder.encode(key, StandardCharsets.UTF_8)
                        .replace("+", "%20");
                    ex.getResponseHeaders().set("Location",
                        KeysHandler.toUrl(httpAddr) + PREFIX + encKey
                            + (ex.getRequestURI().getPath().endsWith(INCR_SUFFIX) ? INCR_SUFFIX : ""));
                    KeysHandler.sendText(ex, 307, "{\"error\":\"not leader\","
                        + "\"leader\":\"" + KeysHandler.escape(leader.value()) + "\"}");
                    return;
                }
                ex.getResponseHeaders().set("X-Raft-Leader", leader.value());
            }
            ex.getResponseHeaders().set("Retry-After", "1");
            KeysHandler.sendText(ex, 503, "{\"error\":\"not leader\","
                + "\"leader\":\"" + (leader != null ? KeysHandler.escape(leader.value()) : "")
                + "\"}");
        } else {
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        }
    }
}
