package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.json.Json;
import io.kronos.common.json.JsonException;
import io.kronos.common.json.JsonNode;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.kv.KvStateMachine;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Handles {@code POST /mget} — multi-key batch read.
 *
 * <p>Body: a JSON array of string keys, e.g. {@code ["key1","key2"]}.
 * Max 1000 keys per request. Confirms leadership unless
 * {@code ?consistency=stale} is set.
 *
 * <p>Response: {@code {"results":[{"key":"k1","value":"<b64>|null","exists":bool},...]}}.
 */
final class MGetHandler implements HttpHandler {

    private static final int MAX_KEYS = 1000;

    private final RaftNode       raft;
    private final KvStateMachine sm;

    MGetHandler(RaftNode raft, KvStateMachine sm) {
        this.raft = raft;
        this.sm   = sm;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
                return;
            }

            byte[] rawBody;
            try {
                rawBody = KeysHandler.readBoundedBody(ex);
            } catch (KeysHandler.RequestBodyTooLargeException e) {
                KeysHandler.sendText(ex, 413, "{\"error\":\"request body too large\"}");
                return;
            }

            // Parse JSON array of key strings. asList() returns an empty list for
            // non-array nodes, so invalid body types (objects, strings) are silently
            // treated as zero-key requests — acceptable for a best-effort batch read.
            List<String> keys = new ArrayList<>();
            try {
                JsonNode root = Json.parse(new String(rawBody, StandardCharsets.UTF_8));
                for (JsonNode item : root.asList()) {
                    String k = item.asString(null);
                    if (k == null) {
                        KeysHandler.sendText(ex, 400, "{\"error\":\"array elements must be strings\"}");
                        return;
                    }
                    keys.add(k);
                }
            } catch (JsonException e) {
                KeysHandler.sendText(ex, 400, "{\"error\":\"invalid JSON\"}");
                return;
            }

            if (keys.size() > MAX_KEYS) {
                KeysHandler.sendText(ex, 400,
                    "{\"error\":\"too many keys — max " + MAX_KEYS + "\"}");
                return;
            }

            // Item 145 — read-your-writes: ?min-index=N blocks until lastApplied >= N
            String minIdxStr = QueryParams.parse(ex.getRequestURI().getRawQuery()).get("min-index");
            if (minIdxStr != null) {
                try {
                    long minIndex = Long.parseLong(minIdxStr);
                    int maxIter = 500;
                    boolean reached = false;
                    for (int iter = 0; iter < maxIter; iter++) {
                        if (raft.lastApplied().value() >= minIndex) {
                            reached = true;
                            break;
                        }
                        try { Thread.sleep(10); } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
                            return;
                        }
                    }
                    if (!reached) {
                        long cur = raft.lastApplied().value();
                        KeysHandler.sendJson(ex, 503,
                            "{\"error\":\"index not yet applied\",\"required\":" + minIndex
                            + ",\"current\":" + cur + "}");
                        return;
                    }
                } catch (NumberFormatException e) {
                    KeysHandler.sendText(ex, 400, "{\"error\":\"min-index must be a number\"}");
                    return;
                }
            }

            boolean stale = QueryParams.wantsStale(ex.getRequestURI().getRawQuery());
            if (stale) {
                ex.getResponseHeaders().set("X-Kronos-Consistency", "stale");
            } else {
                try {
                    raft.confirmLeadership().get(2, SECONDS);
                } catch (ExecutionException e) {
                    if (e.getCause() instanceof NotLeaderException) {
                        ex.getResponseHeaders().set("Retry-After", "1");
                        KeysHandler.sendText(ex, 503, "{\"error\":\"not leader\"}");
                    } else {
                        KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
                    }
                    return;
                } catch (TimeoutException e) {
                    KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
                    return;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
                    return;
                }
            }

            StringBuilder sb = new StringBuilder(256);
            sb.append("{\"results\":[");
            for (int i = 0; i < keys.size(); i++) {
                if (i > 0) {
                    sb.append(',');
                }
                String key = keys.get(i);
                byte[] value = sm.get(key);
                sb.append("{\"key\":\"").append(KeysHandler.escape(key)).append('"');
                if (value != null) {
                    sb.append(",\"value\":\"")
                      .append(Base64.getEncoder().encodeToString(value))
                      .append('"');
                    sb.append(",\"exists\":true");
                } else {
                    sb.append(",\"value\":null,\"exists\":false");
                }
                sb.append('}');
            }
            sb.append("]}");
            KeysHandler.sendJson(ex, 200, sb.toString());
        } finally {
            ex.close();
        }
    }
}
