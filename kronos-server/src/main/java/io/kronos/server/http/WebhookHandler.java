package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.log.KronosLogger;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Item 71 — Webhook registration endpoints on {@code /hooks/}.
 *
 * <ul>
 *   <li>POST   /hooks  — register a webhook (prefix, url, secret)</li>
 *   <li>DELETE /hooks/{id} — delete a webhook by id</li>
 *   <li>GET    /hooks  — list all registered webhooks</li>
 * </ul>
 *
 * Hooks are stored in the KV store under the {@code sys/hooks/} prefix and delivered
 * by {@link WebhookDelivery}.
 */
final class WebhookHandler implements HttpHandler {

    private static final KronosLogger log = KronosLogger.forClass(WebhookHandler.class);
    private static final String HOOKS_PREFIX    = "sys/hooks/";
    private static final String CLUSTER_UNAVAILABLE = "{\"error\":\"cluster unavailable\"}";

    private final RaftNode       raft;
    private final KvStateMachine sm;

    WebhookHandler(RaftNode raft, KvStateMachine sm) {
        this.raft = raft;
        this.sm   = sm;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            String path   = ex.getRequestURI().getPath();
            String method = ex.getRequestMethod();

            if ("POST".equals(method) && "/hooks".equals(path)) {
                handleRegister(ex);
            } else if ("GET".equals(method) && "/hooks".equals(path)) {
                handleList(ex);
            } else if ("DELETE".equals(method) && path.startsWith("/hooks/")) {
                String id = path.substring("/hooks/".length());
                handleDelete(ex, id);
            } else {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
            }
        } finally {
            ex.close();
        }
    }

    private void handleRegister(HttpExchange ex) throws IOException {
        byte[] body;
        try {
            body = KeysHandler.readBoundedBody(ex);
        } catch (KeysHandler.RequestBodyTooLargeException e) {
            KeysHandler.sendText(ex, 413, "{\"error\":\"request body too large\"}");
            return;
        }
        String json = new String(body, StandardCharsets.UTF_8);
        // Minimal JSON parsing for prefix/url/secret
        String prefix = extractField(json, "prefix");
        String url    = extractField(json, "url");
        String secret = extractField(json, "secret");
        if (url == null || url.isEmpty()) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"url is required\"}");
            return;
        }
        if (prefix == null) {
            prefix = "";
        }
        if (secret == null) {
            secret = "";
        }

        String id   = UUID.randomUUID().toString();
        String key  = HOOKS_PREFIX + id;
        // Encode as a simple CSV-like JSON value (prefix, url, secret delimited)
        String val  = "{\"prefix\":\"" + jsonEsc(prefix)
            + "\",\"url\":\"" + jsonEsc(url)
            + "\",\"secret\":\"" + jsonEsc(secret) + "\"}";
        byte[] command = CommandEncoder.encodePut(key, val.getBytes(StandardCharsets.UTF_8));

        try {
            io.kronos.raft.core.CommitResult res =
                raft.appendCommandWithResult(command).get(5, SECONDS);
            KeysHandler.sendJson(ex, 200,
                "{\"id\":\"" + id + "\",\"status\":\"registered\""
                + ",\"index\":" + res.index().value() + "}");
        } catch (ExecutionException e) {
            redirectOrFail(ex, e.getCause());
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
        }
    }

    private void handleDelete(HttpExchange ex, String id) throws IOException {
        if (id.isEmpty()) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"hook id required\"}");
            return;
        }
        String key    = HOOKS_PREFIX + id;
        byte[] command = CommandEncoder.encodeDelete(key);
        try {
            io.kronos.raft.core.CommitResult res =
                raft.appendCommandWithResult(command).get(5, SECONDS);
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"deleted\",\"index\":" + res.index().value() + "}");
        } catch (ExecutionException e) {
            redirectOrFail(ex, e.getCause());
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
        }
    }

    private void handleList(HttpExchange ex) throws IOException {
        List<String> keys = sm.keys(HOOKS_PREFIX, null, 200);
        StringBuilder sb = new StringBuilder("[");
        boolean first = true;
        for (String k : keys) {
            if (!first) sb.append(',');
            first = false;
            byte[] val = sm.get(k);
            String id  = k.substring(HOOKS_PREFIX.length());
            if (val != null) {
                String body = new String(val, StandardCharsets.UTF_8);
                sb.append("{\"id\":\"").append(jsonEsc(id)).append('"');
                sb.append(",\"key\":\"").append(jsonEsc(k)).append('"');
                sb.append(",\"value\":").append(body).append('}');
            }
        }
        sb.append("]");
        KeysHandler.sendJson(ex, 200, "{\"hooks\":" + sb + "}");
    }

    private void redirectOrFail(HttpExchange ex, Throwable cause) throws IOException {
        if (cause instanceof NotLeaderException) {
            ex.getResponseHeaders().set("Retry-After", "1");
            KeysHandler.sendText(ex, 503, "{\"error\":\"not leader\"}");
        } else {
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
        }
    }

    /** Minimal JSON string field extractor — finds first occurrence of {@code "field":"value"}. */
    static String extractField(String json, String field) {
        String search = "\"" + field + "\"";
        int idx = json.indexOf(search);
        if (idx < 0) return null;
        int colon = json.indexOf(':', idx + search.length());
        if (colon < 0) return null;
        // skip whitespace
        int q = json.indexOf('"', colon + 1);
        if (q < 0) return null;
        int end = q + 1;
        StringBuilder sb = new StringBuilder();
        while (end < json.length()) {
            char c = json.charAt(end);
            if (c == '"') break;
            if (c == '\\' && end + 1 < json.length()) {
                sb.append(json.charAt(end + 1));
                end += 2;
            } else {
                sb.append(c);
                end++;
            }
        }
        return sb.toString();
    }

    private static String jsonEsc(String s) {
        return KeysHandler.escape(s);
    }
}
