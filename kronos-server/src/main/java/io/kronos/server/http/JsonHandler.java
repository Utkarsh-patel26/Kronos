package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.CommitResult;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.json.JsonPatch;
import io.kronos.server.json.JsonPatchException;
import io.kronos.server.json.JsonParser;
import io.kronos.server.json.JsonValue;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;

import java.io.IOException;
import java.io.OutputStream;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Handles the {@code /json/} family of endpoints (item 139 — JSON document mode).
 *
 * <pre>
 * PUT   /json/{key}          – store a JSON document; validates, then encodes JSON_PUT
 * PATCH /json/{key}          – apply an RFC-6902 patch atomically; encodes JSON_PATCH
 * GET   /json/{key}          – linearizable read; returns application/json
 *                              ?field=/ptr  – extract a JSON Pointer sub-value
 * </pre>
 *
 * Non-leader nodes return 307 with a {@code Location} header pointing to
 * {@code /json/{key}} on the leader's HTTP address when known.
 */
final class JsonHandler implements HttpHandler {

    private static final String PREFIX                    = "/json/";
    private static final String CLUSTER_UNAVAILABLE_JSON = "{\"error\":\"cluster unavailable\"}";

    private final RaftNode            raft;
    private final KvStateMachine      sm;
    private final Map<NodeId, String> peerHttpAddresses;

    JsonHandler(RaftNode raft, KvStateMachine sm, Map<NodeId, String> peerHttpAddresses) {
        this.raft              = raft;
        this.sm                = sm;
        this.peerHttpAddresses = peerHttpAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            String path = ex.getRequestURI().getPath();
            if (!path.startsWith(PREFIX)) {
                KeysHandler.sendText(ex, 400, "{\"error\":\"invalid path\"}");
                return;
            }
            String key = path.substring(PREFIX.length());
            if (key.isEmpty()) {
                KeysHandler.sendText(ex, 400, "{\"error\":\"key must not be empty\"}");
                return;
            }
            if (key.getBytes(StandardCharsets.UTF_8).length > KeysHandler.MAX_KEY_BYTES) {
                KeysHandler.sendText(ex, 400,
                    "{\"error\":\"key exceeds " + KeysHandler.MAX_KEY_BYTES + " bytes\"}");
                return;
            }
            String method = ex.getRequestMethod();
            switch (method) {
                case "GET"   -> handleGet(ex, key);
                case "PUT"   -> handlePut(ex, key);
                case "PATCH" -> handlePatch(ex, key);
                default      -> KeysHandler.sendText(ex, 405, "{\"error\":\"Method Not Allowed\"}");
            }
        } finally {
            ex.close();
        }
    }

    // -----------------------------------------------------------------------

    /** GET /json/{key} — linearizable read; optional ?field= JSON Pointer extraction. */
    private void handleGet(HttpExchange ex, String key) throws IOException {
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

        byte[] value = sm.get(key);
        if (value == null) {
            KeysHandler.sendText(ex, 404, "{\"error\":\"not found\"}");
            return;
        }
        if (!sm.isJsonKey(key)) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"not a json key\"}");
            return;
        }

        // ?field=<JSON Pointer> — extract a sub-value from the document
        String rawQuery = ex.getRequestURI().getRawQuery();
        String field = extractQueryParam(rawQuery, "field");
        if (field != null) {
            String docJson = new String(value, StandardCharsets.UTF_8);
            String sub;
            try {
                sub = JsonPatch.extractField(docJson, field);
            } catch (JsonPatchException e) {
                KeysHandler.sendText(ex, 400,
                    "{\"error\":\"" + KeysHandler.escape(e.getMessage()) + "\"}");
                return;
            }
            byte[] subBytes = sub.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
            ex.sendResponseHeaders(200, subBytes.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(subBytes);
            }
        } else {
            ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
            ex.sendResponseHeaders(200, value.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(value);
            }
        }
    }

    /** PUT /json/{key} — validates JSON, then commits JSON_PUT. */
    private void handlePut(HttpExchange ex, String key) throws IOException {
        byte[] body;
        try {
            body = KeysHandler.readBoundedBody(ex);
        } catch (KeysHandler.RequestBodyTooLargeException e) {
            KeysHandler.sendText(ex, 413, "{\"error\":\"request body too large\"}");
            return;
        }
        if (body.length == 0) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"body must not be empty\"}");
            return;
        }
        // Validate JSON before encoding — reject malformed documents at the API edge
        try {
            JsonParser.parse(new String(body, StandardCharsets.UTF_8));
        } catch (JsonPatchException e) {
            KeysHandler.sendText(ex, 400,
                "{\"error\":\"invalid JSON: " + KeysHandler.escape(e.getMessage()) + "\"}");
            return;
        }
        byte[] command = CommandEncoder.encodeJsonPut(key, body);
        try {
            long idx = raft.appendCommand(command).get(5, SECONDS).value();
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"committed\",\"index\":" + idx + "}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), key);
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        }
    }

    /** PATCH /json/{key} — validates RFC-6902 patch array, then commits JSON_PATCH. */
    private void handlePatch(HttpExchange ex, String key) throws IOException {
        byte[] body;
        try {
            body = KeysHandler.readBoundedBody(ex);
        } catch (KeysHandler.RequestBodyTooLargeException e) {
            KeysHandler.sendText(ex, 413, "{\"error\":\"request body too large\"}");
            return;
        }
        if (body.length == 0) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"patch body must not be empty\"}");
            return;
        }
        // Validate that the patch body is a JSON array before committing
        try {
            JsonValue patchVal = JsonParser.parse(new String(body, StandardCharsets.UTF_8));
            if (!(patchVal instanceof JsonValue.JArray)) {
                KeysHandler.sendText(ex, 400, "{\"error\":\"patch must be a JSON array\"}");
                return;
            }
        } catch (JsonPatchException e) {
            KeysHandler.sendText(ex, 400,
                "{\"error\":\"invalid JSON patch: " + KeysHandler.escape(e.getMessage()) + "\"}");
            return;
        }
        byte[] command = CommandEncoder.encodeJsonPatch(key, body);
        try {
            CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
            boolean patched = Boolean.TRUE.equals(res.result());
            long    idx     = res.index().value();
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"committed\",\"patched\":" + patched + ",\"index\":" + idx + "}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), key);
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        }
    }

    // -----------------------------------------------------------------------
    // Utilities
    // -----------------------------------------------------------------------

    /** Redirects the client to the leader's /json/{key} endpoint. */
    private void redirectToLeader(HttpExchange ex, Throwable cause, String key)
            throws IOException {
        if (cause instanceof NotLeaderException nle) {
            NodeId leader = nle.knownLeader();
            if (leader != null) {
                String httpAddr = peerHttpAddresses.get(leader);
                if (httpAddr != null) {
                    String encodedKey = URLEncoder.encode(key, StandardCharsets.UTF_8)
                        .replace("+", "%20");
                    ex.getResponseHeaders().set("Location",
                        KeysHandler.toUrl(httpAddr) + "/json/" + encodedKey);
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

    /**
     * Extracts the first value of a named query parameter from a raw query string,
     * URL-decoding it. Returns null if the parameter is absent.
     */
    private static String extractQueryParam(String rawQuery, String name) {
        if (rawQuery == null || rawQuery.isEmpty()) {
            return null;
        }
        String prefix = name + "=";
        for (String param : rawQuery.split("&")) {
            if (param.startsWith(prefix)) {
                return URLDecoder.decode(param.substring(prefix.length()), StandardCharsets.UTF_8);
            }
        }
        return null;
    }
}
