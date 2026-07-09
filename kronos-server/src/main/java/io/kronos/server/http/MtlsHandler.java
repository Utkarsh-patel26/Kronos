package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.auth.MtlsIdentityExtractor;
import io.kronos.server.kv.CommandEncoder;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

/** Handles /mtls/bindings — mapping client certificate DNs to roles. */
final class MtlsHandler implements HttpHandler {

    private final RaftNode raft;

    MtlsHandler(RaftNode raft) {
        this.raft = raft;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            if ("PUT".equals(ex.getRequestMethod())) {
                handlePutBinding(ex);
            } else {
                sendJson(ex, 405, "{\"error\":\"method not allowed\"}");
            }
        } finally {
            ex.close();
        }
    }

    private void handlePutBinding(HttpExchange ex) throws IOException {
        byte[] body = ex.getRequestBody().readAllBytes();
        String json = new String(body, StandardCharsets.UTF_8);
        String dn   = jsonField(json, "dn");
        String role = jsonField(json, "role");
        if (dn == null || dn.isEmpty() || role == null || role.isEmpty()) {
            sendJson(ex, 400, "{\"error\":\"dn and role fields required\"}");
            return;
        }
        String key = "__mtls__/" + MtlsIdentityExtractor.sha256hex(dn);
        try {
            raft.appendCommand(
                CommandEncoder.encodePut(key, role.getBytes(StandardCharsets.UTF_8))
            ).get(5, TimeUnit.SECONDS);
            sendJson(ex, 200, "{\"status\":\"ok\"}");
        } catch (Exception e) {
            sendJson(ex, 503, "{\"error\":\"" + escapeJson(e.getMessage()) + "\"}");
        }
    }

    private static void sendJson(HttpExchange ex, int code, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(code, bytes.length);
        try (var os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static String jsonField(String json, String field) {
        String search = "\"" + field + "\"";
        int idx = json.indexOf(search);
        if (idx < 0) return null;
        int colon = json.indexOf(':', idx + search.length());
        if (colon < 0) return null;
        int start = colon + 1;
        while (start < json.length() && Character.isWhitespace(json.charAt(start))) start++;
        if (start >= json.length()) return null;
        if (json.charAt(start) == '"') {
            int end = json.indexOf('"', start + 1);
            return end < 0 ? null : json.substring(start + 1, end);
        }
        int end = start;
        while (end < json.length() && (Character.isDigit(json.charAt(end)) || json.charAt(end) == '-')) end++;
        return end > start ? json.substring(start, end) : null;
    }

    private static String escapeJson(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
