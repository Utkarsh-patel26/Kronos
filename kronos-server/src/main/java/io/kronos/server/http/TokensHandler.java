package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.server.auth.TokenManager;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/** Handles /tokens/* — token creation, revocation, and rotation. */
final class TokensHandler implements HttpHandler {

    private final TokenManager tokenManager;

    TokensHandler(TokenManager tokenManager) {
        this.tokenManager = tokenManager;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            String method = ex.getRequestMethod();
            String path   = ex.getRequestURI().getPath(); // e.g. /tokens, /tokens/<sha256>, /tokens/<sha256>/rotate

            if ("POST".equals(method) && path.equals("/tokens")) {
                handleCreate(ex);
            } else if ("DELETE".equals(method) && path.startsWith("/tokens/")) {
                String sha256 = path.substring("/tokens/".length());
                handleRevoke(ex, sha256);
            } else if ("POST".equals(method) && path.startsWith("/tokens/") && path.endsWith("/rotate")) {
                String rest   = path.substring("/tokens/".length());
                String sha256 = rest.substring(0, rest.length() - "/rotate".length());
                handleRotate(ex, sha256);
            } else {
                sendJson(ex, 405, "{\"error\":\"method not allowed\"}");
            }
        } finally {
            ex.close();
        }
    }

    private void handleCreate(HttpExchange ex) throws IOException {
        byte[] body = ex.getRequestBody().readAllBytes();
        String json = new String(body, StandardCharsets.UTF_8);
        String token = jsonField(json, "token");
        String expiryStr = jsonField(json, "expiryHours");
        if (token == null || token.isEmpty()) {
            sendJson(ex, 400, "{\"error\":\"token field required\"}");
            return;
        }
        long expiryHours = 720L;
        if (expiryStr != null) {
            try {
                expiryHours = Long.parseLong(expiryStr);
            } catch (NumberFormatException ignored) {
                // use default
            }
        }
        try {
            tokenManager.createToken(token, expiryHours);
            sendJson(ex, 201, "{\"status\":\"created\",\"sha256\":\""
                + TokenManager.sha256hex(token) + "\"}");
        } catch (Exception e) {
            sendJson(ex, 503, "{\"error\":\"" + escapeJson(e.getMessage()) + "\"}");
        }
    }

    private void handleRevoke(HttpExchange ex, String sha256) throws IOException {
        if (sha256.isEmpty()) {
            sendJson(ex, 400, "{\"error\":\"sha256 required\"}");
            return;
        }
        try {
            tokenManager.revokeToken(sha256);
            sendJson(ex, 200, "{\"status\":\"revoked\"}");
        } catch (Exception e) {
            sendJson(ex, 503, "{\"error\":\"" + escapeJson(e.getMessage()) + "\"}");
        }
    }

    private void handleRotate(HttpExchange ex, String oldSha256) throws IOException {
        if (oldSha256.isEmpty()) {
            sendJson(ex, 400, "{\"error\":\"sha256 required\"}");
            return;
        }
        byte[] body = ex.getRequestBody().readAllBytes();
        String json = new String(body, StandardCharsets.UTF_8);
        String newToken = jsonField(json, "newToken");
        if (newToken == null || newToken.isEmpty()) {
            sendJson(ex, 400, "{\"error\":\"newToken field required\"}");
            return;
        }
        String expiryStr = jsonField(json, "expiryHours");
        long expiryHours = 720L;
        if (expiryStr != null) {
            try {
                expiryHours = Long.parseLong(expiryStr);
            } catch (NumberFormatException ignored) {
                // use default
            }
        }
        try {
            tokenManager.rotateToken(oldSha256, newToken, expiryHours);
            sendJson(ex, 200, "{\"status\":\"rotated\",\"newSha256\":\""
                + TokenManager.sha256hex(newToken) + "\"}");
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
