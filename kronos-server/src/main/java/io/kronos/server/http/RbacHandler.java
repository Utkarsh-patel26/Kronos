package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.auth.Permission;
import io.kronos.server.auth.PolicyRule;
import io.kronos.server.auth.RbacManager;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/** Handles /rbac/* — role and binding management for prefix-scoped RBAC. */
final class RbacHandler implements HttpHandler {

    private final RaftNode    raft;
    private final RbacManager rbacManager;

    RbacHandler(RaftNode raft, RbacManager rbacManager) {
        this.raft        = raft;
        this.rbacManager = rbacManager;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            String method = ex.getRequestMethod();
            String path   = ex.getRequestURI().getPath(); // e.g. /rbac/roles or /rbac/roles/myrole

            if (path.startsWith("/rbac/roles/") && "PUT".equals(method)) {
                String roleName = path.substring("/rbac/roles/".length());
                handlePutRole(ex, roleName);
            } else if (path.equals("/rbac/roles") && "GET".equals(method)) {
                handleListRoles(ex);
            } else if (path.startsWith("/rbac/roles/") && "GET".equals(method)) {
                String roleName = path.substring("/rbac/roles/".length());
                handleGetRole(ex, roleName);
            } else if (path.startsWith("/rbac/bindings/") && "PUT".equals(method)) {
                String token = path.substring("/rbac/bindings/".length());
                handlePutBinding(ex, token);
            } else {
                sendJson(ex, 405, "{\"error\":\"method not allowed\"}");
            }
        } finally {
            ex.close();
        }
    }

    private void handlePutRole(HttpExchange ex, String roleName) throws IOException {
        if (roleName.isEmpty()) {
            sendJson(ex, 400, "{\"error\":\"role name required\"}");
            return;
        }
        byte[] body = ex.getRequestBody().readAllBytes();
        String json = new String(body, StandardCharsets.UTF_8).trim();
        List<PolicyRule> rules = parseRulesFromJson(json);
        try {
            rbacManager.putRole(raft, roleName, rules);
            sendJson(ex, 200, "{\"status\":\"ok\"}");
        } catch (Exception e) {
            sendJson(ex, 503, "{\"error\":\"" + escapeJson(e.getMessage()) + "\"}");
        }
    }

    private void handleListRoles(HttpExchange ex) throws IOException {
        List<String> roles = rbacManager.listRoles();
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < roles.size(); i++) {
            if (i > 0) sb.append(",");
            sb.append("\"").append(escapeJson(roles.get(i))).append("\"");
        }
        sb.append("]");
        sendJson(ex, 200, sb.toString());
    }

    private void handleGetRole(HttpExchange ex, String roleName) throws IOException {
        String roleJson = rbacManager.getRoleJson(roleName);
        if (roleJson == null) {
            sendJson(ex, 404, "{\"error\":\"role not found\"}");
        } else {
            sendJson(ex, 200, roleJson);
        }
    }

    private void handlePutBinding(HttpExchange ex, String token) throws IOException {
        if (token.isEmpty()) {
            sendJson(ex, 400, "{\"error\":\"token required\"}");
            return;
        }
        byte[] body = ex.getRequestBody().readAllBytes();
        String json = new String(body, StandardCharsets.UTF_8);
        String role = jsonField(json, "role");
        if (role == null) {
            sendJson(ex, 400, "{\"error\":\"role field required\"}");
            return;
        }
        try {
            rbacManager.putBinding(raft, token, role);
            sendJson(ex, 200, "{\"status\":\"ok\"}");
        } catch (Exception e) {
            sendJson(ex, 503, "{\"error\":\"" + escapeJson(e.getMessage()) + "\"}");
        }
    }

    /** Parses a JSON array like [{"prefix":"...","perms":["READ","WRITE"]},...] */
    private static List<PolicyRule> parseRulesFromJson(String json) {
        List<PolicyRule> rules = new ArrayList<>();
        int pos = json.indexOf('[');
        if (pos < 0) return rules;
        while (pos < json.length()) {
            int objStart = json.indexOf('{', pos);
            if (objStart < 0) break;
            int objDepth = 0;
            int objEnd   = objStart;
            for (int i = objStart; i < json.length(); i++) {
                char c = json.charAt(i);
                if (c == '{') objDepth++;
                else if (c == '}') {
                    objDepth--;
                    if (objDepth == 0) { objEnd = i; break; }
                }
            }
            String obj    = json.substring(objStart, objEnd + 1);
            String prefix = jsonField(obj, "prefix");
            if (prefix == null) prefix = "";
            Set<Permission> perms = EnumSet.noneOf(Permission.class);
            int permsIdx = obj.indexOf("\"perms\"");
            if (permsIdx >= 0) {
                int arrStart = obj.indexOf('[', permsIdx);
                int arrEnd   = obj.indexOf(']', arrStart >= 0 ? arrStart : permsIdx);
                if (arrStart >= 0 && arrEnd > arrStart) {
                    String arr = obj.substring(arrStart + 1, arrEnd);
                    for (String part : arr.split(",")) {
                        String p = part.trim().replace("\"", "");
                        try {
                            perms.add(Permission.valueOf(p));
                        } catch (IllegalArgumentException ignored) {
                            // skip unknown
                        }
                    }
                }
            }
            rules.add(new PolicyRule(prefix, Set.copyOf(perms)));
            pos = objEnd + 1;
        }
        return rules;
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
