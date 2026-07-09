package io.kronos.server.auth;

import io.kronos.raft.core.RaftNode;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Manages prefix-scoped RBAC policies stored as replicated KV system keys. */
public final class RbacManager {

    private static final String ROLE_PREFIX    = "__rbac_role__/";
    private static final String BINDING_PREFIX = "__rbac_binding__/";

    private final KvStateMachine sm;

    public RbacManager(KvStateMachine sm) {
        this.sm = sm;
    }

    /**
     * Returns true if the token is authorized for {@code perm} on {@code keyPath}.
     * Loads the token's binding and then the role's rules from the state machine.
     */
    public boolean authorize(String token, Permission perm, String keyPath) {
        String hash = sha256hex(token);
        byte[] bindingBytes = sm.get(BINDING_PREFIX + hash);
        if (bindingBytes == null) {
            return false;
        }
        String bindingJson = new String(bindingBytes, StandardCharsets.UTF_8);
        String roleName = jsonField(bindingJson, "role");
        if (roleName == null) {
            return false;
        }
        String roleJson = getRoleJson(roleName);
        if (roleJson == null) {
            return false;
        }
        List<PolicyRule> rules = parseRules(roleJson);
        for (PolicyRule rule : rules) {
            if (rule.permissions().contains(perm)) {
                String rulePrefix = rule.prefix();
                if (rulePrefix.isEmpty() || keyPath.startsWith(rulePrefix)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** Stores a role's rules as a replicated KV entry. */
    public void putRole(RaftNode raft, String roleName, List<PolicyRule> rules) throws Exception {
        String json = encodeRulesJson(rules);
        byte[] cmd = CommandEncoder.encodePut(ROLE_PREFIX + roleName,
            json.getBytes(StandardCharsets.UTF_8));
        raft.appendCommand(cmd).get(5, TimeUnit.SECONDS);
    }

    /** Stores a token binding (sha256 of token → roleName) as a replicated KV entry. */
    public void putBinding(RaftNode raft, String token, String roleName) throws Exception {
        String hash = sha256hex(token);
        String json = "{\"role\":\"" + escape(roleName) + "\"}";
        byte[] cmd = CommandEncoder.encodePut(BINDING_PREFIX + hash,
            json.getBytes(StandardCharsets.UTF_8));
        raft.appendCommand(cmd).get(5, TimeUnit.SECONDS);
    }

    /** Returns the raw JSON for a role, or null if absent. */
    public String getRoleJson(String roleName) {
        byte[] bytes = sm.get(ROLE_PREFIX + roleName);
        return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    /** Lists all role names. */
    public List<String> listRoles() {
        List<String> keys = sm.keys(ROLE_PREFIX, null, 1000);
        List<String> names = new ArrayList<>(keys.size());
        for (String key : keys) {
            names.add(key.substring(ROLE_PREFIX.length()));
        }
        return names;
    }

    private static String encodeRulesJson(List<PolicyRule> rules) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < rules.size(); i++) {
            if (i > 0) sb.append(",");
            PolicyRule r = rules.get(i);
            sb.append("{\"prefix\":\"").append(escape(r.prefix())).append("\",\"perms\":[");
            boolean first = true;
            for (Permission p : r.permissions()) {
                if (!first) sb.append(",");
                sb.append("\"").append(p.name()).append("\"");
                first = false;
            }
            sb.append("]}");
        }
        sb.append("]");
        return sb.toString();
    }

    /** Parses a JSON array of rule objects into PolicyRule list. */
    private static List<PolicyRule> parseRules(String json) {
        List<PolicyRule> rules = new ArrayList<>();
        int pos = json.indexOf('[');
        if (pos < 0) return rules;
        while (pos < json.length()) {
            int objStart = json.indexOf('{', pos);
            if (objStart < 0) break;
            int objDepth = 0;
            int objEnd = objStart;
            for (int i = objStart; i < json.length(); i++) {
                char c = json.charAt(i);
                if (c == '{') objDepth++;
                else if (c == '}') {
                    objDepth--;
                    if (objDepth == 0) { objEnd = i; break; }
                }
            }
            String obj = json.substring(objStart, objEnd + 1);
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
                            // skip unknown permission names
                        }
                    }
                }
            }
            rules.add(new PolicyRule(prefix, Set.copyOf(perms)));
            pos = objEnd + 1;
        }
        return rules;
    }

    private static String sha256hex(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(input.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(64);
            for (byte b : hash) sb.append(String.format("%02x", b));
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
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

    private static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
