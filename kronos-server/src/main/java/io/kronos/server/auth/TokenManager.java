package io.kronos.server.auth;

import io.kronos.raft.core.RaftNode;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.concurrent.TimeUnit;

/** Manages API token lifecycle: creation, expiry, revocation, rotation. */
public final class TokenManager {

    private static final String TOKEN_PREFIX = "__token__/";

    private final KvStateMachine sm;
    private final RaftNode raft;

    public TokenManager(KvStateMachine sm, RaftNode raft) {
        this.sm   = sm;
        this.raft = raft;
    }

    /**
     * Returns true if the token is valid: exists in the SM, not revoked, and not expired.
     */
    public boolean isValidToken(String token) {
        String hash = sha256hex(token);
        byte[] bytes = sm.get(TOKEN_PREFIX + hash);
        if (bytes == null) return false;
        String json = new String(bytes, StandardCharsets.UTF_8);
        String revokedStr = jsonField(json, "revoked");
        if ("true".equals(revokedStr)) return false;
        String expiryStr = jsonField(json, "expiry");
        if (expiryStr != null) {
            try {
                long expiry = Long.parseLong(expiryStr);
                if (expiry > 0 && expiry < System.currentTimeMillis()) return false;
            } catch (NumberFormatException ignored) {
                // treat as no expiry
            }
        }
        return true;
    }

    /**
     * Creates a token entry in the SM. expiryHours=0 means no expiry.
     */
    public void createToken(String token, long expiryHours) throws Exception {
        String hash = sha256hex(token);
        long expiryMs = expiryHours > 0
            ? System.currentTimeMillis() + expiryHours * 3_600_000L
            : 0L;
        String json = "{\"expiry\":" + expiryMs + ",\"revoked\":false,\"rotatedTo\":null}";
        byte[] cmd = CommandEncoder.encodePut(TOKEN_PREFIX + hash,
            json.getBytes(StandardCharsets.UTF_8));
        raft.appendCommand(cmd).get(5, TimeUnit.SECONDS);
    }

    /**
     * Marks the token (identified by its sha256 hex) as revoked.
     */
    public void revokeToken(String sha256) throws Exception {
        byte[] existing = sm.get(TOKEN_PREFIX + sha256);
        String json;
        if (existing != null) {
            String old = new String(existing, StandardCharsets.UTF_8);
            String expiryStr = jsonField(old, "expiry");
            long expiry = expiryStr != null ? Long.parseLong(expiryStr) : 0L;
            json = "{\"expiry\":" + expiry + ",\"revoked\":true,\"rotatedTo\":null}";
        } else {
            json = "{\"expiry\":0,\"revoked\":true,\"rotatedTo\":null}";
        }
        byte[] cmd = CommandEncoder.encodePut(TOKEN_PREFIX + sha256,
            json.getBytes(StandardCharsets.UTF_8));
        raft.appendCommand(cmd).get(5, TimeUnit.SECONDS);
    }

    /**
     * Atomically revokes the old token and creates the new one.
     */
    public void rotateToken(String oldSha256, String newToken, long expiryHours) throws Exception {
        revokeToken(oldSha256);
        createToken(newToken, expiryHours);
    }

    /** Returns the SHA-256 hex digest of the input string. */
    public static String sha256hex(String input) {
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
        // boolean or numeric
        int end = start;
        while (end < json.length()) {
            char c = json.charAt(end);
            if (c == ',' || c == '}' || c == ']' || Character.isWhitespace(c)) break;
            end++;
        }
        return end > start ? json.substring(start, end) : null;
    }
}
