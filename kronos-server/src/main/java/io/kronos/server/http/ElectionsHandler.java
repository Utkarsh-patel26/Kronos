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
 * Item 59 — Leader-election primitive built on top of the distributed-lock
 * semantics already provided by {@link LocksHandler}.
 *
 * <ul>
 *   <li>{@code POST /elections/{name}/campaign?owner=clientId&ttl=30000}
 *       — compete for leadership of the named election</li>
 *   <li>{@code DELETE /elections/{name}?owner=clientId} — resign</li>
 *   <li>{@code GET /elections/{name}} — inspect who currently holds the seat</li>
 * </ul>
 *
 * <p>Backed by KV keys under {@code __elections/} using TTL-aware CAS exactly
 * like {@link LocksHandler}, so the implementation is concise.
 */
final class ElectionsHandler implements HttpHandler {

    private static final String PREFIX       = "/elections/";
    private static final String ELECTION_NS  = "__elections/";
    private static final String CAMPAIGN_SFX = "/campaign";
    private static final long   DEFAULT_TTL  = 30_000L;

    private final RaftNode            raft;
    private final KvStateMachine      sm;
    private final Map<NodeId, String> peerHttpAddresses;

    ElectionsHandler(RaftNode raft, KvStateMachine sm,
                     Map<NodeId, String> peerHttpAddresses) {
        this.raft              = raft;
        this.sm                = sm;
        this.peerHttpAddresses = peerHttpAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            String path = ex.getRequestURI().getPath();
            if (!path.startsWith(PREFIX) || path.length() <= PREFIX.length()) {
                KeysHandler.sendText(ex, 400, "{\"error\":\"election name required\"}");
                return;
            }
            String rest = path.substring(PREFIX.length()); // "name" or "name/campaign"

            boolean campaign = rest.endsWith(CAMPAIGN_SFX);
            String name = campaign ? rest.substring(0, rest.length() - CAMPAIGN_SFX.length()) : rest;
            if (name.isEmpty()) {
                KeysHandler.sendText(ex, 400, "{\"error\":\"election name required\"}");
                return;
            }

            String storeKey = ELECTION_NS + name;
            String method = ex.getRequestMethod();

            if (campaign) {
                if ("POST".equals(method)) {
                    handleCampaign(ex, name, storeKey);
                } else {
                    KeysHandler.sendText(ex, 405, "Method Not Allowed");
                }
            } else {
                switch (method) {
                    case "GET"    -> handleGet(ex, name, storeKey);
                    case "DELETE" -> handleResign(ex, name, storeKey);
                    default       -> KeysHandler.sendText(ex, 405, "Method Not Allowed");
                }
            }
        } finally {
            ex.close();
        }
    }

    private void handleGet(HttpExchange ex, String name, String storeKey) throws IOException {
        byte[] raw = sm.get(storeKey);
        if (raw == null) {
            KeysHandler.sendText(ex, 404,
                "{\"error\":\"no leader elected\",\"name\":\"" + KeysHandler.escape(name) + "\"}");
            return;
        }
        ElectionValue ev = parseValue(raw);
        if (ev != null && ev.expiresAt > 0 && System.currentTimeMillis() > ev.expiresAt) {
            KeysHandler.sendText(ex, 404,
                "{\"error\":\"election expired\",\"name\":\"" + KeysHandler.escape(name) + "\"}");
            return;
        }
        String leader     = ev != null ? ev.owner : "unknown";
        long   expiresAt  = ev != null ? ev.expiresAt : -1L;
        KeysHandler.sendJson(ex, 200,
            "{\"name\":\"" + KeysHandler.escape(name) + "\""
            + ",\"leader\":\"" + KeysHandler.escape(leader) + "\""
            + ",\"expiresAt\":" + expiresAt + "}");
    }

    private void handleCampaign(HttpExchange ex, String name, String storeKey) throws IOException {
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()));
            return;
        }
        Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
        String owner = q.getOrDefault("owner", "anonymous");
        long ttlMs;
        try {
            ttlMs = Long.parseLong(q.getOrDefault("ttl", String.valueOf(DEFAULT_TTL)));
        } catch (NumberFormatException e) {
            ttlMs = DEFAULT_TTL;
        }
        if (ttlMs < 100) {
            ttlMs = DEFAULT_TTL;
        }

        long expiresAt = System.currentTimeMillis() + ttlMs;

        // Check existing holder
        byte[] current = sm.get(storeKey);
        if (current != null) {
            ElectionValue ev = parseValue(current);
            if (ev != null && ev.expiresAt > System.currentTimeMillis()) {
                // Currently held by someone else
                KeysHandler.sendJson(ex, 200,
                    "{\"elected\":false"
                    + ",\"name\":\"" + KeysHandler.escape(name) + "\""
                    + ",\"owner\":\"" + KeysHandler.escape(ev.owner) + "\""
                    + ",\"expiresAt\":" + ev.expiresAt + "}");
                return;
            }
        }

        byte[] newValue = buildValue(owner, expiresAt);
        byte[] expected = current != null ? current : new byte[0];
        byte[] command  = CommandEncoder.encodeCas(storeKey, expected, newValue);

        try {
            CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
            boolean elected = Boolean.TRUE.equals(res.result());
            if (elected) {
                KeysHandler.sendJson(ex, 200,
                    "{\"elected\":true"
                    + ",\"name\":\"" + KeysHandler.escape(name) + "\""
                    + ",\"owner\":\"" + KeysHandler.escape(owner) + "\""
                    + ",\"expiresAt\":" + expiresAt
                    + ",\"index\":" + res.index().value() + "}");
            } else {
                KeysHandler.sendJson(ex, 200,
                    "{\"elected\":false"
                    + ",\"name\":\"" + KeysHandler.escape(name) + "\""
                    + ",\"owner\":null"
                    + ",\"expiresAt\":-1}");
            }
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause());
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202,
                "{\"status\":\"pending\",\"name\":\"" + KeysHandler.escape(name) + "\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
        }
    }

    private void handleResign(HttpExchange ex, String name, String storeKey) throws IOException {
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()));
            return;
        }
        Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
        String owner = q.getOrDefault("owner", "");

        byte[] current = sm.get(storeKey);
        if (current == null) {
            KeysHandler.sendJson(ex, 404,
                "{\"status\":\"not_held\",\"name\":\"" + KeysHandler.escape(name) + "\"}");
            return;
        }

        ElectionValue ev = parseValue(current);
        if (ev != null && !owner.isEmpty() && !ev.owner.equals(owner)) {
            KeysHandler.sendJson(ex, 409,
                "{\"status\":\"conflict\",\"name\":\"" + KeysHandler.escape(name) + "\""
                + ",\"owner\":\"" + KeysHandler.escape(ev.owner) + "\""
                + ",\"resigned\":false}");
            return;
        }

        byte[] command = CommandEncoder.encodeDelete(storeKey);
        try {
            raft.appendCommandWithResult(command).get(5, SECONDS);
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"resigned\",\"name\":\"" + KeysHandler.escape(name) + "\""
                + ",\"resigned\":true}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause());
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202,
                "{\"status\":\"pending\",\"name\":\"" + KeysHandler.escape(name) + "\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
        }
    }

    // -----------------------------------------------------------------------

    private static byte[] buildValue(String owner, long expiresAt) {
        String json = "{\"owner\":\"" + owner.replace("\"", "\\\"") + "\""
            + ",\"expiresAt\":" + expiresAt + "}";
        return json.getBytes(StandardCharsets.UTF_8);
    }

    private static ElectionValue parseValue(byte[] raw) {
        if (raw == null || raw.length == 0) {
            return null;
        }
        String json = new String(raw, StandardCharsets.UTF_8);
        String owner     = extractField(json, "owner");
        String expiresStr = extractField(json, "expiresAt");
        if (owner == null) {
            return null;
        }
        long expiresAt = -1L;
        try {
            if (expiresStr != null) {
                expiresAt = Long.parseLong(expiresStr);
            }
        } catch (NumberFormatException ignored) { /* treat as no expiry */ }
        return new ElectionValue(owner, expiresAt);
    }

    private static String extractField(String json, String field) {
        String strKey = "\"" + field + "\":\"";
        int idx = json.indexOf(strKey);
        if (idx >= 0) {
            int start = idx + strKey.length();
            int end   = json.indexOf('"', start);
            return end > start ? json.substring(start, end) : null;
        }
        String numKey = "\"" + field + "\":";
        idx = json.indexOf(numKey);
        if (idx >= 0) {
            int start = idx + numKey.length();
            int end   = start;
            while (end < json.length()
                    && (Character.isDigit(json.charAt(end)) || json.charAt(end) == '-')) {
                end++;
            }
            return end > start ? json.substring(start, end) : null;
        }
        return null;
    }

    private void redirectToLeader(HttpExchange ex, Throwable cause) throws IOException {
        if (cause instanceof NotLeaderException nle) {
            NodeId leader = nle.knownLeader();
            if (leader != null) {
                String httpAddr = peerHttpAddresses.get(leader);
                if (httpAddr != null) {
                    ex.getResponseHeaders().set("Location",
                        KeysHandler.toUrl(httpAddr) + ex.getRequestURI().getPath());
                    KeysHandler.sendText(ex, 307, "{\"error\":\"not leader\","
                        + "\"leader\":\"" + KeysHandler.escape(leader.value()) + "\"}");
                    return;
                }
                ex.getResponseHeaders().set("X-Raft-Leader", leader.value());
            }
            ex.getResponseHeaders().set("Retry-After", "1");
            KeysHandler.sendText(ex, 503, "{\"error\":\"not leader\"}");
        } else {
            KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
        }
    }

    private record ElectionValue(String owner, long expiresAt) { }
}
