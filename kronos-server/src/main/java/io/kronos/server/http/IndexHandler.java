package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;
import io.kronos.server.kv.KvStateMachine.IndexDefinition;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Handles secondary index endpoints (item 138):
 *
 * <pre>
 * POST   /indexes              — create an index definition (leader only)
 * DELETE /indexes/{name}       — drop an index (leader only)
 * GET    /indexes              — list all index definitions (stale read)
 * GET    /indexes/{name}?eq=v  — query: primary keys where field == v (stale read)
 * </pre>
 *
 * Index values are extracted from key values interpreted as {@code key=value\n}
 * Java-properties format. The index is maintained synchronously at apply time on
 * every replica, so it is always consistent with the committed KV state.
 */
final class IndexHandler implements HttpHandler {

    private static final String PREFIX = "/indexes";
    private static final String CLUSTER_UNAVAILABLE_JSON = "{\"error\":\"cluster unavailable\"}";

    private final RaftNode raft;
    private final KvStateMachine sm;
    private final Map<NodeId, String> peerHttpAddresses;

    IndexHandler(RaftNode raft, KvStateMachine sm, Map<NodeId, String> peerHttpAddresses) {
        this.raft              = raft;
        this.sm                = sm;
        this.peerHttpAddresses = peerHttpAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            String path   = ex.getRequestURI().getPath();
            String method = ex.getRequestMethod();

            // /indexes  → list or create
            if (path.equals(PREFIX) || path.equals(PREFIX + "/")) {
                if ("GET".equals(method)) {
                    handleList(ex);
                } else if ("POST".equals(method)) {
                    handleCreate(ex);
                } else {
                    KeysHandler.sendText(ex, 405, "{\"error\":\"Method Not Allowed\"}");
                }
                return;
            }

            // /indexes/{name}  → query or drop
            if (path.startsWith(PREFIX + "/")) {
                String rest = path.substring(PREFIX.length() + 1);
                if (rest.isEmpty()) {
                    KeysHandler.sendText(ex, 400, "{\"error\":\"index name required\"}");
                    return;
                }
                if ("GET".equals(method)) {
                    handleQuery(ex, rest);
                } else if ("DELETE".equals(method)) {
                    handleDrop(ex, rest);
                } else {
                    KeysHandler.sendText(ex, 405, "{\"error\":\"Method Not Allowed\"}");
                }
                return;
            }

            KeysHandler.sendText(ex, 404, "{\"error\":\"not found\"}");
        } finally {
            ex.close();
        }
    }

    // -----------------------------------------------------------------------

    /** GET /indexes — list all index definitions. Stale read from local SM. */
    private void handleList(HttpExchange ex) throws IOException {
        List<IndexDefinition> defs = sm.listIndexes();
        StringBuilder sb = new StringBuilder();
        sb.append("{\"indexes\":[");
        boolean first = true;
        for (IndexDefinition def : defs) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            appendDefJson(sb, def);
        }
        sb.append("],\"count\":").append(defs.size()).append('}');
        KeysHandler.sendJson(ex, 200, sb.toString());
    }

    /** POST /indexes — create an index. Body: {"name":"n","keyPrefix":"p","fieldName":"f"}. */
    private void handleCreate(HttpExchange ex) throws IOException {
        if (!isLeader(ex)) {
            return;
        }
        byte[] body;
        try {
            body = KeysHandler.readBoundedBody(ex);
        } catch (KeysHandler.RequestBodyTooLargeException e) {
            KeysHandler.sendText(ex, 413, "{\"error\":\"request body too large\"}");
            return;
        }
        String json = new String(body, StandardCharsets.UTF_8).trim();

        String name      = extractStringField(json, "name");
        String keyPrefix = extractStringField(json, "keyPrefix");
        String fieldName = extractStringField(json, "fieldName");

        if (name == null || name.isEmpty()) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"name is required\"}");
            return;
        }
        if (keyPrefix == null) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"keyPrefix is required\"}");
            return;
        }
        if (fieldName == null || fieldName.isEmpty()) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"fieldName is required\"}");
            return;
        }

        byte[] command = CommandEncoder.encodeIndexCreate(name, keyPrefix, fieldName);
        try {
            raft.appendCommandWithResult(command).get(5, SECONDS);
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause());
            return;
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
            return;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
            return;
        }

        StringBuilder resp = new StringBuilder();
        resp.append("{\"name\":\"").append(KeysHandler.escape(name)).append('"')
            .append(",\"keyPrefix\":\"").append(KeysHandler.escape(keyPrefix)).append('"')
            .append(",\"fieldName\":\"").append(KeysHandler.escape(fieldName)).append('"')
            .append(",\"status\":\"created\"}");
        KeysHandler.sendJson(ex, 200, resp.toString());
    }

    /** DELETE /indexes/{name} — drop an index. Leader only. */
    private void handleDrop(HttpExchange ex, String name) throws IOException {
        if (!isLeader(ex)) {
            return;
        }
        byte[] command = CommandEncoder.encodeIndexDrop(name);
        try {
            raft.appendCommandWithResult(command).get(5, SECONDS);
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause());
            return;
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
            return;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
            return;
        }
        KeysHandler.sendJson(ex, 200,
            "{\"name\":\"" + KeysHandler.escape(name) + "\",\"status\":\"dropped\"}");
    }

    /** GET /indexes/{name}?eq=<fieldValue> — query primary keys. Stale read. */
    private void handleQuery(HttpExchange ex, String name) throws IOException {
        Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
        String eq = q.get("eq");
        if (eq == null) {
            // No query param: return the index definition
            IndexDefinition def = sm.listIndexes().stream()
                .filter(d -> d.name().equals(name))
                .findFirst()
                .orElse(null);
            if (def == null) {
                KeysHandler.sendText(ex, 404, "{\"error\":\"index not found\"}");
                return;
            }
            StringBuilder sb = new StringBuilder();
            appendDefJson(sb, def);
            KeysHandler.sendJson(ex, 200, sb.toString());
            return;
        }

        List<String> keys = sm.queryIndex(name, eq);
        StringBuilder sb = new StringBuilder();
        sb.append("{\"keys\":[");
        boolean first = true;
        for (String k : keys) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            sb.append('"').append(KeysHandler.escape(k)).append('"');
        }
        sb.append("],\"count\":").append(keys.size()).append('}');
        KeysHandler.sendJson(ex, 200, sb.toString());
    }

    // -----------------------------------------------------------------------

    /** Returns false and sends a 307/503 if this node is not the leader. */
    private boolean isLeader(HttpExchange ex) throws IOException {
        io.kronos.raft.core.RaftRole role = raft.role();
        if (role != io.kronos.raft.core.RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()));
            return false;
        }
        return true;
    }

    private void redirectToLeader(HttpExchange ex, Throwable cause) throws IOException {
        if (cause instanceof NotLeaderException nle) {
            NodeId leader = nle.knownLeader();
            if (leader != null) {
                String httpAddr = peerHttpAddresses.get(leader);
                if (httpAddr != null) {
                    String path = ex.getRequestURI().getPath();
                    String encodedPath = URLEncoder.encode(path, StandardCharsets.UTF_8)
                        .replace("%2F", "/");
                    ex.getResponseHeaders().set("Location",
                        KeysHandler.toUrl(httpAddr) + encodedPath);
                    KeysHandler.sendText(ex, 307,
                        "{\"error\":\"not leader\",\"leader\":\""
                        + KeysHandler.escape(leader.value()) + "\"}");
                    return;
                }
                ex.getResponseHeaders().set("X-Raft-Leader", leader.value());
            }
            ex.getResponseHeaders().set("Retry-After", "1");
            KeysHandler.sendText(ex, 503, "{\"error\":\"not leader\"}");
        } else {
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        }
    }

    private static void appendDefJson(StringBuilder sb, IndexDefinition def) {
        sb.append("{\"name\":\"").append(KeysHandler.escape(def.name())).append('"')
          .append(",\"keyPrefix\":\"").append(KeysHandler.escape(def.keyPrefix())).append('"')
          .append(",\"fieldName\":\"").append(KeysHandler.escape(def.fieldName())).append('"')
          .append('}');
    }

    /**
     * Minimal JSON string field extractor — avoids pulling in a JSON library dep.
     * Finds {@code "field":"value"} inside {@code json}. Returns null when absent.
     */
    private static String extractStringField(String json, String field) {
        String needle = "\"" + field + "\"";
        int idx = json.indexOf(needle);
        if (idx < 0) {
            return null;
        }
        int colonIdx = json.indexOf(':', idx + needle.length());
        if (colonIdx < 0) {
            return null;
        }
        int quoteStart = json.indexOf('"', colonIdx + 1);
        if (quoteStart < 0) {
            return null;
        }
        StringBuilder value = new StringBuilder();
        int i = quoteStart + 1;
        while (i < json.length()) {
            char c = json.charAt(i);
            if (c == '"') {
                return value.toString();
            } else if (c == '\\' && i + 1 < json.length()) {
                char next = json.charAt(i + 1);
                switch (next) {
                    case '"'  -> value.append('"');
                    case '\\' -> value.append('\\');
                    case 'n'  -> value.append('\n');
                    case 'r'  -> value.append('\r');
                    case 't'  -> value.append('\t');
                    default   -> value.append(next);
                }
                i += 2;
            } else {
                value.append(c);
                i++;
            }
        }
        return null; // unterminated string
    }
}
