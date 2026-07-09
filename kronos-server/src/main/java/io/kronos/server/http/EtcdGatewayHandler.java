package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.json.Json;
import io.kronos.common.json.JsonNode;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * gRPC/etcd-compatible HTTP-JSON gateway translation layer (Item 67).
 * Exposes /v3/kv/put, /v3/kv/range, /v3/kv/deleterange, /v3/kv/txn.
 */
public final class EtcdGatewayHandler implements HttpHandler {

    private final RaftNode raft;
    private final KvStateMachine sm;
    private final Map<NodeId, String> peerHttpAddresses;

    public EtcdGatewayHandler(RaftNode raft, KvStateMachine sm, Map<NodeId, String> peerHttpAddresses) {
        this.raft = raft;
        this.sm = sm;
        this.peerHttpAddresses = peerHttpAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
                return;
            }

            // Redirect non-leaders
            if (raft.role() != RaftRole.LEADER) {
                NodeId leader = raft.currentLeader();
                if (leader != null) {
                    String httpAddr = peerHttpAddresses.get(leader);
                    if (httpAddr != null) {
                        String location = KeysHandler.toUrl(httpAddr) + ex.getRequestURI().getPath();
                        ex.getResponseHeaders().set("Location", location);
                        KeysHandler.sendText(ex, 307, "Redirecting to leader");
                        return;
                    }
                }
                KeysHandler.sendText(ex, 503, "No leader available");
                return;
            }

            String path = ex.getRequestURI().getPath();
            byte[] reqBody = ex.getRequestBody().readAllBytes();
            String jsonStr = new String(reqBody, StandardCharsets.UTF_8);
            JsonNode req = Json.parse(jsonStr);

            switch (path) {
                case "/v3/kv/put" -> handlePut(ex, req);
                case "/v3/kv/range" -> handleRange(ex, req);
                case "/v3/kv/deleterange" -> handleDeleteRange(ex, req);
                case "/v3/kv/txn" -> handleTxn(ex, req);
                default -> KeysHandler.sendText(ex, 404, "Not Found");
            }
        } catch (Exception e) {
            KeysHandler.sendText(ex, 500, "{\"error\":\"" + KeysHandler.escape(e.getMessage()) + "\"}");
        } finally {
            ex.close();
        }
    }

    private void handlePut(HttpExchange ex, JsonNode req) throws Exception {
        String keyB64 = req.get("key").asString();
        String valB64 = req.get("value").asString();
        if (keyB64 == null || valB64 == null) {
            KeysHandler.sendText(ex, 400, "key and value required");
            return;
        }

        byte[] key = Base64.getDecoder().decode(keyB64);
        byte[] val = Base64.getDecoder().decode(valB64);
        String keyStr = new String(key, StandardCharsets.UTF_8);

        byte[] command = CommandEncoder.encodePut(keyStr, val);
        long rev = raft.appendCommandWithResult(command).get(5, TimeUnit.SECONDS).index().value();

        String resp = "{\"header\":{\"cluster_id\":\"1\",\"member_id\":\"1\",\"revision\":" + rev + ",\"raft_term\":1}}";
        KeysHandler.sendJson(ex, 200, resp);
    }

    private void handleRange(HttpExchange ex, JsonNode req) throws Exception {
        String keyB64 = req.get("key").asString();
        if (keyB64 == null) {
            KeysHandler.sendText(ex, 400, "key required");
            return;
        }

        byte[] key = Base64.getDecoder().decode(keyB64);
        String keyStr = new String(key, StandardCharsets.UTF_8);

        byte[] value = sm.get(keyStr);
        long rev = raft.lastApplied().value();

        if (value == null) {
            String resp = "{\"header\":{\"cluster_id\":\"1\",\"member_id\":\"1\",\"revision\":" + rev + ",\"raft_term\":1},\"count\":0}";
            KeysHandler.sendJson(ex, 200, resp);
        } else {
            String valB64 = Base64.getEncoder().encodeToString(value);
            String resp = "{\"header\":{\"cluster_id\":\"1\",\"member_id\":\"1\",\"revision\":" + rev + ",\"raft_term\":1},"
                + "\"kvs\":[{\"key\":\"" + keyB64 + "\",\"create_revision\":" + rev + ",\"mod_revision\":" + rev + ",\"version\":1,\"value\":\"" + valB64 + "\"}],"
                + "\"count\":1}";
            KeysHandler.sendJson(ex, 200, resp);
        }
    }

    private void handleDeleteRange(HttpExchange ex, JsonNode req) throws Exception {
        String keyB64 = req.get("key").asString();
        if (keyB64 == null) {
            KeysHandler.sendText(ex, 400, "key required");
            return;
        }

        byte[] key = Base64.getDecoder().decode(keyB64);
        String keyStr = new String(key, StandardCharsets.UTF_8);

        byte[] command = CommandEncoder.encodeDelete(keyStr);
        long rev = raft.appendCommandWithResult(command).get(5, TimeUnit.SECONDS).index().value();

        String resp = "{\"header\":{\"cluster_id\":\"1\",\"member_id\":\"1\",\"revision\":" + rev + ",\"raft_term\":1},\"deleted\":1}";
        KeysHandler.sendJson(ex, 200, resp);
    }

    private void handleTxn(HttpExchange ex, JsonNode req) throws Exception {
        List<JsonNode> compares = req.get("compare").asList();
        List<JsonNode> success = req.get("success").asList();

        if (compares.isEmpty() || success.isEmpty()) {
            KeysHandler.sendText(ex, 400, "compares and success operations required");
            return;
        }

        JsonNode cmp = compares.get(0);
        String keyB64 = cmp.get("key").asString();
        String expectedB64 = cmp.get("value").asString();

        JsonNode succOp = success.get(0).get("request_put");
        String succKeyB64 = succOp.get("key").asString();
        String succValB64 = succOp.get("value").asString();

        byte[] key = Base64.getDecoder().decode(keyB64);
        byte[] expected = Base64.getDecoder().decode(expectedB64);
        byte[] newValue = Base64.getDecoder().decode(succValB64);

        String keyStr = new String(key, StandardCharsets.UTF_8);

        byte[] command = CommandEncoder.encodeCas(keyStr, expected, newValue);
        long rev = raft.appendCommandWithResult(command).get(5, TimeUnit.SECONDS).index().value();

        String resp = "{\"header\":{\"cluster_id\":\"1\",\"member_id\":\"1\",\"revision\":" + rev + ",\"raft_term\":1},\"succeeded\":true}";
        KeysHandler.sendJson(ex, 200, resp);
    }
}
