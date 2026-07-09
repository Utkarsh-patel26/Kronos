package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.json.Json;
import io.kronos.common.json.JsonException;
import io.kronos.common.json.JsonNode;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.CommitResult;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.server.kv.CommandEncoder;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Handles {@code POST /txn} — a guarded multi-key transaction (item 35).
 *
 * <p>Body:
 * <pre>
 * {
 *   "compares":[{"key":"k","expected":"<b64>"},...],
 *   "ops":[{"op":"put","key":"k","value":"<b64>"},{"op":"del","key":"k"},...]
 * }
 * </pre>
 *
 * A compare with {@code "expected":null} means the key must be absent.
 * All compares are checked atomically; if they all pass, the ops are applied.
 *
 * <p>Response: {@code {"committed":bool,"index":N}} where {@code committed=false}
 * means the compare check failed (the ops were not applied). Raft errors still
 * produce 503/307 responses.
 */
final class TransactionHandler implements HttpHandler {

    private final RaftNode            raft;
    private final Map<NodeId, String> peerHttpAddresses;

    TransactionHandler(RaftNode raft, Map<NodeId, String> peerHttpAddresses) {
        this.raft              = raft;
        this.peerHttpAddresses = peerHttpAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
                return;
            }
            // Item 169 — drain mode: refuse new writes while draining
            if (DrainState.isDraining()) {
                ex.getResponseHeaders().set("Retry-After", "5");
                KeysHandler.sendText(ex, 503, "{\"error\":\"node is draining\"}");
                return;
            }
            if (raft.role() != RaftRole.LEADER) {
                redirectToLeader(ex, new NotLeaderException(raft.currentLeader()));
                return;
            }

            byte[] rawBody;
            try {
                rawBody = KeysHandler.readBoundedBody(ex);
            } catch (KeysHandler.RequestBodyTooLargeException e) {
                KeysHandler.sendText(ex, 413, "{\"error\":\"request body too large\"}");
                return;
            }

            // Parse body
            List<CommandEncoder.TxnCompare> compares = new ArrayList<>();
            List<CommandEncoder.BatchOp>    ops      = new ArrayList<>();
            try {
                JsonNode root = Json.parse(new String(rawBody, StandardCharsets.UTF_8));

                for (JsonNode cmp : root.get("compares").asList()) {
                    String key = cmp.get("key").asString(null);
                    if (key == null) {
                        KeysHandler.sendText(ex, 400, "{\"error\":\"compare missing key\"}");
                        return;
                    }
                    // null expected → key must be absent; present string → decoded expected value
                    String expStr = cmp.get("expected").asString(null);
                    byte[] expected = expStr == null ? null : Base64.getDecoder().decode(expStr);
                    compares.add(new CommandEncoder.TxnCompare(key, expected));
                }

                for (JsonNode op : root.get("ops").asList()) {
                    String opType = op.get("op").asString(null);
                    String key    = op.get("key").asString(null);
                    if (opType == null || key == null) {
                        KeysHandler.sendText(ex, 400, "{\"error\":\"op missing op or key\"}");
                        return;
                    }
                    switch (opType) {
                        case "put" -> {
                            String valStr = op.get("value").asString(null);
                            if (valStr == null) {
                                KeysHandler.sendText(ex, 400, "{\"error\":\"put op missing value\"}");
                                return;
                            }
                            ops.add(CommandEncoder.BatchOp.put(key, Base64.getDecoder().decode(valStr)));
                        }
                        case "del" -> ops.add(CommandEncoder.BatchOp.delete(key));
                        default -> {
                            KeysHandler.sendText(ex, 400,
                                "{\"error\":\"unknown op type: " + KeysHandler.escape(opType) + "\"}");
                            return;
                        }
                    }
                }
            } catch (JsonException | IllegalArgumentException e) {
                KeysHandler.sendText(ex, 400, "{\"error\":\"invalid JSON body\"}");
                return;
            }

            if (ops.isEmpty()) {
                KeysHandler.sendText(ex, 400, "{\"error\":\"ops must not be empty\"}");
                return;
            }

            byte[] command = CommandEncoder.encodeTxn(compares, ops);
            byte[] withIdem = KeysHandler.applyIdempotency(ex, command);
            if (withIdem == null) {
                return; // malformed Idempotency-Key — 400 already sent
            }

            try {
                CommitResult res = raft.appendCommandWithResult(withIdem).get(5, SECONDS);
                boolean committed = Boolean.TRUE.equals(res.result());
                KeysHandler.sendJson(ex, 200,
                    "{\"committed\":" + committed + ",\"index\":" + res.index().value() + "}");
            } catch (ExecutionException e) {
                redirectToLeader(ex, e.getCause());
            } catch (TimeoutException e) {
                KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
            }
        } finally {
            ex.close();
        }
    }

    private void redirectToLeader(HttpExchange ex, Throwable cause) throws IOException {
        if (cause instanceof NotLeaderException nle) {
            NodeId leader = nle.knownLeader();
            if (leader != null) {
                String httpAddr = peerHttpAddresses.get(leader);
                if (httpAddr != null) {
                    ex.getResponseHeaders().set("Location",
                        KeysHandler.toUrl(httpAddr) + "/txn");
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

}
