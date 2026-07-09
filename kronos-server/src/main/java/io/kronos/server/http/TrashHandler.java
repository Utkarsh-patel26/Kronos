package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;

import java.io.IOException;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Item 137 — Soft-delete trash namespace endpoints on {@code /.trash/}.
 *
 * <ul>
 *   <li>GET    /.trash/{key} — stale read of the trashed value</li>
 *   <li>POST   /.trash/{key}/restore — restore trashed key back to its original</li>
 *   <li>DELETE /.trash/{key} — permanently delete the trash entry</li>
 * </ul>
 */
final class TrashHandler implements HttpHandler {

    private static final String PREFIX = "/.trash/";
    private static final String CLUSTER_UNAVAILABLE = "{\"error\":\"cluster unavailable\"}";

    private final RaftNode       raft;
    private final KvStateMachine sm;
    @SuppressWarnings("unused")
    private final Map<NodeId, String> peerHttpAddresses;

    TrashHandler(RaftNode raft, KvStateMachine sm, Map<NodeId, String> peerHttpAddresses) {
        this.raft              = raft;
        this.sm                = sm;
        this.peerHttpAddresses = peerHttpAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            String path = ex.getRequestURI().getPath();
            String rest = path.substring(PREFIX.length()); // key or key/restore

            boolean isRestore = rest.endsWith("/restore");
            String key;
            if (isRestore) {
                key = rest.substring(0, rest.length() - "/restore".length());
            } else {
                key = rest;
            }

            if (key.isEmpty()) {
                KeysHandler.sendText(ex, 400, "{\"error\":\"key must not be empty\"}");
                return;
            }

            String method = ex.getRequestMethod();
            if (isRestore && "POST".equals(method)) {
                handleRestore(ex, key);
            } else if (!isRestore && "GET".equals(method)) {
                handleGet(ex, key);
            } else if (!isRestore && "DELETE".equals(method)) {
                handleDelete(ex, key);
            } else {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
            }
        } finally {
            ex.close();
        }
    }

    private void handleGet(HttpExchange ex, String key) throws IOException {
        String trashKey = "/trash/" + key;
        byte[] value = sm.get(trashKey);
        if (value == null) {
            KeysHandler.sendText(ex, 404, "{\"error\":\"not found\"}");
        } else {
            String b64 = Base64.getEncoder().encodeToString(value);
            KeysHandler.sendJson(ex, 200,
                "{\"key\":\"" + KeysHandler.escape(key) + "\""
                + ",\"value\":\"" + b64 + "\"}");
        }
    }

    private void handleRestore(HttpExchange ex, String key) throws IOException {
        String trashKey = "/trash/" + key;
        byte[] value = sm.get(trashKey);
        if (value == null) {
            KeysHandler.sendText(ex, 404, "{\"error\":\"not found in trash\"}");
            return;
        }
        // Restore: PUT original key, then DELETE trash key — encoded as a batch
        List<CommandEncoder.BatchOp> ops = List.of(
            CommandEncoder.BatchOp.put(key, value),
            CommandEncoder.BatchOp.delete(trashKey)
        );
        byte[] command = CommandEncoder.encodeBatch(ops);
        try {
            io.kronos.raft.core.CommitResult res =
                raft.appendCommandWithResult(command).get(5, SECONDS);
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"committed\",\"index\":" + res.index().value()
                + ",\"key\":\"" + KeysHandler.escape(key) + "\"}");
        } catch (ExecutionException e) {
            redirectOrFail(ex, e.getCause());
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
        }
    }

    private void handleDelete(HttpExchange ex, String key) throws IOException {
        String trashKey = "/trash/" + key;
        byte[] command = CommandEncoder.encodeDelete(trashKey);
        try {
            io.kronos.raft.core.CommitResult res =
                raft.appendCommandWithResult(command).get(5, SECONDS);
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"committed\",\"index\":" + res.index().value() + "}");
        } catch (ExecutionException e) {
            redirectOrFail(ex, e.getCause());
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
        }
    }

    private void redirectOrFail(HttpExchange ex, Throwable cause) throws IOException {
        if (cause instanceof NotLeaderException) {
            ex.getResponseHeaders().set("Retry-After", "1");
            KeysHandler.sendText(ex, 503, "{\"error\":\"not leader\"}");
        } else {
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
        }
    }
}
