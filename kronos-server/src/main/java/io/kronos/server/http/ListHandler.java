package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;

import io.kronos.common.model.NodeId;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Item 61 — List push/pop endpoints on {@code /lists/}.
 *
 * <ul>
 *   <li>POST /lists/{key}/push — append raw body to list; returns size</li>
 *   <li>POST /lists/{key}/pop  — remove and return head element</li>
 *   <li>GET  /lists/{key}/len  — stale read: list length</li>
 *   <li>GET  /lists/{key}      — stale read: full list (capped at 1000 items)</li>
 * </ul>
 */
final class ListHandler implements HttpHandler {

    private static final String PREFIX = "/lists/";
    private static final int    MAX_LIST_ITEMS = 1_000;
    private static final String CLUSTER_UNAVAILABLE = "{\"error\":\"cluster unavailable\"}";

    private final RaftNode       raft;
    private final KvStateMachine sm;
    @SuppressWarnings("unused")
    private final Map<NodeId, String> peerHttpAddresses;

    ListHandler(RaftNode raft, KvStateMachine sm, Map<NodeId, String> peerHttpAddresses) {
        this.raft              = raft;
        this.sm                = sm;
        this.peerHttpAddresses = peerHttpAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            String path = ex.getRequestURI().getPath();
            // strip "/lists/"
            String rest = path.substring(PREFIX.length());

            boolean isPush = rest.endsWith("/push");
            boolean isPop  = rest.endsWith("/pop");
            boolean isLen  = rest.endsWith("/len");

            String key;
            if (isPush) {
                key = rest.substring(0, rest.length() - "/push".length());
            } else if (isPop) {
                key = rest.substring(0, rest.length() - "/pop".length());
            } else if (isLen) {
                key = rest.substring(0, rest.length() - "/len".length());
            } else {
                key = rest;
            }

            if (key.isEmpty()) {
                KeysHandler.sendText(ex, 400, "{\"error\":\"key must not be empty\"}");
                return;
            }

            String method = ex.getRequestMethod();
            if (isPush && "POST".equals(method)) {
                handlePush(ex, key);
            } else if (isPop && "POST".equals(method)) {
                handlePop(ex, key);
            } else if (isLen && "GET".equals(method)) {
                handleLen(ex, key);
            } else if (!isPush && !isPop && !isLen && "GET".equals(method)) {
                handleList(ex, key);
            } else {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
            }
        } finally {
            ex.close();
        }
    }

    private void handlePush(HttpExchange ex, String key) throws IOException {
        if (DrainState.isDraining()) {
            ex.getResponseHeaders().set("Retry-After", "5");
            KeysHandler.sendText(ex, 503, "{\"error\":\"node draining\"}");
            return;
        }
        byte[] value;
        try {
            value = KeysHandler.readBoundedBody(ex);
        } catch (KeysHandler.RequestBodyTooLargeException e) {
            KeysHandler.sendText(ex, 413, "{\"error\":\"request body too large\"}");
            return;
        }
        byte[] command = CommandEncoder.encodeListPush(key, value);
        try {
            io.kronos.raft.core.CommitResult res =
                raft.appendCommandWithResult(command).get(5, SECONDS);
            Object result = res.result();
            int size = result instanceof Integer i ? i : 0;
            KeysHandler.sendJson(ex, 200,
                "{\"size\":" + size
                + ",\"status\":\"committed\",\"index\":" + res.index().value() + "}");
        } catch (ExecutionException e) {
            redirectOrFail(ex, e.getCause());
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
        }
    }

    private void handlePop(HttpExchange ex, String key) throws IOException {
        if (DrainState.isDraining()) {
            ex.getResponseHeaders().set("Retry-After", "5");
            KeysHandler.sendText(ex, 503, "{\"error\":\"node draining\"}");
            return;
        }
        byte[] command = CommandEncoder.encodeListPop(key);
        try {
            io.kronos.raft.core.CommitResult res =
                raft.appendCommandWithResult(command).get(5, SECONDS);
            Object result = res.result();
            String valJson = result instanceof byte[] bytes
                ? "\"" + Base64.getEncoder().encodeToString(bytes) + "\""
                : "null";
            KeysHandler.sendJson(ex, 200,
                "{\"value\":" + valJson
                + ",\"status\":\"committed\",\"index\":" + res.index().value() + "}");
        } catch (ExecutionException e) {
            redirectOrFail(ex, e.getCause());
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
        }
    }

    private void handleLen(HttpExchange ex, String key) throws IOException {
        byte[] raw = sm.get(key);
        int size = 0;
        if (raw != null) {
            size = decodeListSize(raw);
        }
        KeysHandler.sendJson(ex, 200, "{\"size\":" + size + "}");
    }

    private void handleList(HttpExchange ex, String key) throws IOException {
        Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
        int limit = Math.min(MAX_LIST_ITEMS,
            parseInt(q.getOrDefault("limit", String.valueOf(MAX_LIST_ITEMS)), MAX_LIST_ITEMS));
        byte[] raw = sm.get(key);
        if (raw == null) {
            KeysHandler.sendJson(ex, 200, "{\"size\":0,\"items\":[]}");
            return;
        }
        List<byte[]> items = decodeList(raw, limit);
        int totalSize = decodeListSize(raw);
        StringBuilder sb = new StringBuilder();
        sb.append("{\"size\":").append(totalSize).append(",\"items\":[");
        boolean first = true;
        for (byte[] item : items) {
            if (!first) sb.append(',');
            first = false;
            sb.append('"').append(Base64.getEncoder().encodeToString(item)).append('"');
        }
        sb.append("]}");
        KeysHandler.sendJson(ex, 200, sb.toString());
    }

    private void redirectOrFail(HttpExchange ex, Throwable cause) throws IOException {
        if (cause instanceof NotLeaderException) {
            ex.getResponseHeaders().set("Retry-After", "1");
            KeysHandler.sendText(ex, 503, "{\"error\":\"not leader\"}");
        } else {
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
        }
    }

    // -----------------------------------------------------------------------
    // List serialization helpers (must mirror KvStateMachine)
    // -----------------------------------------------------------------------

    private static int decodeListSize(byte[] raw) {
        if (raw == null || raw.length < 4) {
            return 0;
        }
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(raw));
            return in.readInt();
        } catch (IOException e) {
            return 0;
        }
    }

    private static List<byte[]> decodeList(byte[] raw, int limit) {
        List<byte[]> result = new ArrayList<>();
        if (raw == null || raw.length < 4) {
            return result;
        }
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(raw));
            int count = in.readInt();
            int toRead = Math.min(count, limit);
            for (int i = 0; i < toRead; i++) {
                int len = in.readInt();
                if (len < 0 || len > 64 * 1024 * 1024) {
                    break;
                }
                byte[] item = new byte[len];
                in.readFully(item);
                result.add(item);
            }
        } catch (IOException e) {
            // return partial result
        }
        return result;
    }

    private static int parseInt(String s, int def) {
        try {
            return Integer.parseInt(s);
        } catch (NumberFormatException e) {
            return def;
        }
    }
}
