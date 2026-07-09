package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.CommitResult;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Handles /compress/ — dictionary management (replicated via Raft) and
 * node-local compress/decompress using Java's built-in Deflater/Inflater
 * with preset dictionary support.
 *
 * <pre>
 * GET    /compress/dictionaries           – list all dictionaries
 * PUT    /compress/dictionaries/{name}    – store/replace a dictionary
 * GET    /compress/dictionaries/{name}    – retrieve a dictionary
 * DELETE /compress/dictionaries/{name}    – delete a dictionary
 * POST   /compress/compress?dict={name}   – compress body with named dictionary
 * POST   /compress/decompress?dict={name} – decompress body with named dictionary
 * </pre>
 */
final class CompressHandler implements HttpHandler {

    private static final String DICT_PREFIX = "__dict__/";
    private static final int MAX_DICT_NAME_LEN = 128;
    private static final String CLUSTER_UNAVAILABLE = "{\"error\":\"cluster unavailable\"}";

    private final RaftNode raft;
    private final KvStateMachine sm;
    private final Map<NodeId, String> peerHttpAddresses;

    CompressHandler(RaftNode raft, KvStateMachine sm, Map<NodeId, String> peerHttpAddresses) {
        this.raft = raft;
        this.sm = sm;
        this.peerHttpAddresses = peerHttpAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            String path = ex.getRequestURI().getPath();
            String rest = path.startsWith("/compress/")
                ? path.substring("/compress/".length())
                : "";

            String method = ex.getRequestMethod();

            if ("compress".equals(rest) && "POST".equals(method)) {
                handleCompress(ex);
            } else if ("decompress".equals(rest) && "POST".equals(method)) {
                handleDecompress(ex);
            } else if ("dictionaries".equals(rest) || "dictionaries/".equals(rest)) {
                if ("GET".equals(method)) {
                    handleListDicts(ex);
                } else {
                    KeysHandler.sendText(ex, 405, "{\"error\":\"Method Not Allowed\"}");
                }
            } else if (rest.startsWith("dictionaries/")) {
                String name = rest.substring("dictionaries/".length());
                if (name.isEmpty()) {
                    handleListDicts(ex);
                } else {
                    handleDict(ex, method, name);
                }
            } else {
                KeysHandler.sendText(ex, 404, "{\"error\":\"not found\"}");
            }
        } finally {
            ex.close();
        }
    }

    private void handleListDicts(HttpExchange ex) throws IOException {
        List<String> keys = sm.keys(DICT_PREFIX, null, 10_000);
        StringBuilder sb = new StringBuilder("{\"dictionaries\":[");
        boolean first = true;
        for (String k : keys) {
            String name = k.substring(DICT_PREFIX.length());
            byte[] val = sm.get(k);
            int size = val != null ? val.length : 0;
            if (!first) {
                sb.append(',');
            }
            first = false;
            sb.append("{\"name\":\"").append(KeysHandler.escape(name))
              .append("\",\"size\":").append(size).append('}');
        }
        sb.append("]}");
        KeysHandler.sendJson(ex, 200, sb.toString());
    }

    private void handleDict(HttpExchange ex, String method, String name) throws IOException {
        if (name.length() > MAX_DICT_NAME_LEN) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"dictionary name too long\"}");
            return;
        }
        String kvKey = DICT_PREFIX + name;

        switch (method) {
            case "GET" -> handleDictGet(ex, name, kvKey);
            case "PUT" -> handleDictPut(ex, name, kvKey);
            case "DELETE" -> handleDictDelete(ex, name, kvKey);
            default -> KeysHandler.sendText(ex, 405, "{\"error\":\"Method Not Allowed\"}");
        }
    }

    private void handleDictGet(HttpExchange ex, String name, String kvKey) throws IOException {
        String rawQuery = ex.getRequestURI().getRawQuery();
        if (!QueryParams.wantsStale(rawQuery)) {
            try {
                raft.confirmLeadership().get(2, SECONDS);
            } catch (ExecutionException e) {
                redirectToLeader(ex, e.getCause(), name);
                return;
            } catch (TimeoutException e) {
                KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
                return;
            }
        }
        byte[] val = sm.get(kvKey);
        if (val == null) {
            KeysHandler.sendText(ex, 404, "{\"error\":\"dictionary not found\"}");
        } else {
            ex.getResponseHeaders().set("Content-Type", "application/octet-stream");
            ex.sendResponseHeaders(200, val.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(val);
            }
        }
    }

    private void handleDictPut(HttpExchange ex, String name, String kvKey) throws IOException {
        byte[] body;
        try {
            body = KeysHandler.readBoundedBody(ex);
        } catch (KeysHandler.RequestBodyTooLargeException e) {
            KeysHandler.sendText(ex, 413, "{\"error\":\"request body too large\"}");
            return;
        }
        byte[] command = CommandEncoder.encodePut(kvKey, body);
        try {
            CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
            KeysHandler.sendJson(ex, 200,
                "{\"name\":\"" + KeysHandler.escape(name) + "\","
                + "\"size\":" + body.length + ","
                + "\"created\":true,"
                + "\"index\":" + res.index().value() + "}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), name);
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
        }
    }

    private void handleDictDelete(HttpExchange ex, String name, String kvKey) throws IOException {
        byte[] command = CommandEncoder.encodeDelete(kvKey);
        try {
            CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
            KeysHandler.sendJson(ex, 200,
                "{\"name\":\"" + KeysHandler.escape(name) + "\","
                + "\"deleted\":true,"
                + "\"index\":" + res.index().value() + "}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), name);
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
        }
    }

    private void handleCompress(HttpExchange ex) throws IOException {
        String dictName = getDictParam(ex);
        if (dictName == null) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"dict query parameter required\"}");
            return;
        }
        byte[] dict = sm.get(DICT_PREFIX + dictName);
        if (dict == null) {
            KeysHandler.sendText(ex, 404, "{\"error\":\"dictionary not found\"}");
            return;
        }
        byte[] data;
        try {
            data = KeysHandler.readBoundedBody(ex);
        } catch (KeysHandler.RequestBodyTooLargeException e) {
            KeysHandler.sendText(ex, 413, "{\"error\":\"request body too large\"}");
            return;
        }
        byte[] compressed = compress(dict, data);
        ex.getResponseHeaders().set("Content-Type", "application/octet-stream");
        ex.getResponseHeaders().set("X-Kronos-Dict", dictName);
        ex.getResponseHeaders().set("X-Kronos-Original-Size", String.valueOf(data.length));
        ex.sendResponseHeaders(200, compressed.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(compressed);
        }
    }

    private void handleDecompress(HttpExchange ex) throws IOException {
        String dictName = getDictParam(ex);
        if (dictName == null) {
            KeysHandler.sendText(ex, 400, "{\"error\":\"dict query parameter required\"}");
            return;
        }
        byte[] dict = sm.get(DICT_PREFIX + dictName);
        if (dict == null) {
            KeysHandler.sendText(ex, 404, "{\"error\":\"dictionary not found\"}");
            return;
        }
        byte[] data;
        try {
            data = KeysHandler.readBoundedBody(ex);
        } catch (KeysHandler.RequestBodyTooLargeException e) {
            KeysHandler.sendText(ex, 413, "{\"error\":\"request body too large\"}");
            return;
        }
        byte[] decompressed;
        try {
            decompressed = decompress(dict, data);
        } catch (DataFormatException e) {
            String detail = e.getMessage() != null ? e.getMessage() : "unknown";
            KeysHandler.sendJson(ex, 400,
                "{\"error\":\"decompression failed\",\"detail\":\""
                + KeysHandler.escape(detail) + "\"}");
            return;
        }
        ex.getResponseHeaders().set("Content-Type", "application/octet-stream");
        ex.getResponseHeaders().set("X-Kronos-Dict", dictName);
        ex.sendResponseHeaders(200, decompressed.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(decompressed);
        }
    }

    private static String getDictParam(HttpExchange ex) {
        String rawQuery = ex.getRequestURI().getRawQuery();
        if (rawQuery == null) {
            return null;
        }
        for (String param : rawQuery.split("&")) {
            if (param.startsWith("dict=")) {
                String val = param.substring(5);
                return val.isEmpty() ? null : val;
            }
        }
        return null;
    }

    private static byte[] compress(byte[] dict, byte[] data) {
        Deflater deflater = new Deflater(Deflater.BEST_COMPRESSION);
        deflater.setDictionary(dict);
        deflater.setInput(data);
        deflater.finish();
        ByteArrayOutputStream out = new ByteArrayOutputStream(data.length);
        byte[] buf = new byte[4096];
        while (!deflater.finished()) {
            int n = deflater.deflate(buf);
            out.write(buf, 0, n);
        }
        deflater.end();
        return out.toByteArray();
    }

    private static byte[] decompress(byte[] dict, byte[] compressed) throws DataFormatException {
        Inflater inflater = new Inflater();
        inflater.setInput(compressed);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[4096];
        while (!inflater.finished()) {
            if (inflater.needsDictionary()) {
                inflater.setDictionary(dict);
            }
            int n = inflater.inflate(buf);
            if (n == 0 && !inflater.finished() && !inflater.needsInput() && !inflater.needsDictionary()) {
                break;
            }
            out.write(buf, 0, n);
        }
        inflater.end();
        return out.toByteArray();
    }

    private void redirectToLeader(HttpExchange ex, Throwable cause, String name) throws IOException {
        if (cause instanceof NotLeaderException nle) {
            NodeId leader = nle.knownLeader();
            if (leader != null) {
                String httpAddr = peerHttpAddresses.get(leader);
                if (httpAddr != null) {
                    String encodedName = URLEncoder.encode(name, StandardCharsets.UTF_8)
                        .replace("+", "%20");
                    ex.getResponseHeaders().set("Location",
                        KeysHandler.toUrl(httpAddr) + "/compress/dictionaries/" + encodedName);
                    KeysHandler.sendText(ex, 307,
                        "{\"error\":\"not leader\",\"leader\":\""
                        + KeysHandler.escape(leader.value()) + "\"}");
                    return;
                }
                ex.getResponseHeaders().set("X-Raft-Leader", leader.value());
            }
            ex.getResponseHeaders().set("Retry-After", "1");
            KeysHandler.sendText(ex, 503,
                "{\"error\":\"not leader\",\"leader\":\""
                + (leader != null ? KeysHandler.escape(leader.value()) : "") + "\"}");
        } else {
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
        }
    }
}
