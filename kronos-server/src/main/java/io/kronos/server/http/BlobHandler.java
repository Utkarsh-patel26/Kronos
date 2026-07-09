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
import java.io.OutputStream;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Handles {@code /blobs/{key}} — content-addressable value deduplication (item 131).
 *
 * <p>Values at or above {@link KvStateMachine#BLOB_SENTINEL} threshold bytes are stored once
 * by SHA-256 hash; keys hold {@code __blob__:<hashHex>} sentinel references. GET
 * transparently resolves the reference, so clients see identical behaviour to
 * {@code /keys/}. Identical byte sequences cost one storage slot regardless of how many
 * keys reference them.
 *
 * <pre>
 * PUT    /blobs/{key}   – store value with content-addressing; returns hash + deduped flag
 * GET    /blobs/{key}   – linearizable read (resolves blob reference transparently)
 * DELETE /blobs/{key}   – decrement refcount; removes blob when count reaches zero
 * GET    /blobs/stats   – stale blob-store statistics (blobCount, totalBytes, dedupeRatio)
 * </pre>
 */
final class BlobHandler implements HttpHandler {

    private static final String PREFIX               = "/blobs/";
    private static final String STATS_KEY            = "stats";
    private static final String CLUSTER_UNAVAILABLE  = "{\"error\":\"cluster unavailable\"}";

    private final RaftNode            raft;
    private final KvStateMachine      sm;
    private final Map<NodeId, String> peerHttpAddresses;

    BlobHandler(RaftNode raft, KvStateMachine sm, Map<NodeId, String> peerHttpAddresses) {
        this.raft              = raft;
        this.sm                = sm;
        this.peerHttpAddresses = peerHttpAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            String path = ex.getRequestURI().getPath();
            String rest = path.substring(PREFIX.length()); // everything after "/blobs/"

            if (rest.isEmpty()) {
                KeysHandler.sendText(ex, 400, "{\"error\":\"key must not be empty\"}");
                return;
            }

            // GET /blobs/stats — stale blob-store statistics (special-cased route)
            if (STATS_KEY.equals(rest) && "GET".equals(ex.getRequestMethod())) {
                handleStats(ex);
                return;
            }

            String method = ex.getRequestMethod();
            switch (method) {
                case "GET"    -> handleGet(ex, rest);
                case "PUT"    -> handlePut(ex, rest);
                case "DELETE" -> handleDelete(ex, rest);
                default       -> KeysHandler.sendText(ex, 405, "{\"error\":\"Method Not Allowed\"}");
            }
        } finally {
            ex.close();
        }
    }

    // -----------------------------------------------------------------------

    /**
     * GET /blobs/{key} — linearizable read. Calls {@link RaftNode#confirmLeadership()}
     * then delegates to {@link KvStateMachine#get(String)}, which transparently
     * resolves any {@code __blob__:} sentinel reference to its actual bytes.
     */
    private void handleGet(HttpExchange ex, String key) throws IOException {
        try {
            raft.confirmLeadership().get(2, SECONDS);
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), key);
            return;
        } catch (TimeoutException e) {
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
            return;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
            return;
        }

        byte[] value = sm.get(key);
        if (value == null) {
            KeysHandler.sendText(ex, 404, "{\"error\":\"not found\"}");
        } else {
            ex.getResponseHeaders().set("Content-Type", "application/octet-stream");
            ex.sendResponseHeaders(200, value.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(value);
            }
        }
    }

    // -----------------------------------------------------------------------

    /**
     * PUT /blobs/{key} — compute SHA-256 of the request body, encode a
     * {@link CommandEncoder#BLOB_PUT} command, and submit it to the Raft log.
     * Returns {@code {"status":"committed","hash":"<hex>","size":<n>,"index":<N>,"deduped":<bool>}}.
     * The {@code deduped} field is best-effort: it reflects whether the hash existed
     * in the blob store at the time the HTTP handler checked, which may race with a
     * concurrent DELETE.
     */
    private void handlePut(HttpExchange ex, String key) throws IOException {
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()), key);
            return;
        }

        byte[] value;
        try {
            value = KeysHandler.readBoundedBody(ex);
        } catch (KeysHandler.RequestBodyTooLargeException e) {
            KeysHandler.sendText(ex, 413, "{\"error\":\"request body too large\"}");
            return;
        }

        // Compute SHA-256 before hitting the Raft log — cheap CPU work.
        String hashHex = sha256Hex(value);

        // Best-effort dedup check before the write commits (racy but informative).
        boolean alreadyExists = sm.blobExists(hashHex);

        byte[] command = CommandEncoder.encodeBlobPut(key, hashHex, value);
        try {
            CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
            ex.getResponseHeaders().set("X-Kronos-Index", String.valueOf(res.index().value()));
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"committed\""
                + ",\"hash\":\"" + hashHex + "\""
                + ",\"size\":" + value.length
                + ",\"index\":" + res.index().value()
                + ",\"deduped\":" + alreadyExists + "}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), key);
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
        }
    }

    // -----------------------------------------------------------------------

    /**
     * DELETE /blobs/{key} — encode a {@link CommandEncoder#BLOB_DELETE} command and
     * submit it to the Raft log. Decrements the blob reference count; removes the
     * blob bytes when the count reaches zero.
     */
    private void handleDelete(HttpExchange ex, String key) throws IOException {
        if (raft.role() != RaftRole.LEADER) {
            redirectToLeader(ex, new NotLeaderException(raft.currentLeader()), key);
            return;
        }

        byte[] command = CommandEncoder.encodeBlobDelete(key);
        try {
            CommitResult res = raft.appendCommandWithResult(command).get(5, SECONDS);
            ex.getResponseHeaders().set("X-Kronos-Index", String.valueOf(res.index().value()));
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"committed\",\"index\":" + res.index().value() + "}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause(), key);
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202, "{\"status\":\"pending\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE);
        }
    }

    // -----------------------------------------------------------------------

    /**
     * GET /blobs/stats — returns stale (local) blob-store statistics:
     * {@code {"blobCount":<n>,"totalBytes":<n>,"dedupeRatio":<f>}} where
     * {@code dedupeRatio = totalRefcounts / blobCount} (1.0 when no blobs exist).
     */
    private void handleStats(HttpExchange ex) throws IOException {
        int  blobCount  = sm.blobCount();
        long totalBytes = sm.blobTotalBytes();
        long totalRefs  = sm.blobTotalRefs();
        // Ratio > 1.0 means multiple keys share the same blob (dedup savings).
        String ratioStr;
        if (blobCount == 0) {
            ratioStr = "1.0";
        } else {
            long whole   = totalRefs / blobCount;
            long frac100 = (totalRefs * 100 / blobCount) % 100;
            ratioStr = whole + "." + (frac100 < 10 ? "0" : "") + frac100;
        }
        KeysHandler.sendJson(ex, 200,
            "{\"blobCount\":" + blobCount
            + ",\"totalBytes\":" + totalBytes
            + ",\"dedupeRatio\":" + ratioStr + "}");
    }

    // -----------------------------------------------------------------------

    /** Redirects non-leader requests to the known leader when one is available. */
    private void redirectToLeader(HttpExchange ex, Throwable cause, String key)
            throws IOException {
        if (cause instanceof NotLeaderException nle) {
            NodeId leader = nle.knownLeader();
            if (leader != null) {
                String httpAddr = peerHttpAddresses.get(leader);
                if (httpAddr != null) {
                    String encodedKey = URLEncoder.encode(key, StandardCharsets.UTF_8)
                        .replace("+", "%20");
                    ex.getResponseHeaders().set("Location",
                        KeysHandler.toUrl(httpAddr) + "/blobs/" + encodedKey);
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

    // -----------------------------------------------------------------------

    /** Computes the lower-case SHA-256 hex digest of the given bytes. */
    private static String sha256Hex(byte[] data) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(data);
            StringBuilder sb = new StringBuilder(digest.length * 2);
            for (byte b : digest) {
                int v = b & 0xFF;
                if (v < 16) {
                    sb.append('0');
                }
                sb.append(Integer.toHexString(v));
            }
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 is guaranteed by the Java SE specification — this cannot happen.
            throw new AssertionError("SHA-256 unavailable", e);
        }
    }
}
