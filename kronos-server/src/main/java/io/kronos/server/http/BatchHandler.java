package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.CommandEncoder.BatchOp;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Handles {@code POST /batch} — an atomic multi-key write. All operations in the
 * body travel as a <em>single</em> Raft log entry, so they commit together and the
 * state machine applies them together: other clients can never observe a partially
 * applied batch.
 *
 * <p>The body is plain text, one operation per line, with keys and values
 * base64-encoded so arbitrary binary content needs no escaping:
 * <pre>
 * put &lt;base64-key&gt; &lt;base64-value&gt;
 * del &lt;base64-key&gt;
 * </pre>
 *
 * Success: {@code {"status":"committed","index":N,"ops":K}}. Non-leader nodes
 * answer 307 with a {@code Location} header pointing at the leader's /batch.
 */
final class BatchHandler implements HttpHandler {

    private static final String CLUSTER_UNAVAILABLE_JSON = "{\"error\":\"cluster unavailable\"}";

    /** Hard cap on operations per batch — mirrors the state machine's own bound. */
    private static final int MAX_OPS = 10_000;

    private final RaftNode raft;
    private final Map<NodeId, String> peerHttpAddresses;
    private final WriteThrottle throttle;

    BatchHandler(RaftNode raft, Map<NodeId, String> peerHttpAddresses) {
        this(raft, peerHttpAddresses, new WriteThrottle(Integer.MAX_VALUE));
    }

    BatchHandler(RaftNode raft, Map<NodeId, String> peerHttpAddresses, WriteThrottle throttle) {
        this.raft              = raft;
        this.peerHttpAddresses = peerHttpAddresses;
        this.throttle          = throttle;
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

            // Quick pre-read role check: avoid buffering up to 32 MiB then discarding
            // it just to send a 307. The authoritative check is inside appendCommand.
            if (raft.role() != io.kronos.raft.core.RaftRole.LEADER) {
                NodeId leader = raft.currentLeader();
                if (leader != null) {
                    String httpAddr = peerHttpAddresses.get(leader);
                    if (httpAddr != null) {
                        ex.getResponseHeaders().set("Location",
                            KeysHandler.toUrl(httpAddr) + "/batch");
                        KeysHandler.sendText(ex, 307,
                            "{\"error\":\"not leader\",\"leader\":\""
                            + KeysHandler.escape(leader.value()) + "\"}");
                        return;
                    }
                }
            }

            byte[] body;
            try {
                body = KeysHandler.readBoundedBody(ex);
            } catch (KeysHandler.RequestBodyTooLargeException e) {
                KeysHandler.sendText(ex, 413, "{\"error\":\"request body too large\"}");
                return;
            }

            List<BatchOp> ops;
            try {
                ops = parseOps(new String(body, StandardCharsets.UTF_8));
            } catch (BatchParseException e) {
                KeysHandler.sendText(ex, 400,
                    "{\"error\":\"" + KeysHandler.escape(e.getMessage()) + "\"}");
                return;
            }

            commitAndRespond(ex, ops);
        } finally {
            ex.close();
        }
    }

    // -----------------------------------------------------------------------

    private void commitAndRespond(HttpExchange ex, List<BatchOp> ops) throws IOException {
        byte[] command = CommandEncoder.encodeBatch(ops);
        if (command.length > KeysHandler.MAX_COMMAND_BYTES) {
            KeysHandler.sendText(ex, 413,
                "{\"error\":\"encoded batch command exceeds replication frame limit\"}");
            return;
        }
        // A retried batch must not double-apply (the issue explicitly calls out batch);
        // wrap with the Idempotency-Key when supplied so the retry is a no-op at apply.
        command = KeysHandler.applyIdempotency(ex, command);
        if (command == null) {
            return; // malformed Idempotency-Key — 400 already sent
        }
        if (!throttle.tryAcquire()) {
            ex.getResponseHeaders().set("Retry-After", "1");
            KeysHandler.sendText(ex, 429, "{\"error\":\"too many in-flight writes\"}");
            return;
        }
        try {
            LogIndex idx = raft.appendCommand(command).get(5, SECONDS);
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"committed\",\"index\":" + idx.value()
                + ",\"ops\":" + ops.size() + "}");
        } catch (ExecutionException e) {
            redirectToLeader(ex, e.getCause());
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202,
                "{\"status\":\"pending\","
                + "\"message\":\"commit in progress — poll /cluster commitIndex or retry\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        } finally {
            throttle.release();
        }
    }

    private void redirectToLeader(HttpExchange ex, Throwable cause) throws IOException {
        if (cause instanceof NotLeaderException nle) {
            NodeId leader = nle.knownLeader();
            if (leader != null) {
                String httpAddr = peerHttpAddresses.get(leader);
                if (httpAddr != null) {
                    ex.getResponseHeaders().set("Location", KeysHandler.toUrl(httpAddr) + "/batch");
                    KeysHandler.sendText(ex, 307, "{\"error\":\"not leader\","
                        + "\"leader\":\"" + KeysHandler.escape(leader.value()) + "\"}");
                    return;
                }
                ex.getResponseHeaders().set("X-Raft-Leader", leader.value());
            }
            // Never a 307 without Location — clients can't follow it (see KeysHandler).
            ex.getResponseHeaders().set("Retry-After", "1");
            KeysHandler.sendText(ex, 503, "{\"error\":\"not leader\","
                + "\"leader\":\"" + (leader != null ? KeysHandler.escape(leader.value()) : "")
                + "\"}");
        } else {
            KeysHandler.sendText(ex, 503, CLUSTER_UNAVAILABLE_JSON);
        }
    }

    /**
     * Parses the line-oriented batch body into ops, failing the whole request on the
     * first malformed line (reported with its 1-based line number).
     *
     * <p>Lines are read incrementally so MAX_OPS is enforced before the full body
     * is split: a 32 MiB body of single-byte lines would produce ~16M String objects
     * before the cap was ever checked.
     */
    private static List<BatchOp> parseOps(String body) {
        List<BatchOp> ops = new ArrayList<>();
        try (BufferedReader reader = new BufferedReader(new StringReader(body))) {
            String line;
            int lineNo = 0;
            while ((line = reader.readLine()) != null) {
                lineNo++;
                line = line.trim();
                if (line.isEmpty()) {
                    continue;
                }
                if (ops.size() >= MAX_OPS) {
                    throw new BatchParseException("batch exceeds " + MAX_OPS + " ops");
                }
                ops.add(parseLine(line, lineNo));
            }
        } catch (IOException e) {
            throw new BatchParseException("failed to read batch body: " + e.getMessage());
        }
        if (ops.isEmpty()) {
            throw new BatchParseException("batch must contain at least one op");
        }
        return ops;
    }

    private static BatchOp parseLine(String line, int lineNo) {
        String[] parts = line.split(" +");
        if ("put".equals(parts[0]) && parts.length == 3) {
            return BatchOp.put(decodeUtf8Key(parts[1], lineNo), b64(parts[2], lineNo));
        }
        if ("del".equals(parts[0]) && parts.length == 2) {
            return BatchOp.delete(decodeUtf8Key(parts[1], lineNo));
        }
        throw new BatchParseException(
            "line " + lineNo + ": expected 'put <b64key> <b64value>' or 'del <b64key>'");
    }

    private static String decodeUtf8Key(String b64Key, int lineNo) {
        byte[] raw = b64(b64Key, lineNo);
        if (raw.length > KeysHandler.MAX_KEY_BYTES) {
            throw new BatchParseException(
                "line " + lineNo + ": key exceeds " + KeysHandler.MAX_KEY_BYTES + " bytes");
        }
        return new String(raw, StandardCharsets.UTF_8);
    }

    private static byte[] b64(String s, int lineNo) {
        try {
            return Base64.getDecoder().decode(s);
        } catch (IllegalArgumentException e) {
            throw new BatchParseException("line " + lineNo + ": invalid base64", e);
        }
    }

    /** Signals a malformed batch body; the message is safe to surface to the client. */
    private static final class BatchParseException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        BatchParseException(String message) { super(message); }

        BatchParseException(String message, Throwable cause) { super(message, cause); }
    }
}
