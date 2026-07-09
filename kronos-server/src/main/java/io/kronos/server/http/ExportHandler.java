package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.kv.KvStateMachine;
import io.kronos.server.kv.KvStateMachine.WatchEvent;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/**
 * Item 154 — CDC export stream.
 *
 * <p>{@code GET /export?from=<rev>} streams a consistent snapshot of all current keys
 * (as of {@code lastApplied}) as newline-delimited JSON, then keeps the connection open
 * and appends every subsequent KV change as it is applied. Content type is
 * {@code application/x-ndjson}.
 *
 * <p>Snapshot lines:
 * <pre>{"type":"snapshot","key":"&lt;b64&gt;","value":"&lt;b64&gt;","rev":N}</pre>
 * Change lines:
 * <pre>{"type":"put"|"del","key":"&lt;b64&gt;","value":"&lt;b64&gt;"|null,"rev":N}</pre>
 *
 * <p>When {@code from=<rev>} is supplied, snapshot lines for keys whose revision is
 * &le; {@code from} are skipped — the client already holds those values.
 *
 * <p>Only the leader serves this endpoint; non-leaders respond with 307 and a
 * {@code Location} header pointing to the leader's {@code /export} path.
 *
 * <p>The stream ends when the client disconnects, an {@link IOException} is raised on
 * the response body, or the 15-second HTTP-watchdog force-closes the exchange.
 */
final class ExportHandler implements HttpHandler {

    /**
     * Capacity of the per-request change queue. If the export consumer cannot keep up
     * (slow client, large snapshot write), excess events are dropped. The stream is
     * intended for bootstrapping / ETL, not guaranteed delivery; reconnect and replay
     * from the last received {@code rev} to catch up.
     */
    private static final int QUEUE_CAPACITY = 10_000;

    /** How long to wait for the next change event before looping to check for disconnect. */
    private static final long POLL_TIMEOUT_MS = 500;

    private final RaftNode raft;
    private final KvStateMachine sm;
    private final Map<NodeId, String> peerHttpAddresses;

    ExportHandler(RaftNode raft, KvStateMachine sm, Map<NodeId, String> peerHttpAddresses) {
        this.raft              = raft;
        this.sm                = sm;
        this.peerHttpAddresses = peerHttpAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "{\"error\":\"Method Not Allowed\"}");
                return;
            }

            // Parse ?from=<rev> (optional)
            Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
            long fromRev = parseLong(q.get("from"), 0L);

            // Leadership check: redirect non-leaders
            if (raft.role() != io.kronos.raft.core.RaftRole.LEADER) {
                redirectToLeader(ex, fromRev);
                return;
            }

            // Confirm leadership via ReadIndex to rule out stale leaders
            try {
                raft.confirmLeadership().get(2, TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                if (e.getCause() instanceof NotLeaderException nle) {
                    redirectToLeader(ex, nle, fromRev);
                } else {
                    KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
                }
                return;
            } catch (TimeoutException e) {
                KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
                return;
            }

            // Register the global listener BEFORE taking the snapshot so we never lose a
            // change that lands between snapshot capture and listener registration.
            LinkedBlockingQueue<WatchEvent> queue = new LinkedBlockingQueue<>(QUEUE_CAPACITY);
            Consumer<WatchEvent> listener = ev -> queue.offer(ev);
            sm.addGlobalListener(listener);

            try {
                // Take a point-in-time snapshot of all keys
                List<String> keys = sm.keys();
                long snapshotRev = raft.lastApplied().value();

                // Start chunked response (body length 0 = chunked transfer)
                ex.getResponseHeaders().set("Content-Type", "application/x-ndjson");
                ex.getResponseHeaders().set("X-Kronos-Snapshot-Rev", String.valueOf(snapshotRev));
                ex.sendResponseHeaders(200, 0);

                try (OutputStream os = ex.getResponseBody()) {
                    Base64.Encoder b64 = Base64.getEncoder();

                    // --- Phase 1: snapshot dump ---
                    for (String key : keys) {
                        long keyRev = sm.keyRevision(key);
                        if (keyRev <= fromRev) {
                            continue; // client already has this key
                        }
                        byte[] value = sm.get(key);
                        if (value == null) {
                            continue; // key was deleted between keys() and get() — skip
                        }
                        String line = "{\"type\":\"snapshot\",\"key\":\""
                            + b64.encodeToString(key.getBytes(StandardCharsets.UTF_8))
                            + "\",\"value\":\""
                            + b64.encodeToString(value)
                            + "\",\"rev\":" + keyRev + "}\n";
                        os.write(line.getBytes(StandardCharsets.UTF_8));
                        os.flush();
                    }

                    // --- Phase 2: continuous change tail ---
                    while (!Thread.currentThread().isInterrupted()) {
                        WatchEvent ev;
                        try {
                            ev = queue.poll(POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                        if (ev == null) {
                            // No event yet — write nothing and loop; next flush will
                            // surface any client disconnect as IOException.
                            continue;
                        }
                        String type  = ev.deleted() ? "del" : "put";
                        String valPart;
                        if (ev.value() != null) {
                            valPart = "\"" + b64.encodeToString(ev.value()) + "\"";
                        } else {
                            valPart = "null";
                        }
                        String line = "{\"type\":\"" + type + "\",\"key\":\""
                            + b64.encodeToString(ev.key().getBytes(StandardCharsets.UTF_8))
                            + "\",\"value\":" + valPart
                            + ",\"rev\":" + ev.rev() + "}\n";
                        os.write(line.getBytes(StandardCharsets.UTF_8));
                        os.flush();
                    }
                } catch (IOException ignored) {
                    // Client disconnected or watchdog closed the exchange — normal termination.
                }
            } finally {
                sm.removeGlobalListener(listener);
            }
        } finally {
            ex.close();
        }
    }

    /** Redirect using a fresh role check when we already know we're not the leader. */
    private void redirectToLeader(HttpExchange ex, long fromRev) throws IOException {
        redirectToLeader(ex, new NotLeaderException(raft.currentLeader()), fromRev);
    }

    private void redirectToLeader(HttpExchange ex, NotLeaderException nle, long fromRev)
            throws IOException {
        NodeId leader = nle.knownLeader();
        if (leader != null) {
            String httpAddr = peerHttpAddresses.get(leader);
            if (httpAddr != null) {
                String location = KeysHandler.toUrl(httpAddr) + "/export"
                    + (fromRev > 0 ? "?from=" + fromRev : "");
                ex.getResponseHeaders().set("Location", location);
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
    }

    private static long parseLong(String raw, long fallback) {
        if (raw == null) {
            return fallback;
        }
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
