package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.server.kv.KvStateMachine;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Items 69 + 157 — Server-Sent Events stream for key changes under a prefix.
 *
 * <p>GET /stream/{prefix}?rev=N&amp;batchMs=M
 *
 * <p>Emits events as {@code text/event-stream}. Supports {@code Last-Event-ID} header
 * for resumption. Batches events when {@code batchMs > 0}. Sends keepalives every 30s.
 * Exits after 60s total or on client disconnect.
 */
final class SseStreamHandler implements HttpHandler {

    private static final String PREFIX        = "/stream/";
    private static final long   MAX_STREAM_MS = 60_000L;
    private static final long   KEEPALIVE_MS  = 30_000L;

    private final KvStateMachine sm;

    SseStreamHandler(KvStateMachine sm) {
        this.sm = sm;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
                return;
            }
            if (HeapGuard.shouldShedLoad()) {
                byte[] body = "{\"error\":\"heap pressure\"}".getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
                ex.sendResponseHeaders(429, body.length);
                try (OutputStream os = ex.getResponseBody()) {
                    os.write(body);
                }
                return;
            }

            String path = ex.getRequestURI().getPath();
            String keyPrefix = path.substring(PREFIX.length());

            Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());

            // Support Last-Event-ID header for resumption
            String lastEventId = ex.getRequestHeaders().getFirst("Last-Event-ID");
            long afterRev = 0L;
            if (lastEventId != null && !lastEventId.isEmpty()) {
                try {
                    afterRev = Long.parseLong(lastEventId);
                } catch (NumberFormatException ignored) { /* use 0 */ }
            }
            if (q.containsKey("rev")) {
                try {
                    afterRev = Long.parseLong(q.get("rev"));
                } catch (NumberFormatException ignored) { /* use current */ }
            }

            long batchMs = 0L;
            if (q.containsKey("batchMs")) {
                try {
                    batchMs = Long.parseLong(q.get("batchMs"));
                } catch (NumberFormatException ignored) { /* no batching */ }
            }

            ex.getResponseHeaders().set("Content-Type", "text/event-stream; charset=utf-8");
            ex.getResponseHeaders().set("Cache-Control", "no-cache");
            ex.getResponseHeaders().set("X-Accel-Buffering", "no");
            ex.sendResponseHeaders(200, 0); // chunked

            try (OutputStream os = ex.getResponseBody()) {
                streamEvents(os, keyPrefix, afterRev, batchMs);
            } catch (IOException ignored) {
                // client disconnected — normal SSE termination
            }
        } finally {
            ex.close();
        }
    }

    private void streamEvents(OutputStream os, String keyPrefix,
                              long initialAfterRev, long batchMs) throws IOException {
        long totalDeadlineMs = System.currentTimeMillis() + MAX_STREAM_MS;
        long lastActivityMs  = System.currentTimeMillis();
        long afterRev        = initialAfterRev;

        while (System.currentTimeMillis() < totalDeadlineMs) {
            long remainingMs = totalDeadlineMs - System.currentTimeMillis();
            if (remainingMs <= 0) {
                break;
            }
            long waitMs = Math.min(remainingMs, 55_000L);

            CompletableFuture<KvStateMachine.WatchEvent> f = sm.watchPrefix(keyPrefix, afterRev);
            if (f == null) {
                // watcher cap exceeded — close the stream
                writeRaw(os, ": watcher-cap-exceeded\n\n");
                break;
            }

            KvStateMachine.WatchEvent firstEv;
            try {
                firstEv = f.get(waitMs, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                sm.unwatchPrefix(keyPrefix, f);
                // Keepalive if we haven't sent anything recently
                if (System.currentTimeMillis() - lastActivityMs >= KEEPALIVE_MS) {
                    writeRaw(os, ": keepalive\n\n");
                    os.flush();
                    lastActivityMs = System.currentTimeMillis();
                }
                continue;
            } catch (ExecutionException e) {
                sm.unwatchPrefix(keyPrefix, f);
                break;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                sm.unwatchPrefix(keyPrefix, f);
                break;
            }

            // We have the first event — optionally batch more within batchMs
            List<KvStateMachine.WatchEvent> events = new ArrayList<>();
            events.add(firstEv);
            afterRev = firstEv.rev();

            if (batchMs > 0) {
                long batchDeadline = System.currentTimeMillis() + batchMs;
                while (System.currentTimeMillis() < batchDeadline) {
                    long left = batchDeadline - System.currentTimeMillis();
                    if (left <= 0) break;
                    CompletableFuture<KvStateMachine.WatchEvent> extra =
                        sm.watchPrefix(keyPrefix, afterRev);
                    if (extra == null) break;
                    KvStateMachine.WatchEvent ev;
                    try {
                        ev = extra.get(left, TimeUnit.MILLISECONDS);
                    } catch (TimeoutException te) {
                        sm.unwatchPrefix(keyPrefix, extra);
                        break;
                    } catch (ExecutionException | InterruptedException ex2) {
                        sm.unwatchPrefix(keyPrefix, extra);
                        if (ex2 instanceof InterruptedException) {
                            Thread.currentThread().interrupt();
                        }
                        break;
                    }
                    events.add(ev);
                    afterRev = ev.rev();
                }
            }

            // Emit the event(s)
            if (events.size() == 1) {
                KvStateMachine.WatchEvent ev = events.get(0);
                String data = eventJson(ev);
                writeRaw(os, "id: " + ev.rev() + "\ndata: " + data + "\n\n");
            } else {
                // Multiple batched events
                StringBuilder sb = new StringBuilder("[");
                for (int i = 0; i < events.size(); i++) {
                    if (i > 0) sb.append(',');
                    sb.append(eventJson(events.get(i)));
                }
                sb.append("]");
                long lastRev = events.get(events.size() - 1).rev();
                writeRaw(os, "id: " + lastRev + "\ndata: " + sb + "\n\n");
            }
            os.flush();
            lastActivityMs = System.currentTimeMillis();
        }
    }

    private static String eventJson(KvStateMachine.WatchEvent ev) {
        String valPart;
        if (ev.value() != null) {
            valPart = "\"" + Base64.getEncoder().encodeToString(ev.value()) + "\"";
        } else {
            valPart = "null";
        }
        return "{\"key\":\"" + KeysHandler.escape(ev.key())
            + "\",\"rev\":" + ev.rev()
            + ",\"deleted\":" + ev.deleted()
            + ",\"value\":" + valPart + "}";
    }

    private static void writeRaw(OutputStream os, String text) throws IOException {
        os.write(text.getBytes(StandardCharsets.UTF_8));
    }
}
