package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.server.kv.KvStateMachine;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Handles {@code GET /watch?prefix=foo/&rev=N&timeoutMs=M} — a long-poll that
 * fires when ANY key under the given prefix changes.
 *
 * <p>Because {@link KvStateMachine} exposes per-key watches, this handler
 * polls the global revision and prefix key-set every 200 ms rather than
 * registering individual per-key futures. The tradeoff is that the handler
 * wakes periodically instead of being push-driven, but correctness is
 * maintained: no change can be missed because we always compare against the
 * supplied {@code rev} cursor.
 *
 * <p>Level-triggered semantics: the response reflects the key's state at the
 * time the event is detected, not necessarily the exact intermediate revision.
 */
final class PrefixWatchHandler implements HttpHandler {

    private static final long MIN_TIMEOUT_MS  =   100L;
    private static final long MAX_TIMEOUT_MS  = 10_000L;
    private static final long POLL_INTERVAL_MS =   200L;

    private final KvStateMachine sm;

    PrefixWatchHandler(KvStateMachine sm) {
        this.sm = sm;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
                return;
            }

            Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
            String prefix = q.getOrDefault("prefix", "");
            if (prefix.isEmpty()) {
                KeysHandler.sendText(ex, 400, "{\"error\":\"prefix parameter is required\"}");
                return;
            }

            long afterRev;
            try {
                afterRev = Long.parseLong(q.getOrDefault("rev", "0"));
            } catch (NumberFormatException e) {
                afterRev = 0L;
            }

            long timeoutMs;
            try {
                timeoutMs = Long.parseLong(q.getOrDefault("timeoutMs", "5000"));
            } catch (NumberFormatException e) {
                timeoutMs = 5_000L;
            }
            timeoutMs = Math.max(MIN_TIMEOUT_MS, Math.min(MAX_TIMEOUT_MS, timeoutMs));

            long deadline = System.currentTimeMillis() + timeoutMs;

            KvStateMachine.WatchEvent ev = sm.earliestPrefixEventAfter(prefix, afterRev);
            if (ev != null) {
                respondEvent(ex, ev);
                return;
            }

            // Poll every POLL_INTERVAL_MS until we find a change or hit the deadline.
            while (System.currentTimeMillis() < deadline) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0) {
                    break;
                }
                long sleep = Math.min(POLL_INTERVAL_MS, remaining);
                CompletableFuture<Void> delay = new CompletableFuture<>();
                delay.completeOnTimeout(null, sleep, TimeUnit.MILLISECONDS);
                try {
                    delay.get();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (java.util.concurrent.ExecutionException ee) {
                    break;
                }

                // Re-check after the sleep
                ev = sm.earliestPrefixEventAfter(prefix, afterRev);
                if (ev != null) {
                    respondEvent(ex, ev);
                    return;
                }
            }

            // Timeout — return current revision as the next poll cursor
            long currentRev = sm.currentRevision();
            KeysHandler.sendJson(ex, 200,
                "{\"prefix\":\"" + KeysHandler.escape(prefix) + "\""
                + ",\"timeout\":true"
                + ",\"rev\":" + currentRev
                + "}");
        } finally {
            ex.close();
        }
    }

    private void respondEvent(HttpExchange ex, KvStateMachine.WatchEvent ev)
        throws IOException {
        String b64 = ev.value() != null
            ? java.util.Base64.getEncoder().encodeToString(ev.value())
            : null;
        StringBuilder sb = new StringBuilder();
        sb.append("{\"key\":\"").append(KeysHandler.escape(ev.key())).append('"');
        sb.append(",\"rev\":").append(ev.rev());
        sb.append(",\"deleted\":").append(ev.deleted());
        if (b64 != null) {
            sb.append(",\"value\":\"").append(b64).append('"');
        } else {
            sb.append(",\"value\":null");
        }
        long curKeyRev = sm.keyRevision(ev.key());
        boolean levelTriggered = (ev.rev() == curKeyRev);
        sb.append(",\"levelTriggered\":").append(levelTriggered).append("}");
        KeysHandler.sendJson(ex, 200, sb.toString());
    }
}
