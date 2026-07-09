package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.server.auth.Permission;
import io.kronos.server.auth.RbacManager;
import io.kronos.server.kv.KvStateMachine;
import io.kronos.server.kv.KvStateMachine.WatchEvent;

import java.io.IOException;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Handles {@code GET /watch/{key}} — a long-poll that blocks until the key next
 * changes, then reports the new state. Query parameters:
 *
 * <ul>
 *   <li>{@code rev} — only report changes with a revision greater than this
 *       (default 0, i.e. any change ever; pass the {@code rev} from the previous
 *       response to resume watching without missing or repeating events)</li>
 *   <li>{@code timeoutMs} — how long to wait before giving up (default and max
 *       {@value #MAX_TIMEOUT_MS} ms, safely under the server's request deadline)</li>
 * </ul>
 *
 * <p>On a change: {@code {"key":K,"rev":N,"deleted":bool,"value":"<base64>","levelTriggered":true}}.
 * On timeout: {@code {"key":K,"timeout":true,"rev":N}} with the key's current
 * revision, ready to be passed straight back as {@code rev}.
 *
 * <p><b>Level-triggered semantics (item 22).</b> A watch reports the <em>latest</em>
 * committed state of the key, not every intermediate transition. If a key changes
 * several times between when a watcher registers (or its previous {@code rev} cursor)
 * and when it is served, those intermediate revisions are <em>coalesced</em>: the
 * watcher observes only the final value, at the highest {@code rev}. Watchers therefore
 * always converge to the current state but are not guaranteed to see every value a key
 * held. The {@code "levelTriggered":true} field makes this contract explicit to clients;
 * a client that needs every intermediate event (edge-triggered, replayable history) is
 * the subject of item 70. The next-poll cursor is the returned {@code rev}, so no change
 * <em>after</em> that rev is ever missed — only intermediate ones before it are merged.
 *
 * <p>Revisions are the applied Raft log index (replica-consistent), so a {@code rev}
 * token remains meaningful after failover. Watches observe the local replica, so on a
 * follower they fire when the change replicates there — the natural semantics for a watch.
 *
 * <p><b>Item 158 — Watch ACL enforcement.</b> When an RBAC manager is installed, the
 * handler checks that the caller's token has {@link Permission#READ} on the watched key
 * before registering any watch. The path used for the RBAC check is {@code /keys/{key}},
 * which is the same convention used by {@link KeysHandler} for GET requests, so a single
 * RBAC rule governs both reads and watches on a key prefix. A missing or insufficiently
 * privileged token yields 403 {@code {"error":"forbidden","key":"<key>"}}.
 * When no RBAC manager is installed (open cluster) all watches are allowed as before.
 */
final class WatchHandler implements HttpHandler {

    private static final String PREFIX = "/watch/";

    private static final long MIN_TIMEOUT_MS = 100;
    /** Must stay under HttpApiServer's 15s request watchdog. */
    private static final long MAX_TIMEOUT_MS = 10_000;

    private final KvStateMachine sm;

    /**
     * Item 158 — set by {@link HttpApiServer#setRbacManager} when RBAC is enabled.
     * Volatile so the install is visible to handler threads without synchronisation.
     */
    volatile RbacManager rbacManager;

    WatchHandler(KvStateMachine sm) {
        this.sm = sm;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
                return;
            }
            String key = ex.getRequestURI().getPath().substring(PREFIX.length());
            if (key.isEmpty()) {
                KeysHandler.sendText(ex, 400, "{\"error\":\"key must not be empty\"}");
                return;
            }

            // Item 158 — ACL check: verify the caller has READ permission for this key
            // BEFORE registering any watch so no events can leak to unauthorised callers.
            // The RBAC path uses the /keys/{key} convention so that the same policy rule
            // covers both GET /keys/{key} and GET /watch/{key} without duplicating rules.
            RbacManager rbac = rbacManager;
            if (rbac != null) {
                String authHeader = ex.getRequestHeaders().getFirst("Authorization");
                String token = (authHeader != null && authHeader.startsWith("Bearer "))
                    ? authHeader.substring(7) : null;
                if (token == null || !rbac.authorize(token, Permission.READ, "/keys/" + key)) {
                    KeysHandler.sendJson(ex, 403,
                        "{\"error\":\"forbidden\",\"key\":\""
                        + KeysHandler.escape(key) + "\"}");
                    return;
                }
            }

            Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
            long afterRev   = parseLong(q.get("rev"), 0);
            long timeout    = clamp(parseLong(q.get("timeoutMs"), MAX_TIMEOUT_MS));
            // Item 72 — event type filter: "put", "delete", or null/any
            String eventFilter = q.get("event");
            // Item 156 — debounce window in ms (0–500)
            long debounceMs = Math.max(0, Math.min(parseLong(q.get("debounceMs"), 0), 500));

            // Reject a rev that is ahead of this node's known history: the client
            // holds a token from a past epoch (node restart resets the revision
            // sequence) or from a node with higher apply progress. Parking such a
            // watcher would mean it hangs until timeout on every poll indefinitely.
            long curRev = sm.currentRevision();
            if (afterRev > curRev) {
                KeysHandler.sendJson(ex, 410,
                    "{\"error\":\"rev compacted or from a future epoch\","
                    + "\"currentRev\":" + curRev + "}");
                return;
            }
            // Issue 250: reject a cursor below the snapshot compaction boundary.
            // Writes between the client's cursor and the snapshot index are gone;
            // silently serving a watch from there would miss intermediate mutations.
            long minRev = sm.minRevision();
            if (afterRev > 0 && afterRev < minRev) {
                KeysHandler.sendJson(ex, 410,
                    "{\"error\":\"revision compacted\","
                    + "\"minRev\":" + minRev
                    + ",\"currentRev\":" + curRev + "}");
                return;
            }

            long deadline = System.currentTimeMillis() + timeout;
            WatchEvent matchedEvent = null;
            long lastRev = afterRev;

            // Item 72 — loop until we get an event matching the filter or time out
            while (System.currentTimeMillis() < deadline) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0) {
                    break;
                }
                CompletableFuture<WatchEvent> f = sm.watch(key, lastRev);
                if (f == null) {
                    ex.getResponseHeaders().set("Retry-After", "1");
                    KeysHandler.sendJson(ex, 429, "{\"error\":\"too many concurrent watches\"}");
                    return;
                }
                WatchEvent ev = null;
                try {
                    ev = f.get(remaining, TimeUnit.MILLISECONDS);
                } catch (TimeoutException e) {
                    sm.unwatch(key, f);
                    break; // timed out waiting
                } catch (ExecutionException e) {
                    sm.unwatch(key, f);
                    KeysHandler.sendText(ex, 503, "{\"error\":\"watch failed\"}");
                    return;
                } catch (InterruptedException e) {
                    sm.unwatch(key, f);
                    Thread.currentThread().interrupt();
                    KeysHandler.sendText(ex, 503, "{\"error\":\"watch interrupted\"}");
                    return;
                } finally {
                    sm.unwatch(key, f);
                }

                if (ev == null) {
                    break;
                }

                lastRev = ev.rev();

                // Item 72 — check filter
                if (!matchesFilter(ev, eventFilter)) {
                    // Event doesn't match filter — re-register from the new revision
                    continue;
                }

                // Item 156 — debounce: wait for debounceMs to see if more events arrive
                if (debounceMs > 0) {
                    ev = debounce(key, ev, debounceMs, deadline);
                }

                matchedEvent = ev;
                break;
            }

            if (matchedEvent != null) {
                KeysHandler.sendJson(ex, 200, eventJson(matchedEvent));
            } else {
                // Timeout — return afterRev (the client's cursor), NOT the current keyRevision.
                KeysHandler.sendJson(ex, 200,
                    "{\"key\":\"" + KeysHandler.escape(key)
                    + "\",\"timeout\":true,\"rev\":" + afterRev + "}");
            }
        } finally {
            ex.close();
        }
    }

    /**
     * Item 72 — Returns true when the event matches the requested filter.
     * null/any means always match; "put" means non-deleted; "delete" means deleted.
     */
    private static boolean matchesFilter(WatchEvent ev, String filter) {
        if (filter == null || "any".equals(filter)) {
            return true;
        }
        if ("put".equals(filter)) {
            return !ev.deleted();
        }
        if ("delete".equals(filter)) {
            return ev.deleted();
        }
        return true; // unknown filter — allow all
    }

    /**
     * Item 156 — Debounce: wait up to {@code debounceMs} for another event on the
     * same key. Returns the most recent event seen before the debounce window expires
     * or the overall deadline passes (whichever comes first).
     */
    private WatchEvent debounce(String key, WatchEvent latest, long debounceMs, long deadline) {
        long debounceDeadline = Math.min(
            System.currentTimeMillis() + debounceMs, deadline);
        WatchEvent current = latest;
        while (System.currentTimeMillis() < debounceDeadline) {
            long remaining = debounceDeadline - System.currentTimeMillis();
            if (remaining <= 0) {
                break;
            }
            CompletableFuture<WatchEvent> f = sm.watch(key, current.rev());
            if (f == null) {
                break; // cap exceeded — return what we have
            }
            try {
                WatchEvent next = f.get(remaining, TimeUnit.MILLISECONDS);
                current = next;
            } catch (TimeoutException e) {
                sm.unwatch(key, f);
                break; // debounce window expired — return the latest event we got
            } catch (ExecutionException | InterruptedException e) {
                sm.unwatch(key, f);
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                break;
            } finally {
                sm.unwatch(key, f);
            }
        }
        return current;
    }

    private String eventJson(WatchEvent ev) {
        StringBuilder sb = new StringBuilder(128);
        sb.append("{\"key\":\"").append(KeysHandler.escape(ev.key())).append('"');
        sb.append(",\"rev\":").append(ev.rev());
        sb.append(",\"deleted\":").append(ev.deleted());
        byte[] value = ev.value();
        sb.append(",\"value\":").append(value == null
            ? "null"
            : "\"" + Base64.getEncoder().encodeToString(value) + "\"");
        long curKeyRev = sm.keyRevision(ev.key());
        boolean levelTriggered = (ev.rev() == curKeyRev);
        sb.append(",\"levelTriggered\":").append(levelTriggered);
        sb.append('}');
        return sb.toString();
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

    private static long clamp(long timeoutMs) {
        return Math.max(MIN_TIMEOUT_MS, Math.min(timeoutMs, MAX_TIMEOUT_MS));
    }
}
