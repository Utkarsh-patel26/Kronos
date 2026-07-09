package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.kv.KvStateMachine;

import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Handles {@code GET /keys} — a linearizable listing of the stored keys.
 *
 * <p>Supports optional query parameters:
 * <ul>
 *   <li>{@code prefix} — only keys starting with this (URL-encoded) prefix</li>
 *   <li>{@code limit}  — cap the number of keys returned (default 1000, max 10000)</li>
 *   <li>{@code start}  — pagination cursor (item 146): resume the listing strictly after
 *       this key. Pass back the {@code next} value from the previous truncated response
 *       to fetch the following page.</li>
 * </ul>
 * When the page is truncated the response carries a {@code "next"} cursor (the last key
 * emitted); the listing is complete when {@code truncated} is false and {@code next} is absent.
 * Like a linearizable GET, this first confirms leadership and redirects otherwise.
 */
final class KeyListHandler implements HttpHandler {

    private static final int DEFAULT_LIMIT = 1000;
    private static final int MAX_LIMIT     = 10_000;

    private final RaftNode       raft;
    private final KvStateMachine sm;
    private final KeysHandler    keysHandler;

    KeyListHandler(RaftNode raft, KvStateMachine sm) {
        this.raft        = raft;
        this.sm          = sm;
        // Minimal KeysHandler for range-delete delegation (item 142)
        this.keysHandler = new KeysHandler(raft, sm, java.util.Map.of());
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            // Only the exact "/keys" path; single-key ops live under the "/keys/" context.
            if (!"/keys".equals(ex.getRequestURI().getPath())) {
                KeysHandler.sendText(ex, 404, "{\"error\":\"not found\"}");
                return;
            }
            // Item 142 — range delete: delegate to KeysHandler helper
            if ("DELETE".equals(ex.getRequestMethod())) {
                keysHandler.handleRangeDelete(ex);
                return;
            }
            if (!"GET".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
                return;
            }

            Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
            String prefix = q.getOrDefault("prefix", "");
            String start  = q.getOrDefault("start", "");
            String dir    = q.get("dir");     // item 57 — directory listing
            int limit = clampLimit(q.get("limit"));
            boolean stale = "stale".equals(q.get("consistency"));

            // Item 145 — read-your-writes min-index
            String minIdxStr = q.get("min-index");
            if (minIdxStr != null) {
                try {
                    long minIndex = Long.parseLong(minIdxStr);
                    int maxIter = 500;
                    boolean reached = false;
                    for (int iter = 0; iter < maxIter; iter++) {
                        if (raft.lastApplied().value() >= minIndex) {
                            reached = true;
                            break;
                        }
                        try { Thread.sleep(10); } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
                            return;
                        }
                    }
                    if (!reached) {
                        long cur = raft.lastApplied().value();
                        KeysHandler.sendJson(ex, 503,
                            "{\"error\":\"index not yet applied\",\"required\":" + minIndex
                            + ",\"current\":" + cur + "}");
                        return;
                    }
                } catch (NumberFormatException e) {
                    KeysHandler.sendText(ex, 400, "{\"error\":\"min-index must be a number\"}");
                    return;
                }
            }

            if (stale) {
                // Serve the local view without confirming leadership — any node can answer.
                ex.getResponseHeaders().set("X-Kronos-Consistency", "stale");
            } else {
                try {
                    raft.confirmLeadership().get(2, SECONDS);
                } catch (ExecutionException e) {
                    if (e.getCause() instanceof NotLeaderException) {
                        // No Location can be offered for a listing — a 307 without one
                        // is unfollowable, so answer 503 + Retry-After instead.
                        ex.getResponseHeaders().set("Retry-After", "1");
                        KeysHandler.sendText(ex, 503, "{\"error\":\"not leader\"}");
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
            }

            // Item 57 — directory listing: ?dir=prefix/ returns immediate children only
            if (dir != null) {
                handleDirListing(ex, dir);
                return;
            }

            // Item 48 — MVCC time-travel listing: ?at=<logIndex>
            String atParam = q.get("at");
            if (atParam != null) {
                handleAtRevision(ex, prefix, start, limit, atParam);
                return;
            }

            // Range scan over the sorted store — fetch limit+1 keys so truncation is
            // detected without copying or sorting the whole keyspace. Resumes strictly
            // after the `start` cursor when one is supplied (item 146).
            var page = sm.keys(prefix, start, limit + 1);
            boolean truncated = page.size() > limit;
            int n = truncated ? limit : page.size();

            StringBuilder sb = new StringBuilder(256);
            sb.append("{\"keys\":[");
            for (int i = 0; i < n; i++) {
                if (i > 0) {
                    sb.append(',');
                }
                sb.append('"').append(KeysHandler.escape(page.get(i))).append('"');
            }
            sb.append("],\"count\":").append(n)
              .append(",\"truncated\":").append(truncated);
            // When truncated, the last emitted key is the cursor for the next page.
            if (truncated && n > 0) {
                sb.append(",\"next\":\"").append(KeysHandler.escape(page.get(n - 1))).append('"');
            }
            sb.append('}');
            KeysHandler.sendJson(ex, 200, sb.toString());
        } finally {
            ex.close();
        }
    }

    /** Item 48 — list keys as they existed at a historical log index. */
    private void handleAtRevision(HttpExchange ex, String prefix, String startAfter,
                                   int limit, String atParam) throws IOException {
        long logIndex;
        try {
            logIndex = Long.parseLong(atParam.trim());
            if (logIndex < 0) {
                throw new NumberFormatException("negative");
            }
        } catch (NumberFormatException e) {
            KeysHandler.sendJson(ex, 400, "{\"error\":\"invalid 'at' parameter\"}");
            return;
        }
        long minRev = sm.getMvccMinRevision();
        if (logIndex < minRev) {
            KeysHandler.sendJson(ex, 410,
                "{\"error\":\"revision compacted\",\"minRevision\":" + minRev + "}");
            return;
        }
        List<String> page = sm.keysAtRevision(prefix, startAfter, limit + 1, logIndex);
        boolean truncated = page.size() > limit;
        int n = truncated ? limit : page.size();
        StringBuilder sb = new StringBuilder(256);
        sb.append("{\"keys\":[");
        for (int i = 0; i < n; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append('"').append(KeysHandler.escape(page.get(i))).append('"');
        }
        sb.append("],\"count\":").append(n)
          .append(",\"truncated\":").append(truncated)
          .append(",\"at\":").append(logIndex);
        if (truncated && n > 0) {
            sb.append(",\"next\":\"").append(KeysHandler.escape(page.get(n - 1))).append('"');
        }
        sb.append('}');
        KeysHandler.sendJson(ex, 200, sb.toString());
    }

    /**
     * Item 57 — directory-style listing. Returns immediate children of {@code dir}:
     * <ul>
     *   <li>"files": keys that start with {@code dir} and whose remainder has no {@code /}</li>
     *   <li>"dirs": unique next-level path components (the part up to and including the
     *       first {@code /} after the prefix), e.g. keys {@code app/v1/cfg} and
     *       {@code app/v1/data} both contribute {@code "v1/"} under prefix {@code "app/"}</li>
     * </ul>
     */
    private void handleDirListing(HttpExchange ex, String dir) throws IOException {
        // Fetch all keys under the dir prefix (bounded to avoid huge allocations)
        List<String> all = sm.keys(dir, null, MAX_LIMIT);

        List<String> files = new java.util.ArrayList<>();
        Set<String>  dirs  = new LinkedHashSet<>();
        for (String key : all) {
            if (!key.startsWith(dir)) {
                break; // sorted — past the prefix
            }
            String rest = key.substring(dir.length());
            int slash = rest.indexOf('/');
            if (slash < 0) {
                // No slash after the prefix → direct file
                files.add(key);
            } else {
                // Has a slash → the next path component is a sub-directory
                dirs.add(dir + rest.substring(0, slash + 1));
            }
        }

        StringBuilder sb = new StringBuilder(256);
        sb.append("{\"dir\":\"").append(KeysHandler.escape(dir)).append('"');
        sb.append(",\"files\":[");
        for (int i = 0; i < files.size(); i++) {
            if (i > 0) sb.append(',');
            sb.append('"').append(KeysHandler.escape(files.get(i))).append('"');
        }
        sb.append("],\"dirs\":[");
        boolean first = true;
        for (String d : dirs) {
            if (!first) sb.append(',');
            first = false;
            sb.append('"').append(KeysHandler.escape(d)).append('"');
        }
        sb.append("]}");
        KeysHandler.sendJson(ex, 200, sb.toString());
    }

    private static int clampLimit(String raw) {
        if (raw == null) {
            return DEFAULT_LIMIT;
        }
        try {
            int v = Integer.parseInt(raw.trim());
            if (v <= 0) {
                return DEFAULT_LIMIT;
            }
            return Math.min(v, MAX_LIMIT);
        } catch (NumberFormatException e) {
            return DEFAULT_LIMIT;
        }
    }
}
