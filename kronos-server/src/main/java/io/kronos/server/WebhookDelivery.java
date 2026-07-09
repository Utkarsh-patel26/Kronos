package io.kronos.server;

import io.kronos.common.log.KronosLogger;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.server.kv.KvStateMachine;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CompletableFuture;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Item 71 — Background webhook delivery thread. Polls registered hooks from the
 * KV store every 5 seconds and delivers change events to configured URLs.
 * Deliveries are only attempted when this node is the leader.
 */
public final class WebhookDelivery {

    private static final KronosLogger log = KronosLogger.forClass(WebhookDelivery.class);
    private static final String HOOKS_PREFIX = "sys/hooks/";
    // Lazy-initialized so a missing jlink module doesn't cause ExceptionInInitializerError
    // at class-load time and crash the node before the HTTP server is even started.
    private static volatile HttpClient httpClient;

    private static HttpClient httpClient() {
        if (httpClient == null) {
            synchronized (WebhookDelivery.class) {
                if (httpClient == null) {
                    httpClient = HttpClient.newBuilder()
                        .connectTimeout(Duration.ofSeconds(5))
                        .build();
                }
            }
        }
        return httpClient;
    }

    private final RaftNode       raft;
    private final KvStateMachine sm;

    /** prefix → last known revision we've watched. */
    private final Map<String, Long> hookRevs = new ConcurrentHashMap<>();
    /** prefix → pending watch future. */
    private final Map<String, CompletableFuture<KvStateMachine.WatchEvent>> pendingWatches =
        new ConcurrentHashMap<>();

    public WebhookDelivery(RaftNode raft, KvStateMachine sm) {
        this.raft = raft;
        this.sm   = sm;
    }

    /** Starts the delivery daemon thread. */
    public void start() {
        Thread t = new Thread(this::run, "webhook-delivery");
        t.setDaemon(true);
        t.start();
    }

    private void run() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                Thread.sleep(5_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            try {
                if (raft.role() == RaftRole.LEADER) {
                    scanAndDeliver();
                }
            } catch (Exception e) {
                log.warn("webhook delivery scan error: %s", e.getMessage());
            }
        }
    }

    private void scanAndDeliver() {
        List<String> hookKeys = sm.keys(HOOKS_PREFIX, null, 200);
        for (String k : hookKeys) {
            byte[] val = sm.get(k);
            if (val == null) continue;
            String json   = new String(val, StandardCharsets.UTF_8);
            String prefix = extractField(json, "prefix");
            String url    = extractField(json, "url");
            String secret = extractField(json, "secret");
            if (url == null || url.isEmpty()) continue;
            if (prefix == null) prefix = "";

            // Check if the pending watch for this prefix has fired
            CompletableFuture<KvStateMachine.WatchEvent> pending = pendingWatches.get(prefix);
            if (pending != null && pending.isDone()) {
                pendingWatches.remove(prefix);
                KvStateMachine.WatchEvent ev;
                try {
                    ev = pending.get();
                } catch (Exception e) {
                    log.warn("webhook watch future error: %s", e.getMessage());
                    ev = null;
                }
                if (ev != null) {
                    hookRevs.put(prefix, ev.rev());
                    deliverEvent(ev, url, secret);
                }
            }
            // Register a new watch if not already watching
            if (!pendingWatches.containsKey(prefix)) {
                long afterRev = hookRevs.getOrDefault(prefix, 0L);
                CompletableFuture<KvStateMachine.WatchEvent> f = sm.watchPrefix(prefix, afterRev);
                if (f != null) {
                    pendingWatches.put(prefix, f);
                }
            }
        }
    }

    private void deliverEvent(KvStateMachine.WatchEvent ev, String url, String secret) {
        String valPart = ev.value() != null
            ? "\"" + Base64.getEncoder().encodeToString(ev.value()) + "\""
            : "null";
        String body = "{\"key\":\"" + escJson(ev.key())
            + "\",\"rev\":" + ev.rev()
            + ",\"deleted\":" + ev.deleted()
            + ",\"value\":" + valPart + "}";

        byte[] bodyBytes = body.getBytes(StandardCharsets.UTF_8);
        String sig = computeHmac(bodyBytes, secret);

        sendWithRetry(url, bodyBytes, sig, 2);
    }

    private void sendWithRetry(String url, byte[] body, String sig, int retriesLeft) {
        try {
            HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("X-Kronos-Signature", "sha256=" + sig)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();
            HttpResponse<Void> resp = httpClient().send(req, HttpResponse.BodyHandlers.discarding());
            if (resp.statusCode() >= 400) {
                log.warn("webhook delivery to %s returned %d", url, resp.statusCode());
                if (retriesLeft > 1) {
                    Thread.sleep(1_000L);
                    sendWithRetry(url, body, sig, retriesLeft - 1);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.warn("webhook delivery to %s failed: %s", url, e.getMessage());
            if (retriesLeft > 1) {
                try {
                    Thread.sleep(1_000L);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
                sendWithRetry(url, body, sig, retriesLeft - 1);
            }
        }
    }

    private static String computeHmac(byte[] data, String secret) {
        if (secret == null || secret.isEmpty()) {
            return "";
        }
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] digest = mac.doFinal(data);
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            log.warn("HMAC computation failed: %s", e.getMessage());
            return "";
        }
    }

    /** Minimal JSON string field extractor. */
    static String extractField(String json, String field) {
        String search = "\"" + field + "\"";
        int idx = json.indexOf(search);
        if (idx < 0) return null;
        int colon = json.indexOf(':', idx + search.length());
        if (colon < 0) return null;
        int q = json.indexOf('"', colon + 1);
        if (q < 0) return null;
        int end = q + 1;
        StringBuilder sb = new StringBuilder();
        while (end < json.length()) {
            char c = json.charAt(end);
            if (c == '"') break;
            if (c == '\\' && end + 1 < json.length()) {
                sb.append(json.charAt(end + 1));
                end += 2;
            } else {
                sb.append(c);
                end++;
            }
        }
        return sb.toString();
    }

    private static String escJson(String s) {
        if (s == null) return "";
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '"')       { sb.append("\\\""); }
            else if (c == '\\') { sb.append("\\\\"); }
            else if (c < 0x20)  { sb.append(String.format("\\u%04x", (int) c)); }
            else                { sb.append(c); }
        }
        return sb.toString();
    }
}
