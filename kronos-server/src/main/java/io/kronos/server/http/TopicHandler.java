package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.NotLeaderException;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;
import io.kronos.server.kv.KvStateMachine.PublishEvent;

import java.io.IOException;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Handles lightweight pub/sub topic endpoints (item 153).
 *
 * <pre>
 * POST /topics/{topic}/publish  — publish a message (leader only; 307 on follower)
 * GET  /topics/{topic}/subscribe?timeoutMs=N — long-poll subscribe (any replica)
 * </pre>
 *
 * <h3>Publish</h3>
 * The raw request body (up to 1 MiB) is the message. The command is appended to
 * the Raft log so all replicas receive messages in the same order. On commit, every
 * replica delivers the message to its local active subscriber queues. The message is
 * never written to the KV store — it is ephemeral.
 *
 * <p>Success: {@code {"status":"published","rev":<index>}}.
 * Non-leader nodes answer 307 with a {@code Location} header to the leader's
 * {@code /topics/{topic}/publish} endpoint when the leader's HTTP address is known.
 *
 * <h3>Subscribe</h3>
 * The endpoint long-polls for the next message on the topic. Both leaders and
 * followers serve subscribe requests — the fan-out happens on apply, so every
 * replica that commits the publish entry delivers it locally. A subscriber that is
 * not connected when a message is applied misses that message (fire-and-forget
 * delivery, no message persistence).
 *
 * <p>Got message: {@code {"topic","rev","message":"<base64>"}}.
 * Timeout:        {@code {"topic","timeout":true}}.
 * The {@code timeoutMs} parameter is clamped to [{@value #MIN_TIMEOUT_MS},
 * {@value #MAX_TIMEOUT_MS}] ms (same as the watch handler, safely under the
 * server's 15-second request watchdog).
 */
final class TopicHandler implements HttpHandler {

    private static final String PREFIX          = "/topics/";
    private static final String PUBLISH_SUFFIX  = "/publish";
    private static final String SUBSCRIBE_SUFFIX = "/subscribe";

    /** Maximum request body for a publish call. */
    private static final int MAX_BODY_BYTES = 1024 * 1024; // 1 MiB

    private static final long MIN_TIMEOUT_MS = 100;
    /** Must stay under HttpApiServer's 15 s request watchdog. */
    private static final long MAX_TIMEOUT_MS = 10_000;

    /** Capacity of each subscriber's in-process queue. */
    private static final int QUEUE_CAPACITY = 64;

    private final RaftNode raft;
    private final KvStateMachine sm;
    private final Map<NodeId, String> peerHttpAddresses;

    TopicHandler(RaftNode raft, KvStateMachine sm,
                 Map<NodeId, String> peerHttpAddresses) {
        this.raft               = raft;
        this.sm                 = sm;
        this.peerHttpAddresses  = peerHttpAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            String path = ex.getRequestURI().getPath();
            if (!path.startsWith(PREFIX)) {
                KeysHandler.sendText(ex, 404, "{\"error\":\"not found\"}");
                return;
            }
            String tail = path.substring(PREFIX.length()); // e.g. "events/publish"

            if (tail.endsWith(PUBLISH_SUFFIX)) {
                String topic = tail.substring(0, tail.length() - PUBLISH_SUFFIX.length());
                if (topic.isEmpty()) {
                    KeysHandler.sendText(ex, 400, "{\"error\":\"topic must not be empty\"}");
                    return;
                }
                handlePublish(ex, topic);
            } else if (tail.endsWith(SUBSCRIBE_SUFFIX)) {
                String topic = tail.substring(0, tail.length() - SUBSCRIBE_SUFFIX.length());
                if (topic.isEmpty()) {
                    KeysHandler.sendText(ex, 400, "{\"error\":\"topic must not be empty\"}");
                    return;
                }
                handleSubscribe(ex, topic);
            } else {
                KeysHandler.sendText(ex, 404,
                    "{\"error\":\"use POST /topics/{topic}/publish or "
                    + "GET /topics/{topic}/subscribe\"}");
            }
        } finally {
            ex.close();
        }
    }

    // -----------------------------------------------------------------------
    // Publish
    // -----------------------------------------------------------------------

    private void handlePublish(HttpExchange ex, String topic) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) {
            KeysHandler.sendText(ex, 405, "Method Not Allowed");
            return;
        }

        // Pre-read role check — avoid buffering 1 MiB only to discard it.
        if (raft.role() != io.kronos.raft.core.RaftRole.LEADER) {
            NodeId leader = raft.currentLeader();
            if (leader != null) {
                String httpAddr = peerHttpAddresses.get(leader);
                if (httpAddr != null) {
                    ex.getResponseHeaders().set("Location",
                        KeysHandler.toUrl(httpAddr) + "/topics/"
                        + urlEncode(topic) + "/publish");
                    KeysHandler.sendJson(ex, 307,
                        "{\"error\":\"not leader\",\"leader\":\""
                        + KeysHandler.escape(leader.value()) + "\"}");
                    return;
                }
            }
            // Leader unknown — let appendCommand fail authoritatively.
        }

        byte[] body = ex.getRequestBody().readNBytes(MAX_BODY_BYTES + 1);
        if (body.length > MAX_BODY_BYTES) {
            KeysHandler.sendText(ex, 413, "{\"error\":\"message body too large (max 1 MiB)\"}");
            return;
        }

        byte[] command = CommandEncoder.encodeTopicPublish(topic, body);

        try {
            LogIndex idx = raft.appendCommand(command).get(5, SECONDS);
            KeysHandler.sendJson(ex, 200,
                "{\"status\":\"published\",\"rev\":" + idx.value() + "}");
        } catch (ExecutionException e) {
            redirectOrFail(ex, e.getCause(), topic);
        } catch (TimeoutException e) {
            KeysHandler.sendJson(ex, 202,
                "{\"status\":\"pending\","
                + "\"message\":\"commit in progress — message may still be delivered\"}");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
        }
    }

    private void redirectOrFail(HttpExchange ex, Throwable cause, String topic)
            throws IOException {
        if (cause instanceof NotLeaderException nle) {
            NodeId leader = nle.knownLeader();
            if (leader != null) {
                String httpAddr = peerHttpAddresses.get(leader);
                if (httpAddr != null) {
                    ex.getResponseHeaders().set("Location",
                        KeysHandler.toUrl(httpAddr) + "/topics/"
                        + urlEncode(topic) + "/publish");
                    KeysHandler.sendJson(ex, 307,
                        "{\"error\":\"not leader\",\"leader\":\""
                        + KeysHandler.escape(leader.value()) + "\"}");
                    return;
                }
                KeysHandler.sendJson(ex, 307,
                    "{\"error\":\"not leader\",\"leader\":\""
                    + KeysHandler.escape(leader.value()) + "\"}");
                return;
            }
        }
        KeysHandler.sendText(ex, 503, "{\"error\":\"cluster unavailable\"}");
    }

    // -----------------------------------------------------------------------
    // Subscribe (long-poll)
    // -----------------------------------------------------------------------

    private void handleSubscribe(HttpExchange ex, String topic) throws IOException {
        if (!"GET".equals(ex.getRequestMethod())) {
            KeysHandler.sendText(ex, 405, "Method Not Allowed");
            return;
        }

        Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
        long timeout = clamp(parseLong(q.get("timeoutMs"), MAX_TIMEOUT_MS));

        LinkedBlockingQueue<PublishEvent> queue = new LinkedBlockingQueue<>(QUEUE_CAPACITY);
        sm.addTopicSubscriber(topic, queue);
        try {
            PublishEvent event = queue.poll(timeout, TimeUnit.MILLISECONDS);
            if (event != null) {
                KeysHandler.sendJson(ex, 200, eventJson(event));
            } else {
                KeysHandler.sendJson(ex, 200,
                    "{\"topic\":\"" + KeysHandler.escape(topic)
                    + "\",\"timeout\":true}");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            KeysHandler.sendText(ex, 503, "{\"error\":\"subscribe interrupted\"}");
        } finally {
            sm.removeTopicSubscriber(topic, queue);
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private static String eventJson(PublishEvent ev) {
        return "{\"topic\":\"" + KeysHandler.escape(ev.topic())
            + "\",\"rev\":" + ev.rev()
            + ",\"message\":\"" + Base64.getEncoder().encodeToString(ev.message()) + "\"}";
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

    private static String urlEncode(String s) {
        try {
            return java.net.URLEncoder.encode(s, java.nio.charset.StandardCharsets.UTF_8);
        } catch (Exception e) {
            return s;
        }
    }
}
