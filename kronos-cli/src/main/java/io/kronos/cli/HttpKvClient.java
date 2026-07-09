package io.kronos.cli;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;

/**
 * Minimal HTTP client for the Kronos key-value API, built entirely on the JDK
 * {@link java.net.http.HttpClient} (no external dependencies).
 *
 * <p>It can be pointed at <em>any</em> node in the cluster: a write addressed to
 * a follower is answered with an HTTP 307 and a {@code Location} header pointing
 * at the current leader, and this client follows that redirect transparently —
 * preserving the original method and body, which the JDK's built-in redirect
 * handling does not do for non-GET requests.
 *
 * <p><b>Multi-endpoint failover (item 36).</b> The client is configured with one or
 * more comma-separated base URLs. Each request is tried against the endpoints in
 * order; if an endpoint cannot be reached (connection refused, host unknown, connect
 * timeout — i.e. the node is down) the next endpoint is tried, so the CLI keeps working
 * as long as any node is up. A real HTTP response (including a leader 307 redirect or an
 * error status) ends the failover loop — only transport-level failures roll over.
 */
final class HttpKvClient {

    /** Cap on leader-redirect hops, so a redirect loop cannot hang the CLI. */
    private static final int MAX_REDIRECTS = 5;

    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(10);

    private static final int HTTP_TEMPORARY_REDIRECT = 307;

    private static final String GET = "GET";

    private final List<String> baseUrls;
    private final HttpClient   http;

    HttpKvClient(String baseUrl) {
        this(List.of(baseUrl));
    }

    HttpKvClient(List<String> baseUrls) {
        if (baseUrls == null || baseUrls.isEmpty()) {
            throw new IllegalArgumentException("at least one endpoint required");
        }
        List<String> cleaned = new java.util.ArrayList<>(baseUrls.size());
        for (String b : baseUrls) {
            cleaned.add(stripTrailingSlash(b));
        }
        this.baseUrls = List.copyOf(cleaned);
        this.http = HttpClient.newBuilder()
            .connectTimeout(CONNECT_TIMEOUT)
            // We follow 307s ourselves below so the method and body survive the hop.
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
    }

    Response put(String key, byte[] value) throws IOException, InterruptedException {
        return send("PUT", keyUrl(key), value);
    }

    Response get(String key) throws IOException, InterruptedException {
        return get(key, false);
    }

    /** GET a key; with {@code stale=true} the node serves its local copy without
     *  confirming leadership — works against followers, may be slightly out of date. */
    Response get(String key, boolean stale) throws IOException, InterruptedException {
        return send(GET, keyUrl(key) + (stale ? "?consistency=stale" : ""), null);
    }

    Response delete(String key) throws IOException, InterruptedException {
        return send("DELETE", keyUrl(key), null);
    }

    Response cas(String key, byte[] expected, byte[] newValue)
            throws IOException, InterruptedException {
        String json = "{\"expected\":\"" + b64(expected)
            + "\",\"value\":\"" + b64(newValue) + "\"}";
        return send("POST", keyUrl(key) + "/cas", json.getBytes(StandardCharsets.UTF_8));
    }

    Response list(String prefix) throws IOException, InterruptedException {
        return list(prefix, false);
    }

    Response list(String prefix, boolean stale) throws IOException, InterruptedException {
        StringBuilder path = new StringBuilder("/keys");
        char sep = '?';
        if (prefix != null && !prefix.isEmpty()) {
            path.append(sep).append("prefix=").append(URLEncoder.encode(prefix, StandardCharsets.UTF_8));
            sep = '&';
        }
        if (stale) {
            path.append(sep).append("consistency=stale");
        }
        return send(GET, path.toString(), null);
    }

    /**
     * POST an atomic multi-op batch. Each element of {@code lines} is one already
     * base64-encoded operation line (`put <b64key> <b64value>` or `del <b64key>`);
     * the server commits them all as a single Raft log entry.
     */
    Response batch(List<String> lines) throws IOException, InterruptedException {
        String body = String.join("\n", lines);
        return send("POST", "/batch", body.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Long-poll for the next change to {@code key} with a revision greater than
     * {@code afterRev}. Blocks server-side up to {@code timeoutMs} (the HTTP request
     * timeout is stretched to cover the poll), then answers either a change event or
     * {@code {"timeout":true,...}}.
     */
    Response watch(String key, long afterRev, long timeoutMs)
            throws IOException, InterruptedException {
        String path = keyPath("/watch/", key) + "?rev=" + afterRev + "&timeoutMs=" + timeoutMs;
        return send(GET, path, null, Duration.ofMillis(timeoutMs).plusSeconds(5));
    }

    Response cluster() throws IOException, InterruptedException {
        return send(GET, "/cluster", null);
    }

    Response health() throws IOException, InterruptedException {
        return send(GET, "/health", null);
    }

    // -----------------------------------------------------------------------

    private Response send(String method, String path, byte[] body)
            throws IOException, InterruptedException {
        return send(method, path, body, REQUEST_TIMEOUT);
    }

    /**
     * Send {@code method path} against each configured endpoint in turn, rolling over
     * to the next endpoint only on a transport failure (the node is unreachable). A real
     * HTTP response — including a leader 307 redirect, which is followed against its
     * absolute Location — ends the loop.
     */
    private Response send(String method, String path, byte[] body, Duration timeout)
            throws IOException, InterruptedException {
        IOException lastFailure = null;
        for (String base : baseUrls) {
            try {
                return sendToEndpoint(method, base + path, body, timeout);
            } catch (IOException e) {
                // Transport-level failure (connection refused, unknown host, connect/
                // request timeout): this node is unreachable — try the next endpoint.
                lastFailure = e;
            }
        }
        throw lastFailure != null
            ? new IOException("all " + baseUrls.size() + " endpoint(s) unreachable; last: "
                + lastFailure.getMessage(), lastFailure)
            : new IOException("no endpoints configured");
    }

    private Response sendToEndpoint(String method, String url, byte[] body, Duration timeout)
            throws IOException, InterruptedException {
        String target = url;
        for (int hop = 0; hop <= MAX_REDIRECTS; hop++) {
            HttpRequest.BodyPublisher publisher = body == null
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofByteArray(body);

            HttpRequest req = HttpRequest.newBuilder(URI.create(target))
                .timeout(timeout)
                .method(method, publisher)
                .build();

            HttpResponse<byte[]> resp = http.send(req, BodyHandlers.ofByteArray());

            if (resp.statusCode() != HTTP_TEMPORARY_REDIRECT) {
                return new Response(resp.statusCode(), resp.body());
            }
            String location = resp.headers().firstValue("Location").orElse(null);
            if (location == null) {
                // The node knows it is not the leader but cannot point us at one
                // (e.g. no leader elected yet). Surface the 307 to the caller.
                return new Response(resp.statusCode(), resp.body());
            }
            target = location;
        }
        throw new IOException("exceeded " + MAX_REDIRECTS + " leader redirects");
    }

    private String keyUrl(String key) {
        return keyPath("/keys/", key);
    }

    /**
     * Builds the relative request path for {@code key} under {@code contextPrefix}.
     * Matches the server's own encoding (URLEncoder with '+' rewritten to %20) so a
     * key with reserved characters resolves to the same path the server expects.
     */
    private String keyPath(String contextPrefix, String key) {
        return contextPrefix
            + URLEncoder.encode(key, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String b64(byte[] b) {
        return Base64.getEncoder().encodeToString(b);
    }

    private static String stripTrailingSlash(String s) {
        return s.endsWith("/") ? s.substring(0, s.length() - 1) : s;
    }

    /** A bare HTTP response: status code plus the raw body bytes. */
    record Response(int status, byte[] body) {
        String text() {
            return new String(body, StandardCharsets.UTF_8);
        }
    }
}
