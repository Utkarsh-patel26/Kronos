package io.kronos.client;

import io.kronos.common.json.Json;
import io.kronos.common.json.JsonNode;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Official Java Client SDK for Kronos.
 * Supports connection failover, Bearer authentication, manual redirect follow-through,
 * and automatic Idempotency-Key generation.
 */
public class KronosClient {

    private static final int MAX_REDIRECTS = 5;
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(15);

    private final List<String> baseUrls;
    private final String       authToken;
    private final HttpClient   http;

    public KronosClient(String baseUrl) {
        this(List.of(baseUrl), null);
    }

    public KronosClient(String baseUrl, String authToken) {
        this(List.of(baseUrl), authToken);
    }

    public KronosClient(List<String> baseUrls) {
        this(baseUrls, null);
    }

    public KronosClient(List<String> baseUrls, String authToken) {
        if (baseUrls == null || baseUrls.isEmpty()) {
            throw new IllegalArgumentException("at least one endpoint required");
        }
        List<String> cleaned = new ArrayList<>(baseUrls.size());
        for (String b : baseUrls) {
            cleaned.add(stripTrailingSlash(b));
        }
        this.baseUrls = new CopyOnWriteArrayList<>(cleaned);
        this.authToken = authToken;
        this.http = HttpClient.newBuilder()
            .connectTimeout(CONNECT_TIMEOUT)
            // Follow 307 redirects manually to preserve method and body
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
    }

    private static String stripTrailingSlash(String s) {
        if (s == null) return "";
        s = s.trim();
        while (s.endsWith("/")) {
            s = s.substring(0, s.length() - 1);
        }
        return s;
    }

    private String generateIdempotencyKey() {
        return UUID.randomUUID().toString().replace("-", "");
    }

    private void prependEndpoint(String ep) {
        String target = stripTrailingSlash(ep);
        if (baseUrls.contains(target)) {
            baseUrls.remove(target);
        }
        baseUrls.add(0, target);
    }

    private HttpResponse<byte[]> send(String method, String urlPath, byte[] body, Map<String, String> headers, Map<String, String> queryParams, int redirectCount)
            throws IOException, InterruptedException {
        if (redirectCount > MAX_REDIRECTS) {
            throw new IOException("Too many redirect hops");
        }

        List<String> endpoints = new ArrayList<>(baseUrls);
        IOException lastErr = null;

        for (String endpoint : endpoints) {
            // Resolve URL path
            StringBuilder finalUrl = new StringBuilder(endpoint).append(urlPath);
            if (queryParams != null && !queryParams.isEmpty()) {
                char sep = '?';
                for (Map.Entry<String, String> q : queryParams.entrySet()) {
                    if (q.getValue() != null) {
                        finalUrl.append(sep).append(q.getKey()).append("=")
                            .append(URLEncoder.encode(q.getValue(), StandardCharsets.UTF_8));
                        sep = '&';
                    }
                }
            }

            HttpRequest.Builder reqBuilder = HttpRequest.newBuilder()
                .uri(URI.create(finalUrl.toString()))
                .timeout(REQUEST_TIMEOUT);

            // Apply body and method
            if (body != null) {
                reqBuilder.method(method, HttpRequest.BodyPublishers.ofByteArray(body));
            } else {
                reqBuilder.method(method, HttpRequest.BodyPublishers.noBody());
            }

            // Apply auth token
            if (authToken != null && !authToken.isEmpty()) {
                reqBuilder.header("Authorization", "Bearer " + authToken);
            }

            // Apply custom headers
            if (headers != null) {
                for (Map.Entry<String, String> h : headers.entrySet()) {
                    reqBuilder.header(h.getKey(), h.getValue());
                }
            }

            try {
                HttpResponse<byte[]> resp = http.send(reqBuilder.build(), BodyHandlers.ofByteArray());
                int code = resp.statusCode();

                // Manual redirect handling for 307
                if (code == 301 || code == 302 || code == 303 || code == 307) {
                    String loc = resp.headers().firstValue("Location").orElse(null);
                    if (loc == null || loc.isEmpty()) {
                        throw new IOException("Redirect Location header missing");
                    }
                    URI currentUri = URI.create(finalUrl.toString());
                    URI resolvedUri = currentUri.resolve(loc);

                    String nextEndpoint = resolvedUri.getScheme() + "://" + resolvedUri.getAuthority();
                    prependEndpoint(nextEndpoint);

                    // Extract query parameters from next URI
                    java.util.Map<String, String> nextQueryParams = new java.util.HashMap<>();
                    String rawQuery = resolvedUri.getRawQuery();
                    if (rawQuery != null && !rawQuery.isEmpty()) {
                        for (String pair : rawQuery.split("&")) {
                            int eq = pair.indexOf('=');
                            if (eq > 0) {
                                nextQueryParams.put(pair.substring(0, eq),
                                    java.net.URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8));
                            } else {
                                nextQueryParams.put(pair, "");
                            }
                        }
                    }

                    return send(method, resolvedUri.getPath(), body, headers, nextQueryParams, redirectCount + 1);
                }

                return resp;
            } catch (IOException e) {
                // Failover on transport errors
                lastErr = e;
            }
        }

        if (lastErr != null) {
            throw lastErr;
        }
        throw new IOException("No endpoints available");
    }

    public String put(String key, byte[] value) throws IOException, InterruptedException {
        return put(key, value, null, null);
    }

    public String put(String key, byte[] value, Integer ttlSec, String idempotencyKey) throws IOException, InterruptedException {
        if (idempotencyKey == null || idempotencyKey.isEmpty()) {
            idempotencyKey = generateIdempotencyKey();
        }
        Map<String, String> headers = Map.of(
            "Content-Type", "application/octet-stream",
            "Idempotency-Key", idempotencyKey
        );
        Map<String, String> query = ttlSec != null ? Map.of("ttl", String.valueOf(ttlSec)) : Collections.emptyMap();
        HttpResponse<byte[]> resp = send("PUT", "/keys/" + URLEncoder.encode(key, StandardCharsets.UTF_8), value, headers, query, 0);

        if (resp.statusCode() != 200) {
            throw new IOException("PUT key failed with code " + resp.statusCode() + ": " + new String(resp.body(), StandardCharsets.UTF_8));
        }
        return new String(resp.body(), StandardCharsets.UTF_8);
    }

    public byte[] get(String key) throws IOException, InterruptedException {
        return get(key, null, null);
    }

    public byte[] get(String key, Long atRevision, String consistency) throws IOException, InterruptedException {
        java.util.Map<String, String> query = new java.util.HashMap<>();
        if (atRevision != null) {
            query.put("at", String.valueOf(atRevision));
        }
        if (consistency != null && !consistency.isEmpty()) {
            query.put("consistency", consistency);
        }
        HttpResponse<byte[]> resp = send("GET", "/keys/" + URLEncoder.encode(key, StandardCharsets.UTF_8), null, null, query, 0);

        if (resp.statusCode() == 404) {
            return null;
        }
        if (resp.statusCode() != 200) {
            throw new IOException("GET key failed with code " + resp.statusCode() + ": " + new String(resp.body(), StandardCharsets.UTF_8));
        }
        return resp.body();
    }

    public String delete(String key) throws IOException, InterruptedException {
        return delete(key, null);
    }

    public String delete(String key, String idempotencyKey) throws IOException, InterruptedException {
        if (idempotencyKey == null || idempotencyKey.isEmpty()) {
            idempotencyKey = generateIdempotencyKey();
        }
        Map<String, String> headers = Map.of("Idempotency-Key", idempotencyKey);
        HttpResponse<byte[]> resp = send("DELETE", "/keys/" + URLEncoder.encode(key, StandardCharsets.UTF_8), null, headers, null, 0);

        if (resp.statusCode() != 200) {
            throw new IOException("DELETE key failed with code " + resp.statusCode() + ": " + new String(resp.body(), StandardCharsets.UTF_8));
        }
        return new String(resp.body(), StandardCharsets.UTF_8);
    }

    public String cas(String key, byte[] expected, byte[] value) throws IOException, InterruptedException {
        return cas(key, expected, value, null);
    }

    public String cas(String key, byte[] expected, byte[] value, String idempotencyKey) throws IOException, InterruptedException {
        if (idempotencyKey == null || idempotencyKey.isEmpty()) {
            idempotencyKey = generateIdempotencyKey();
        }
        String expectedB64 = expected == null ? "" : Base64.getEncoder().encodeToString(expected);
        String valueB64 = Base64.getEncoder().encodeToString(value);

        String jsonBody = "{\"expected\":\"" + expectedB64 + "\",\"value\":\"" + valueB64 + "\"}";
        Map<String, String> headers = Map.of(
            "Content-Type", "application/json",
            "Idempotency-Key", idempotencyKey
        );

        HttpResponse<byte[]> resp = send("POST", "/keys/" + URLEncoder.encode(key, StandardCharsets.UTF_8) + "/cas",
            jsonBody.getBytes(StandardCharsets.UTF_8), headers, null, 0);

        if (resp.statusCode() != 200) {
            throw new IOException("CAS failed with code " + resp.statusCode() + ": " + new String(resp.body(), StandardCharsets.UTF_8));
        }
        return new String(resp.body(), StandardCharsets.UTF_8);
    }

    public String watch(String key, long rev, int timeoutMs) throws IOException, InterruptedException {
        Map<String, String> query = Map.of(
            "rev", String.valueOf(rev),
            "timeoutMs", String.valueOf(timeoutMs)
        );
        HttpResponse<byte[]> resp = send("GET", "/watch/" + URLEncoder.encode(key, StandardCharsets.UTF_8), null, null, query, 0);

        if (resp.statusCode() != 200) {
            throw new IOException("WATCH failed with code " + resp.statusCode() + ": " + new String(resp.body(), StandardCharsets.UTF_8));
        }
        return new String(resp.body(), StandardCharsets.UTF_8);
    }

    public String watchPrefix(String prefix, long rev, int timeoutMs) throws IOException, InterruptedException {
        Map<String, String> query = Map.of(
            "prefix", prefix,
            "rev", String.valueOf(rev),
            "timeoutMs", String.valueOf(timeoutMs)
        );
        HttpResponse<byte[]> resp = send("GET", "/watch", null, null, query, 0);

        if (resp.statusCode() != 200) {
            throw new IOException("WATCH prefix failed with code " + resp.statusCode() + ": " + new String(resp.body(), StandardCharsets.UTF_8));
        }
        return new String(resp.body(), StandardCharsets.UTF_8);
    }

    public void backup(long atRevision, Path targetPath) throws IOException, InterruptedException {
        Map<String, String> query = Map.of("at", String.valueOf(atRevision));
        HttpResponse<byte[]> resp = send("GET", "/admin/backup", null, null, query, 0);

        if (resp.statusCode() != 200) {
            throw new IOException("BACKUP failed with code " + resp.statusCode() + ": " + new String(resp.body(), StandardCharsets.UTF_8));
        }
        Files.write(targetPath, resp.body());
    }

    public String createSession(long ttlMs) throws IOException, InterruptedException {
        String jsonBody = "{\"ttlMs\":" + ttlMs + "}";
        Map<String, String> headers = Map.of("Content-Type", "application/json");
        HttpResponse<byte[]> resp = send("POST", "/sessions", jsonBody.getBytes(StandardCharsets.UTF_8), headers, null, 0);

        if (resp.statusCode() != 200) {
            throw new IOException("Create Session failed with code " + resp.statusCode() + ": " + new String(resp.body(), StandardCharsets.UTF_8));
        }
        return new String(resp.body(), StandardCharsets.UTF_8);
    }

    public String heartbeatSession(String sessionId) throws IOException, InterruptedException {
        HttpResponse<byte[]> resp = send("PUT", "/sessions/" + URLEncoder.encode(sessionId, StandardCharsets.UTF_8) + "/heartbeat", null, null, null, 0);

        if (resp.statusCode() != 200) {
            throw new IOException("Session heartbeat failed with code " + resp.statusCode() + ": " + new String(resp.body(), StandardCharsets.UTF_8));
        }
        return new String(resp.body(), StandardCharsets.UTF_8);
    }

    public String deleteSession(String sessionId) throws IOException, InterruptedException {
        HttpResponse<byte[]> resp = send("DELETE", "/sessions/" + URLEncoder.encode(sessionId, StandardCharsets.UTF_8), null, null, null, 0);

        if (resp.statusCode() != 200) {
            throw new IOException("Delete Session failed with code " + resp.statusCode() + ": " + new String(resp.body(), StandardCharsets.UTF_8));
        }
        return new String(resp.body(), StandardCharsets.UTF_8);
    }

    public String getSession(String sessionId) throws IOException, InterruptedException {
        HttpResponse<byte[]> resp = send("GET", "/sessions/" + URLEncoder.encode(sessionId, StandardCharsets.UTF_8), null, null, null, 0);

        if (resp.statusCode() != 200) {
            throw new IOException("GET Session failed with code " + resp.statusCode() + ": " + new String(resp.body(), StandardCharsets.UTF_8));
        }
        return new String(resp.body(), StandardCharsets.UTF_8);
    }
}
