package io.kronos.gui.http;

import io.kronos.gui.json.Json;
import io.kronos.gui.json.JsonNode;
import io.kronos.gui.model.LogEntryView;
import io.kronos.gui.model.NodeStatus;
import io.kronos.gui.model.PeerView;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/**
 * Thin HTTP client the dashboard uses to talk to cluster nodes. All calls are
 * synchronous and time-bounded; callers run them off the JavaFX application
 * thread (see the dashboard poller) and marshal results back with
 * {@code Platform.runLater}.
 */
public final class ClusterHttpClient {

    // Mirror of CommandEncoder's wire types (package-private there); used only
    // to render a friendly command summary in the log viewer.
    private static final byte CMD_PUT    = 0x01;
    private static final byte CMD_DELETE = 0x02;
    private static final byte CMD_CAS    = 0x03;

    private final HttpClient http;
    private final Duration timeout;

    public ClusterHttpClient(Duration timeout) {
        this.timeout = timeout;
        this.http = HttpClient.newBuilder()
            .connectTimeout(timeout)
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
    }

    // -----------------------------------------------------------------------
    // Cluster state
    // -----------------------------------------------------------------------

    /** Fetches {@code GET /cluster} for one node and parses it into a {@link NodeStatus}. */
    public NodeStatus fetchStatus(String baseUrl) throws IOException, InterruptedException {
        HttpResponse<String> resp = send(request(baseUrl + "/cluster").GET().build());
        if (resp.statusCode() != 200) {
            throw new IOException("GET /cluster returned " + resp.statusCode());
        }
        JsonNode root = Json.parse(resp.body());

        List<PeerView> peers = new ArrayList<>();
        for (JsonNode p : root.get("peers").asList()) {
            peers.add(new PeerView(
                p.get("nodeId").asString(""),
                p.get("matchIndex").asLong(0),
                p.get("nextIndex").asLong(0),
                p.get("lagMs").asLong(-1)));
        }

        return new NodeStatus(
            baseUrl,
            root.get("nodeId").asString(baseUrl),
            root.get("role").asString(NodeStatus.ROLE_UNKNOWN),
            root.get("term").asLong(0),
            root.get("commitIndex").asLong(0),
            root.get("lastApplied").asLong(0),
            root.get("leaderId").isNull() ? null : root.get("leaderId").asString(null),
            true,
            List.copyOf(peers));
    }

    /** Fetches {@code GET /cluster/log} and renders entries with commit colouring. */
    public List<LogEntryView> fetchLog(String baseUrl) throws IOException, InterruptedException {
        HttpResponse<String> resp = send(request(baseUrl + "/cluster/log").GET().build());
        if (resp.statusCode() != 200) {
            throw new IOException("GET /cluster/log returned " + resp.statusCode());
        }
        JsonNode root = Json.parse(resp.body());
        long commitIndex = root.get("commitIndex").asLong(0);

        List<LogEntryView> entries = new ArrayList<>();
        for (JsonNode e : root.get("entries").asList()) {
            long index = e.get("index").asLong(0);
            String command = describeCommand(e.get("payload").asString(""));
            entries.add(new LogEntryView(
                index,
                e.get("term").asLong(0),
                command,
                index <= commitIndex));
        }
        return List.copyOf(entries);
    }

    // -----------------------------------------------------------------------
    // KV operations
    // -----------------------------------------------------------------------

    /** PUTs a UTF-8 value. Returns the HTTP status code. */
    public int put(String baseUrl, String key, String value) throws IOException, InterruptedException {
        HttpResponse<String> resp = send(request(baseUrl + "/keys/" + encodeKey(key))
            .PUT(HttpRequest.BodyPublishers.ofByteArray(value.getBytes(StandardCharsets.UTF_8)))
            .build());
        return resp.statusCode();
    }

    /** GETs a value, returning its UTF-8 form, or {@code null} on 404. */
    public String get(String baseUrl, String key) throws IOException, InterruptedException {
        HttpResponse<byte[]> resp = http.send(
            request(baseUrl + "/keys/" + encodeKey(key)).GET().build(),
            HttpResponse.BodyHandlers.ofByteArray());
        if (resp.statusCode() == 404) {
            return null;
        }
        if (resp.statusCode() != 200) {
            throw new IOException("GET /keys returned " + resp.statusCode());
        }
        return new String(resp.body(), StandardCharsets.UTF_8);
    }

    /** DELETEs a key. Returns the HTTP status code. */
    public int delete(String baseUrl, String key) throws IOException, InterruptedException {
        HttpResponse<String> resp = send(request(baseUrl + "/keys/" + encodeKey(key))
            .DELETE()
            .build());
        return resp.statusCode();
    }

    /**
     * Lists keys with an optional prefix, up to {@code limit} results.
     * Returns the key strings; stops at one page (no pagination loop).
     */
    public List<String> listKeys(String baseUrl, String prefix, int limit)
            throws IOException, InterruptedException {
        return listKeys(baseUrl, prefix, limit, null);
    }

    public List<String> listKeys(String baseUrl, String prefix, int limit, Long atRevision)
            throws IOException, InterruptedException {
        String encodedPrefix = java.net.URLEncoder.encode(prefix, StandardCharsets.UTF_8)
                                                  .replace("+", "%20");
        String url = baseUrl + "/keys?prefix=" + encodedPrefix + "&limit=" + limit;
        if (atRevision != null) {
            url += "&at=" + atRevision;
        } else {
            url += "&consistency=stale";
        }
        HttpResponse<String> resp = send(request(url).GET().build());
        if (resp.statusCode() != 200) {
            throw new IOException("GET /keys returned " + resp.statusCode());
        }
        JsonNode root = Json.parse(resp.body());
        List<String> result = new ArrayList<>();
        for (JsonNode k : root.get("keys").asList()) {
            String s = k.asString(null);
            if (s != null) {
                result.add(s);
            }
        }
        return List.copyOf(result);
    }

    /**
     * GETs the raw bytes for a key with stale consistency.
     * Returns {@code null} on 404.
     */
    public byte[] getBytes(String baseUrl, String key) throws IOException, InterruptedException {
        return getBytes(baseUrl, key, null);
    }

    public byte[] getBytes(String baseUrl, String key, Long atRevision) throws IOException, InterruptedException {
        String url = baseUrl + "/keys/" + encodeKey(key);
        if (atRevision != null) {
            url += "?at=" + atRevision;
        } else {
            url += "?consistency=stale";
        }
        HttpResponse<byte[]> resp = http.send(
            request(url).GET().build(),
            HttpResponse.BodyHandlers.ofByteArray());
        if (resp.statusCode() == 404) {
            return null;
        }
        if (resp.statusCode() != 200) {
            throw new IOException("GET /keys returned " + resp.statusCode());
        }
        return resp.body();
    }

    /**
     * Performs a Compare-And-Swap on {@code key}.
     * {@code expectedBytes} is the current value (null to match absent key).
     * {@code newValueBytes} is the replacement.
     * Returns the HTTP status code.
     */
    public int cas(String baseUrl, String key, byte[] expectedBytes, byte[] newValueBytes)
            throws IOException, InterruptedException {
        String expected = expectedBytes == null ? ""
                : Base64.getEncoder().encodeToString(expectedBytes);
        String newVal   = Base64.getEncoder().encodeToString(newValueBytes);
        String body = "{\"expected\":\"" + expected + "\",\"value\":\"" + newVal + "\"}";
        HttpResponse<String> resp = send(
            request(baseUrl + "/keys/" + encodeKey(key) + "/cas")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .header("Content-Type", "application/json")
                .build());
        return resp.statusCode();
    }

    // -----------------------------------------------------------------------
    // Chaos controls
    // -----------------------------------------------------------------------

    /** POSTs {@code /debug/kill} to tear a node down (requires debug.enabled on the node). */
    public int kill(String baseUrl) throws IOException, InterruptedException {
        HttpResponse<String> resp = send(request(baseUrl + "/debug/kill")
            .POST(HttpRequest.BodyPublishers.noBody())
            .build());
        return resp.statusCode();
    }

    // -----------------------------------------------------------------------
    // Internals
    // -----------------------------------------------------------------------

    private HttpResponse<String> send(HttpRequest req) throws IOException, InterruptedException {
        return http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private HttpRequest.Builder request(String url) {
        return HttpRequest.newBuilder(URI.create(url)).timeout(timeout);
    }

    private static String encodeKey(String key) {
        // Keys live in the path; encode anything that would break the URI.
        return java.net.URLEncoder.encode(key, StandardCharsets.UTF_8).replace("+", "%20");
    }

    /** Decodes a base64 KV command payload into a short summary like "PUT foo". */
    private static String describeCommand(String base64Payload) {
        if (base64Payload == null || base64Payload.isEmpty()) {
            return "(empty)";
        }
        try {
            byte[] payload = Base64.getDecoder().decode(base64Payload);
            if (payload.length == 0) {
                return "(empty)";
            }
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
            byte type = in.readByte();
            String key = in.readUTF();
            return switch (type) {
                case CMD_PUT    -> "PUT " + key;
                case CMD_DELETE -> "DEL " + key;
                case CMD_CAS    -> "CAS " + key;
                default         -> "op#" + type + " " + key;
            };
        } catch (IOException | IllegalArgumentException e) {
            return "(" + base64Payload.length() + " B)";
        }
    }
}
