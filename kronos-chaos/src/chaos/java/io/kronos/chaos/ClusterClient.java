package io.kronos.chaos;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Minimal HTTP client for driving a live Kronos cluster from chaos tests.
 *
 * <p>Talks to the public REST API ({@code /keys}, {@code /cluster}) and the
 * debug hooks ({@code /debug/kill}). JSON is parsed with tiny ad-hoc extractors
 * to avoid pulling a JSON dependency into the chaos module.
 */
final class ClusterClient {

    private static final String ROLE_LEADER = "LEADER";

    private final List<String> nodeUrls;
    private final HttpClient http = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(2))
        .followRedirects(HttpClient.Redirect.NEVER)
        .build();

    ClusterClient(List<String> nodeUrls) {
        this.nodeUrls = List.copyOf(nodeUrls);
    }

    List<String> nodeUrls() { return nodeUrls; }

    /** Role string ("LEADER"/"FOLLOWER"/"CANDIDATE") for a node, or null if unreachable. */
    String roleOf(String nodeUrl) {
        try {
            HttpResponse<String> r = get(nodeUrl + "/cluster");
            if (r.statusCode() != 200) {
                return null;
            }
            return extractString(r.body(), "role");
        } catch (Exception e) {
            return null;
        }
    }

    /** Returns the URL of the current leader, or null if none is visible right now. */
    String findLeaderUrl() {
        for (String url : nodeUrls) {
            if (ROLE_LEADER.equals(roleOf(url))) {
                return url;
            }
        }
        return null;
    }

    /** Blocks until exactly one leader is visible, or the deadline passes. */
    String awaitLeader(long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            String leader = findLeaderUrl();
            if (leader != null) {
                return leader;
            }
            Thread.sleep(50);
        }
        return null;
    }

    /** How many nodes currently respond to /cluster. */
    int reachableCount() {
        int n = 0;
        for (String url : nodeUrls) {
            if (roleOf(url) != null) {
                n++;
            }
        }
        return n;
    }

    /**
     * Blocks until the cluster is fully healthy — every node reachable and exactly
     * one leader. Used between fault-injection tests so a node killed by a previous
     * test has time to restart (docker {@code restart: unless-stopped}) and rejoin
     * before the next test removes quorum.
     */
    boolean awaitFullCluster(long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            int up = 0;
            int leaders = 0;
            for (String url : nodeUrls) {
                String role = roleOf(url);
                if (role != null) {
                    up++;
                }
                if (ROLE_LEADER.equals(role)) {
                    leaders++;
                }
            }
            if (up == nodeUrls.size() && leaders == 1) {
                return true;
            }
            Thread.sleep(250);
        }
        return false;
    }

    /** Blocks until a leader other than {@code excludedUrl} appears, or the deadline passes. */
    String awaitNewLeader(String excludedUrl, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            for (String url : nodeUrls) {
                if (url.equals(excludedUrl)) {
                    continue;
                }
                if (ROLE_LEADER.equals(roleOf(url))) {
                    return url;
                }
            }
            Thread.sleep(25);
        }
        return null;
    }

    /** How many nodes currently believe they are leader (should converge to 1). */
    int leaderCount() {
        int n = 0;
        for (String url : nodeUrls) {
            if (ROLE_LEADER.equals(roleOf(url))) {
                n++;
            }
        }
        return n;
    }

    /** PUT a value via the leader, following one 307 redirect to the real leader. */
    int put(String key, String value) throws Exception {
        String target = findLeaderUrl();
        if (target == null) {
            target = nodeUrls.get(0);
        }
        HttpResponse<String> r = send("PUT", target + "/keys/" + key, value);
        if (r.statusCode() == 307) {
            String loc = r.headers().firstValue("Location").orElse(null);
            if (loc != null) {
                r = send("PUT", loc, value);
            }
        }
        return r.statusCode();
    }

    /** GET a value from a specific node; returns the body, or null on 404/error. */
    String get(String nodeUrl, String key) throws Exception {
        HttpResponse<String> r = get(nodeUrl + "/keys/" + key);
        if (r.statusCode() == 307) {
            String loc = r.headers().firstValue("Location").orElse(null);
            if (loc != null) {
                r = get(loc);
            }
        }
        return r.statusCode() == 200 ? r.body() : null;
    }

    /** GET a value from a specific node using stale (non-linearizable) consistency. */
    String getStale(String nodeUrl, String key) throws Exception {
        HttpResponse<String> r = get(nodeUrl + "/keys/" + key + "?consistency=stale");
        return r.statusCode() == 200 ? r.body() : null;
    }

    /**
     * PUT a value to a specific node and return the committed log index from
     * the {@code X-Kronos-Index} response header, or -1 if unavailable.
     */
    long putAndGetIndex(String nodeUrl, String key, String value) throws Exception {
        HttpResponse<String> r = send("PUT", nodeUrl + "/keys/" + key, value);
        if (r.statusCode() == 307) {
            String loc = r.headers().firstValue("Location").orElse(null);
            if (loc != null) {
                r = send("PUT", loc, value);
            }
        }
        if (r.statusCode() != 200) {
            return -1L;
        }
        return r.headers().firstValue("X-Kronos-Index")
            .map(s -> { try { return Long.parseLong(s.trim()); } catch (NumberFormatException e) { return -1L; } })
            .orElse(-1L);
    }

    /**
     * GET a value from a specific node, waiting (via {@code ?min-index=N}) until
     * that node's {@code lastApplied} has reached the given index (item 145).
     */
    String getWithMinIndex(String nodeUrl, String key, long minIndex) throws Exception {
        String url = nodeUrl + "/keys/" + key + "?consistency=stale&min-index=" + minIndex;
        HttpResponse<String> r = get(url);
        return r.statusCode() == 200 ? r.body() : null;
    }

    /** Trigger the debug kill hook on a node (requires debug.enabled=true). */
    void kill(String nodeUrl) throws Exception {
        send("POST", nodeUrl + "/debug/kill", "");
    }

    // -- low-level helpers ---------------------------------------------------

    private HttpResponse<String> get(String url) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
            .timeout(Duration.ofSeconds(3))
            .GET()
            .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> send(String method, String url, String body) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
            .timeout(Duration.ofSeconds(3))
            .method(method, HttpRequest.BodyPublishers.ofString(body))
            .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString());
    }

    /** Extracts a string field {@code "key":"value"} from a flat JSON object. */
    static String extractString(String json, String key) {
        String needle = "\"" + key + "\":\"";
        int i = json.indexOf(needle);
        if (i < 0) {
            return null;
        }
        int start = i + needle.length();
        int end = json.indexOf('"', start);
        return end < 0 ? null : json.substring(start, end);
    }

    static List<String> urlsFromSystemProperties() {
        List<String> urls = new ArrayList<>();
        urls.add(System.getProperty("kronos.node1.url", "http://localhost:8081"));
        urls.add(System.getProperty("kronos.node2.url", "http://localhost:8082"));
        urls.add(System.getProperty("kronos.node3.url", "http://localhost:8083"));
        return urls;
    }
}
