package io.kronos.server.integration;

import io.kronos.common.model.NodeId;
import io.kronos.network.channel.NioServer;
import io.kronos.network.rpc.RpcDispatcher;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.raft.log.InMemoryRaftLog;
import io.kronos.server.http.HttpApiServer;
import io.kronos.server.kv.KvStateMachine;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.*;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end HTTP API tests.  Each test spins up a real single-node Kronos
 * cluster (single node wins election immediately), attaches the HTTP API
 * server, and issues real HTTP requests via {@link HttpURLConnection}.
 */
class HttpApiIntegrationTest {

    private static final String PUT        = "PUT";
    private static final String GET        = "GET";
    private static final String POST       = "POST";
    private static final String KEYS_K     = "/keys/k";
    private static final String KEYS_X     = "/keys/x";
    private static final String BATCH_PATH = "/batch";

    @TempDir
    Path tmpDir;

    private NioServer                server;
    private RaftNode                 raftNode;
    private HttpApiServer            httpApi;
    private ScheduledExecutorService raftThread;
    private int                      httpPort;

    @BeforeEach
    void setUp() throws Exception {
        NodeId myId = NodeId.of("n1");

        raftThread = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "raft-n1");
            t.setDaemon(true);
            return t;
        });

        RpcDispatcher dispatcher = new RpcDispatcher(raftThread);
        server = new NioServer("127.0.0.1", 0, dispatcher::dispatch);
        dispatcher.setWriter(server::enqueueWrite);

        Thread nioThread = new Thread(server, "nio-n1");
        nioThread.setDaemon(true);

        KvStateMachine sm = new KvStateMachine();
        InMemoryRaftLog log = new InMemoryRaftLog();

        // Single-node cluster — no peers, wins election immediately
        raftNode = new RaftNode(myId, List.of(), Map.of(), dispatcher,
            log, tmpDir,
            150, 300, 50, raftThread, sm);

        // Register handlers before NIO starts (correct order)
        raftNode.start();
        nioThread.start();

        // Wait for leadership (single-node cluster elects itself immediately)
        long deadline = System.currentTimeMillis() + 3000;
        while (raftNode.role() != RaftRole.LEADER && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        assertThat(raftNode.role())
            .as("single-node cluster must become leader").isEqualTo(RaftRole.LEADER);

        // Start HTTP API on a random port
        httpPort = findFreePort();
        httpApi = new HttpApiServer(raftNode, sm, List.of(),
            Map.of(), httpPort);
        httpApi.start();
    }

    @AfterEach
    void tearDown() {
        try { httpApi.stop();    } catch (Exception ignored) {}
        try { raftNode.stop();   } catch (Exception ignored) {}
        try { server.close();    } catch (Exception ignored) {}
        raftThread.shutdownNow();
    }

    // -----------------------------------------------------------------------
    // PUT / GET
    // -----------------------------------------------------------------------

    @Test
    void putAndGetRoundTrip() throws Exception {
        HttpResponse put = request(PUT, "/keys/hello", "world".getBytes());
        assertThat(put.status).isEqualTo(200);
        assertThat(put.body()).contains("committed");

        HttpResponse get = request(GET, "/keys/hello", null);
        assertThat(get.status).isEqualTo(200);
        assertThat(new String(get.rawBody, StandardCharsets.UTF_8)).isEqualTo("world");
    }

    @Test
    void getReturns404ForMissingKey() throws Exception {
        HttpResponse get = request(GET, "/keys/ghost", null);
        assertThat(get.status).isEqualTo(404);
    }

    @Test
    void idempotencyKeyDeduplicatesRetriedPut() throws Exception {
        // First PUT with an Idempotency-Key writes v1.
        HttpResponse first = requestWithIdempotency(PUT, "/keys/idem", "v1".getBytes(), "req-abc");
        assertThat(first.status).isEqualTo(200);

        // A retry that reuses the same key but carries a DIFFERENT value must be
        // treated as a duplicate: the original effect (v1) stands, v2 is not applied.
        HttpResponse retry = requestWithIdempotency(PUT, "/keys/idem", "v2".getBytes(), "req-abc");
        assertThat(retry.status).isEqualTo(200);

        HttpResponse get = request(GET, "/keys/idem", null);
        assertThat(new String(get.rawBody, StandardCharsets.UTF_8)).isEqualTo("v1");

        // A different key applies normally.
        requestWithIdempotency(PUT, "/keys/idem", "v3".getBytes(), "req-def");
        HttpResponse get2 = request(GET, "/keys/idem", null);
        assertThat(new String(get2.rawBody, StandardCharsets.UTF_8)).isEqualTo("v3");
    }

    @Test
    void overlongIdempotencyKeyIsRejected() throws Exception {
        String huge = "x".repeat(300);
        HttpResponse resp = requestWithIdempotency(PUT, "/keys/k", "v".getBytes(), huge);
        assertThat(resp.status).isEqualTo(400);
    }

    @Test
    void putOverwritesExistingKey() throws Exception {
        request(PUT, KEYS_K, "v1".getBytes());
        request(PUT, KEYS_K, "v2".getBytes());

        HttpResponse get = request(GET, KEYS_K, null);
        assertThat(new String(get.rawBody, StandardCharsets.UTF_8)).isEqualTo("v2");
    }

    // -----------------------------------------------------------------------
    // DELETE
    // -----------------------------------------------------------------------

    @Test
    void deleteRemovesKey() throws Exception {
        request(PUT, "/keys/d", "val".getBytes());
        HttpResponse del = request("DELETE", "/keys/d", null);
        assertThat(del.status).isEqualTo(200);

        HttpResponse get = request(GET, "/keys/d", null);
        assertThat(get.status).isEqualTo(404);
    }

    @Test
    void deleteOfMissingKeyIsIdempotent() throws Exception {
        HttpResponse del = request("DELETE", "/keys/nope", null);
        assertThat(del.status).isEqualTo(200);
        assertThat(del.body()).contains("committed");
    }

    // -----------------------------------------------------------------------
    // CAS
    // -----------------------------------------------------------------------

    @Test
    void casSwapsValueWhenExpectedMatches() throws Exception {
        request(PUT, KEYS_X, "v1".getBytes());

        String casBody = casJson("v1", "v2");
        HttpResponse cas = requestJson(POST, "/keys/x/cas", casBody);
        assertThat(cas.status).isEqualTo(200);

        HttpResponse get = request(GET, KEYS_X, null);
        assertThat(new String(get.rawBody, StandardCharsets.UTF_8)).isEqualTo("v2");
    }

    @Test
    void casKeepsOldValueWhenExpectedMismatches() throws Exception {
        request(PUT, KEYS_X, "v1".getBytes());

        String casBody = casJson("wrong", "v2");
        HttpResponse cas = requestJson(POST, "/keys/x/cas", casBody);
        assertThat(cas.status).isEqualTo(409);

        HttpResponse get = request(GET, KEYS_X, null);
        assertThat(new String(get.rawBody, StandardCharsets.UTF_8)).isEqualTo("v1");
    }

    @Test
    void casRejectsMalformedBody() throws Exception {
        HttpResponse cas = requestJson(POST, "/keys/x/cas", "{bad json}");
        assertThat(cas.status).isEqualTo(400);
    }

    // -----------------------------------------------------------------------
    // Batch
    // -----------------------------------------------------------------------

    @Test
    void batchCommitsAllOpsInOneEntry() throws Exception {
        request(PUT, "/keys/stale-one", "doomed".getBytes());

        String body = batchLine("put", "b1", "v1") + "\n"
                    + batchLine("put", "b2", "v2") + "\n"
                    + "del " + b64("stale-one");
        HttpResponse resp = request(POST, BATCH_PATH, body.getBytes(StandardCharsets.UTF_8));

        assertThat(resp.status).isEqualTo(200);
        assertThat(resp.body()).contains("\"status\":\"committed\"");
        assertThat(resp.body()).contains("\"ops\":3");

        assertThat(new String(request(GET, "/keys/b1", null).rawBody, StandardCharsets.UTF_8))
            .isEqualTo("v1");
        assertThat(new String(request(GET, "/keys/b2", null).rawBody, StandardCharsets.UTF_8))
            .isEqualTo("v2");
        assertThat(request(GET, "/keys/stale-one", null).status).isEqualTo(404);
    }

    @Test
    void batchRejectsMalformedLineWithLineNumber() throws Exception {
        String body = batchLine("put", "ok", "v") + "\nnonsense line";
        HttpResponse resp = request(POST, BATCH_PATH, body.getBytes(StandardCharsets.UTF_8));

        assertThat(resp.status).isEqualTo(400);
        assertThat(resp.body()).contains("line 2");
        // The malformed batch must not have applied its valid first line either.
        assertThat(request(GET, "/keys/ok", null).status).isEqualTo(404);
    }

    @Test
    void batchRejectsEmptyBody() throws Exception {
        HttpResponse resp = request(POST, BATCH_PATH, "\n\n".getBytes(StandardCharsets.UTF_8));
        assertThat(resp.status).isEqualTo(400);
    }

    @Test
    void batchRejectsNonPost() throws Exception {
        HttpResponse resp = request(GET, BATCH_PATH, null);
        assertThat(resp.status).isEqualTo(405);
    }

    // -----------------------------------------------------------------------
    // Stale reads
    // -----------------------------------------------------------------------

    @Test
    void staleGetServesValueWithConsistencyHeader() throws Exception {
        request(PUT, "/keys/sr", "local".getBytes());

        HttpURLConnection conn = openConn(GET, "/keys/sr?consistency=stale");
        int status = conn.getResponseCode();
        String header = conn.getHeaderField("X-Kronos-Consistency");
        byte[] body = conn.getInputStream().readAllBytes();

        assertThat(status).isEqualTo(200);
        assertThat(header).isEqualTo("stale");
        assertThat(new String(body, StandardCharsets.UTF_8)).isEqualTo("local");
    }

    @Test
    void staleGetStillReturns404ForMissingKey() throws Exception {
        HttpResponse resp = request(GET, "/keys/sr-ghost?consistency=stale", null);
        assertThat(resp.status).isEqualTo(404);
    }

    @Test
    void staleListServesKeysWithConsistencyHeader() throws Exception {
        request(PUT, "/keys/sl1", "1".getBytes());

        HttpURLConnection conn = openConn(GET, "/keys?consistency=stale");
        assertThat(conn.getResponseCode()).isEqualTo(200);
        assertThat(conn.getHeaderField("X-Kronos-Consistency")).isEqualTo("stale");
        String body = new String(conn.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(body).contains("\"sl1\"");
    }

    // -----------------------------------------------------------------------
    // Watch
    // -----------------------------------------------------------------------

    @Test
    void watchReturnsChangeWhenKeyIsWritten() throws Exception {
        ScheduledExecutorService writer = Executors.newSingleThreadScheduledExecutor();
        try {
            writer.schedule(() -> {
                try {
                    request(PUT, "/keys/wk", "observed".getBytes());
                } catch (IOException ignored) {
                    // surfaces as the watch timing out below
                }
            }, 300, TimeUnit.MILLISECONDS);

            long start = System.currentTimeMillis();
            HttpResponse resp = request(GET, "/watch/wk?timeoutMs=5000", null);
            long elapsed = System.currentTimeMillis() - start;

            assertThat(resp.status).isEqualTo(200);
            assertThat(resp.body()).doesNotContain("\"timeout\":true");
            assertThat(resp.body()).contains("\"key\":\"wk\"");
            assertThat(resp.body()).contains("\"deleted\":false");
            assertThat(resp.body()).contains(b64("observed"));
            assertThat(elapsed).as("watch must block until the write").isGreaterThanOrEqualTo(250);
        } finally {
            writer.shutdownNow();
        }
    }

    @Test
    void watchReportsDeleteAsDeletedEvent() throws Exception {
        request(PUT, "/keys/wd", "v".getBytes());
        // rev of the put is 1; watch for the *next* change
        HttpResponse first = request(GET, "/watch/wd?timeoutMs=300", null);
        long rev = extractRev(first.body());

        ScheduledExecutorService writer = Executors.newSingleThreadScheduledExecutor();
        try {
            writer.schedule(() -> {
                try {
                    request("DELETE", "/keys/wd", null);
                } catch (IOException ignored) {
                    // surfaces as the watch timing out below
                }
            }, 200, TimeUnit.MILLISECONDS);

            HttpResponse resp = request(GET, "/watch/wd?rev=" + rev + "&timeoutMs=5000", null);
            assertThat(resp.status).isEqualTo(200);
            assertThat(resp.body()).contains("\"deleted\":true");
            assertThat(resp.body()).contains("\"value\":null");
        } finally {
            writer.shutdownNow();
        }
    }

    @Test
    void watchTimesOutCleanlyWhenNothingChanges() throws Exception {
        long start = System.currentTimeMillis();
        HttpResponse resp = request(GET, "/watch/never-written?timeoutMs=400", null);
        long elapsed = System.currentTimeMillis() - start;

        assertThat(resp.status).isEqualTo(200);
        assertThat(resp.body()).contains("\"timeout\":true");
        assertThat(elapsed).isGreaterThanOrEqualTo(350);
    }

    @Test
    void watchWithStaleRevReturnsImmediately() throws Exception {
        request(PUT, "/keys/wi", "already".getBytes());

        long start = System.currentTimeMillis();
        HttpResponse resp = request(GET, "/watch/wi?rev=0&timeoutMs=5000", null);
        long elapsed = System.currentTimeMillis() - start;

        assertThat(resp.status).isEqualTo(200);
        assertThat(resp.body()).contains(b64("already"));
        assertThat(elapsed).as("change predates the watch — no blocking").isLessThan(1000);
    }

    // -----------------------------------------------------------------------
    // Method validation
    // -----------------------------------------------------------------------

    @Test
    void unsupportedMethodReturns405() throws Exception {
        // HttpURLConnection rejects non-standard methods; use java.net.http.HttpClient
        java.net.http.HttpClient client = java.net.http.HttpClient.newHttpClient();
        java.net.http.HttpRequest req = java.net.http.HttpRequest.newBuilder()
            .uri(URI.create("http://127.0.0.1:" + httpPort + KEYS_K))
            .method("PATCH", java.net.http.HttpRequest.BodyPublishers.noBody())
            .build();
        java.net.http.HttpResponse<String> resp =
            client.send(req, java.net.http.HttpResponse.BodyHandlers.ofString());
        assertThat(resp.statusCode()).isEqualTo(405);
    }

    // -----------------------------------------------------------------------
    // Binary values
    // -----------------------------------------------------------------------

    @Test
    void putAndGetBinaryValue() throws Exception {
        byte[] binary = {0x00, 0x01, (byte) 0xFF, (byte) 0xFE};
        request(PUT, "/keys/bin", binary);

        HttpResponse get = request(GET, "/keys/bin", null);
        assertThat(get.status).isEqualTo(200);
        assertThat(get.rawBody).isEqualTo(binary);
    }

    // -----------------------------------------------------------------------
    // Cluster info
    // -----------------------------------------------------------------------

    @Test
    void clusterEndpointReturnsJson() throws Exception {
        HttpResponse resp = request(GET, "/cluster", null);
        assertThat(resp.status).isEqualTo(200);
        assertThat(resp.body()).contains("\"nodeId\"");
        assertThat(resp.body()).contains("\"role\"");
        assertThat(resp.body()).contains("LEADER");
        assertThat(resp.body()).contains("\"commitIndex\"");
    }

    @Test
    void keyListReturnsSortedKeysWithPrefixAndLimit() throws Exception {
        request(PUT, "/keys/beta", "2".getBytes());
        request(PUT, "/keys/alpha", "1".getBytes());
        request(PUT, "/keys/alpine", "3".getBytes());

        HttpResponse resp = request(GET, "/keys?prefix=al&limit=1", null);

        assertThat(resp.status).isEqualTo(200);
        assertThat(resp.body()).contains("\"keys\":[\"alpha\"]");
        assertThat(resp.body()).contains("\"count\":1");
        assertThat(resp.body()).contains("\"truncated\":true");
    }

    @Test
    void keyListPaginatesViaNextCursor() throws Exception {
        for (String k : new String[]{"p1", "p2", "p3", "p4", "p5"}) {
            request(PUT, "/keys/" + k, "v".getBytes());
        }
        // Page 1: limit 2 → first two keys + a next cursor.
        HttpResponse page1 = request(GET, "/keys?prefix=p&limit=2", null);
        assertThat(page1.body()).contains("\"keys\":[\"p1\",\"p2\"]");
        assertThat(page1.body()).contains("\"truncated\":true");
        assertThat(page1.body()).contains("\"next\":\"p2\"");

        // Page 2: resume after the cursor.
        HttpResponse page2 = request(GET, "/keys?prefix=p&limit=2&start=p2", null);
        assertThat(page2.body()).contains("\"keys\":[\"p3\",\"p4\"]");
        assertThat(page2.body()).contains("\"next\":\"p4\"");

        // Page 3: final page — not truncated, no next cursor.
        HttpResponse page3 = request(GET, "/keys?prefix=p&limit=2&start=p4", null);
        assertThat(page3.body()).contains("\"keys\":[\"p5\"]");
        assertThat(page3.body()).contains("\"truncated\":false");
        assertThat(page3.body()).doesNotContain("\"next\"");
    }

    @Test
    void healthAndReadyEndpointsReturnProbeJson() throws Exception {
        HttpResponse health = request(GET, "/health", null);
        HttpResponse ready = request(GET, "/ready", null);

        assertThat(health.status).isEqualTo(200);
        assertThat(health.body()).contains("\"status\":\"alive\"");
        assertThat(ready.status).isEqualTo(200);
        assertThat(ready.body()).contains("\"ready\":true");
        assertThat(ready.body()).contains("\"role\":\"LEADER\"");
    }

    @Test
    void clusterLogEndpointReturnsEntriesAfterWrites() throws Exception {
        request(PUT, "/keys/a", "1".getBytes());
        request(PUT, "/keys/b", "2".getBytes());

        // Brief pause to ensure apply has run
        Thread.sleep(100);

        HttpResponse resp = request(GET, "/cluster/log", null);
        assertThat(resp.status).isEqualTo(200);
        assertThat(resp.body()).contains("\"entries\"");
        assertThat(resp.body()).contains("\"index\"");
    }

    // -----------------------------------------------------------------------
    // Metrics
    // -----------------------------------------------------------------------

    @Test
    void metricsEndpointReturnsPrometheusFormat() throws Exception {
        HttpResponse resp = request(GET, "/metrics", null);
        assertThat(resp.status).isEqualTo(200);
        assertThat(resp.body()).contains("kronos_current_term");
        assertThat(resp.body()).contains("kronos_is_leader");
        assertThat(resp.body()).contains("# TYPE");
        assertThat(resp.body()).contains("# HELP");
    }

    // -----------------------------------------------------------------------
    // Latency smoke-test
    // -----------------------------------------------------------------------

    @Test
    void putCommitsInUnder500Ms() throws Exception {
        long start = System.currentTimeMillis();
        HttpResponse put = request(PUT, "/keys/latency", "v".getBytes());
        long elapsed = System.currentTimeMillis() - start;

        assertThat(put.status).isEqualTo(200);
        assertThat(elapsed).as("committed in under 500 ms on loopback").isLessThan(500);
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private HttpResponse request(String method, String path, byte[] body) throws IOException {
        HttpURLConnection conn = openConn(method, path);
        if (body != null && body.length > 0) {
            conn.setDoOutput(true);
            try (OutputStream os = conn.getOutputStream()) {
                os.write(body);
            }
        }
        return readResponse(conn);
    }

    private HttpResponse request(String method, String path) throws IOException {
        return request(method, path, (byte[]) null);
    }

    private HttpResponse requestString(String method, String path, String body) throws IOException {
        return request(method, path, body != null ? body.getBytes(StandardCharsets.UTF_8) : null);
    }

    private HttpResponse requestWithIdempotency(String method, String path, byte[] body,
                                                String idempotencyKey) throws IOException {
        HttpURLConnection conn = openConn(method, path);
        conn.setRequestProperty("Idempotency-Key", idempotencyKey);
        if (body != null && body.length > 0) {
            conn.setDoOutput(true);
            try (OutputStream os = conn.getOutputStream()) {
                os.write(body);
            }
        }
        return readResponse(conn);
    }

    private HttpResponse requestJson(String method, String path, String jsonBody) throws IOException {
        HttpURLConnection conn = openConn(method, path);
        conn.setRequestProperty("Content-Type", "application/json");
        conn.setDoOutput(true);
        try (OutputStream os = conn.getOutputStream()) {
            os.write(jsonBody.getBytes(StandardCharsets.UTF_8));
        }
        return readResponse(conn);
    }

    @Test
    void watchReplaysHistoryInOrder() throws Exception {
        long initialRev = extractRev(request(GET, "/watch/k?rev=0&timeoutMs=100").body());

        requestString(PUT, "/keys/k", "1");
        requestString(PUT, "/keys/k", "2");
        requestString(PUT, "/keys/k", "3");

        HttpResponse watch1 = request(GET, "/watch/k?rev=" + initialRev + "&timeoutMs=5000");
        assertThat(watch1.status()).isEqualTo(200);
        String body1 = watch1.body();
        assertThat(body1).contains("\"value\":\"" + b64("1") + "\"");
        assertThat(body1).contains("\"levelTriggered\":false");
        long rev1 = extractRev(body1);

        HttpResponse watch2 = request(GET, "/watch/k?rev=" + rev1 + "&timeoutMs=5000");
        assertThat(watch2.status()).isEqualTo(200);
        String body2 = watch2.body();
        assertThat(body2).contains("\"value\":\"" + b64("2") + "\"");
        assertThat(body2).contains("\"levelTriggered\":false");
        long rev2 = extractRev(body2);

        HttpResponse watch3 = request(GET, "/watch/k?rev=" + rev2 + "&timeoutMs=5000");
        assertThat(watch3.status()).isEqualTo(200);
        String body3 = watch3.body();
        assertThat(body3).contains("\"value\":\"" + b64("3") + "\"");
        assertThat(body3).contains("\"levelTriggered\":true");
    }

    @Test
    void consistentBackupAtRevision() throws Exception {
        requestString(PUT, "/keys/a", "1");
        requestString(PUT, "/keys/b", "2");

        String clusterStatus = request(GET, "/cluster").body();
        int commitIdxStart = clusterStatus.indexOf("\"commitIndex\":");
        int commitIdxEnd = clusterStatus.length();
        for (int i = commitIdxStart; i < clusterStatus.length(); i++) {
            char c = clusterStatus.charAt(i);
            if (c == ',' || c == '}') {
                commitIdxEnd = i;
                break;
            }
        }
        long targetRev = Long.parseLong(clusterStatus.substring(commitIdxStart + "\"commitIndex\":".length(), commitIdxEnd).trim());

        requestString(PUT, "/keys/a", "10");

        HttpResponse backupResp = request(GET, "/admin/backup?at=" + targetRev);
        assertThat(backupResp.status()).isEqualTo(200);

        byte[] rawZip = backupResp.rawBody;
        java.util.zip.ZipInputStream zis = new java.util.zip.ZipInputStream(new ByteArrayInputStream(rawZip));
        java.util.zip.ZipEntry entry = zis.getNextEntry();
        assertThat(entry).isNotNull();
        assertThat(entry.getName()).isEqualTo("backup.json");

        byte[] jsonBytes = zis.readAllBytes();
        String json = new String(jsonBytes, StandardCharsets.UTF_8);

        assertThat(json).contains("\"revision\": " + targetRev);
        assertThat(json).contains("\"key\": \"" + b64("a") + "\"");
        assertThat(json).contains("\"value\": \"" + b64("1") + "\"");
        assertThat(json).contains("\"key\": \"" + b64("b") + "\"");
        assertThat(json).contains("\"value\": \"" + b64("2") + "\"");
        assertThat(json).doesNotContain("\"value\": \"" + b64("10") + "\"");
    }

    private HttpURLConnection openConn(String method, String path) throws IOException {
        HttpURLConnection conn = (HttpURLConnection)
            URI.create("http://127.0.0.1:" + httpPort + path).toURL().openConnection();
        conn.setRequestMethod(method);
        conn.setConnectTimeout(3000);
        conn.setReadTimeout(10_000);
        conn.setInstanceFollowRedirects(false);
        return conn;
    }

    private static HttpResponse readResponse(HttpURLConnection conn) throws IOException {
        int status = conn.getResponseCode();
        InputStream is = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
        byte[] rawBody = is == null ? new byte[0] : is.readAllBytes();
        return new HttpResponse(status, rawBody);
    }

    private static String b64(String s) {
        return Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8));
    }

    private static String batchLine(String op, String key, String value) {
        return op + " " + b64(key) + " " + b64(value);
    }

    /** Pulls the {@code "rev":N} field out of a watch response body. */
    private static long extractRev(String json) {
        int at = json.indexOf("\"rev\":");
        if (at < 0) {
            return 0;
        }
        int i = at + "\"rev\":".length();
        int start = i;
        while (i < json.length() && Character.isDigit(json.charAt(i))) {
            i++;
        }
        return i == start ? 0 : Long.parseLong(json.substring(start, i));
    }

    private static String casJson(String expected, String newValue) {
        String enc = Base64.getEncoder().encodeToString(
            expected.getBytes(StandardCharsets.UTF_8));
        String encNew = Base64.getEncoder().encodeToString(
            newValue.getBytes(StandardCharsets.UTF_8));
        return "{\"expected\":\"" + enc + "\",\"value\":\"" + encNew + "\"}";
    }

    private static int findFreePort() throws IOException {
        try (java.net.ServerSocket s = new java.net.ServerSocket(0)) {
            s.setReuseAddress(true);
            return s.getLocalPort();
        }
    }

    record HttpResponse(int status, byte[] rawBody) {
        String body() { return new String(rawBody, StandardCharsets.UTF_8); }
    }
}
