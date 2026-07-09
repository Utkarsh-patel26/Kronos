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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Bearer-token authentication tests (improvement.md items 26, 28, 109). Each test
 * stands up a single-node cluster with an HTTP API configured with a token.
 */
class HttpAuthIntegrationTest {

    private static final String TOKEN = "s3cr3t-token";

    @TempDir
    Path tmpDir;

    private NioServer                server;
    private RaftNode                 raftNode;
    private HttpApiServer            httpApi;
    private ScheduledExecutorService raftThread;
    private int                      httpPort;

    private void start(boolean loopbackReadonlyExempt) throws Exception {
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
        raftNode = new RaftNode(myId, List.of(), Map.of(), dispatcher,
            new InMemoryRaftLog(), tmpDir, 150, 300, 50, raftThread, sm);
        raftNode.start();
        nioThread.start();

        long deadline = System.currentTimeMillis() + 3000;
        while (raftNode.role() != RaftRole.LEADER && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        assertThat(raftNode.role()).isEqualTo(RaftRole.LEADER);

        httpPort = freePort();
        // Innermost full constructor so we can set the token, debug action, and the
        // loopback-readonly exemption flag.
        httpApi = new HttpApiServer(raftNode, sm, List.of(), Map.of(),
            "127.0.0.1", httpPort, true, () -> { },
            8, TOKEN, null, Integer.MAX_VALUE, server, loopbackReadonlyExempt);
        httpApi.start();
    }

    @AfterEach
    void tearDown() {
        try { httpApi.stop();  } catch (Exception ignored) { }
        try { raftNode.stop(); } catch (Exception ignored) { }
        try { server.close();  } catch (Exception ignored) { }
        if (raftThread != null) {
            raftThread.shutdownNow();
        }
    }

    // -----------------------------------------------------------------------
    // Item 26 — mutating + read endpoints require the token
    // -----------------------------------------------------------------------

    @Test
    void putWithoutTokenIsRejected() throws Exception {
        start(false);
        assertThat(req("PUT", "/keys/k", "v".getBytes(), null).status).isEqualTo(401);
    }

    @Test
    void putWithCorrectTokenSucceeds() throws Exception {
        start(false);
        assertThat(req("PUT", "/keys/k", "v".getBytes(), bearer(TOKEN)).status).isEqualTo(200);
    }

    @Test
    void putWithWrongTokenIsRejected() throws Exception {
        start(false);
        assertThat(req("PUT", "/keys/k", "v".getBytes(), bearer("nope")).status).isEqualTo(401);
    }

    @Test
    void readEndpointsRequireTokenByDefault() throws Exception {
        start(false);
        assertThat(req("GET", "/metrics", null, null).status).isEqualTo(401);
        assertThat(req("GET", "/cluster", null, null).status).isEqualTo(401);
        assertThat(req("GET", "/keys", null, null).status).isEqualTo(401);
        // With the token they are reachable.
        assertThat(req("GET", "/metrics", null, bearer(TOKEN)).status).isEqualTo(200);
    }

    @Test
    void healthAndReadyNeverRequireToken() throws Exception {
        start(false);
        assertThat(req("GET", "/health", null, null).status).isEqualTo(200);
        // /ready is 200 (leader) or 503 (no leader) — never 401.
        assertThat(req("GET", "/ready", null, null).status).isNotEqualTo(401);
    }

    // -----------------------------------------------------------------------
    // Item 28 — /debug requires the token even when debug is enabled
    // -----------------------------------------------------------------------

    @Test
    void debugRequiresTokenEvenWhenEnabled() throws Exception {
        start(false);
        assertThat(req("POST", "/debug/kill", new byte[0], null).status).isEqualTo(401);
    }

    // -----------------------------------------------------------------------
    // Item 109 — loopback read-only exemption
    // -----------------------------------------------------------------------

    @Test
    void loopbackReadExemptWhenEnabled() throws Exception {
        start(true);
        // GET from loopback (the test connects to 127.0.0.1) is exempt.
        assertThat(req("GET", "/metrics", null, null).status).isEqualTo(200);
        assertThat(req("GET", "/cluster", null, null).status).isEqualTo(200);
    }

    @Test
    void loopbackExemptionDoesNotCoverMutations() throws Exception {
        start(true);
        // A write from loopback is still rejected without the token — only reads are exempt.
        assertThat(req("PUT", "/keys/k", "v".getBytes(), null).status).isEqualTo(401);
    }

    @Test
    void loopbackExemptionDoesNotCoverDebug() throws Exception {
        start(true);
        // /debug is POST, so the read-only exemption never applies.
        assertThat(req("POST", "/debug/kill", new byte[0], null).status).isEqualTo(401);
    }

    // -----------------------------------------------------------------------

    private HttpResponse req(String method, String path, byte[] body, String authHeader)
            throws IOException {
        HttpURLConnection conn = (HttpURLConnection)
            URI.create("http://127.0.0.1:" + httpPort + path).toURL().openConnection();
        conn.setRequestMethod(method);
        conn.setConnectTimeout(3000);
        conn.setReadTimeout(10_000);
        conn.setInstanceFollowRedirects(false);
        if (authHeader != null) {
            conn.setRequestProperty("Authorization", authHeader);
        }
        if (body != null && body.length > 0) {
            conn.setDoOutput(true);
            try (OutputStream os = conn.getOutputStream()) {
                os.write(body);
            }
        }
        int status = conn.getResponseCode();
        return new HttpResponse(status);
    }

    private static String bearer(String token) {
        return "Bearer " + token;
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            s.setReuseAddress(true);
            return s.getLocalPort();
        }
    }

    record HttpResponse(int status) { }
}
