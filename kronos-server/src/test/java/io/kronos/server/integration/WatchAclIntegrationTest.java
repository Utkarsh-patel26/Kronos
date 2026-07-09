package io.kronos.server.integration;

import io.kronos.common.config.TokenEntry;
import io.kronos.common.model.NodeId;
import io.kronos.network.channel.NioServer;
import io.kronos.network.rpc.RpcDispatcher;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.raft.log.InMemoryRaftLog;
import io.kronos.server.auth.Permission;
import io.kronos.server.auth.PolicyRule;
import io.kronos.server.auth.RbacManager;
import io.kronos.server.http.HttpApiServer;
import io.kronos.server.kv.KvStateMachine;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Item 158 — Watch ACL enforcement.
 *
 * <p>Verifies that {@code GET /watch/{key}} enforces RBAC read permissions on the key
 * before registering any watch, using the same policy rules that govern
 * {@code GET /keys/{key}} reads. When RBAC is not installed, all watches are allowed.
 */
class WatchAclIntegrationTest {

    /** Token that holds READ permission on the {@code a/} key prefix. */
    private static final String READ_TOKEN    = "reader-token-with-a-prefix";
    /** Token that is valid for auth but has no RBAC binding (no permissions). */
    private static final String NO_PERM_TOKEN = "valid-token-no-rbac-binding";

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
        raftNode = new RaftNode(myId, List.of(), Map.of(), dispatcher,
            new InMemoryRaftLog(), tmpDir, 150, 300, 50, raftThread, sm);
        raftNode.start();
        nioThread.start();

        // Wait for single-node leader election
        long deadline = System.currentTimeMillis() + 3_000;
        while (raftNode.role() != RaftRole.LEADER && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        assertThat(raftNode.role())
            .as("single-node cluster must become leader").isEqualTo(RaftRole.LEADER);

        httpPort = freePort();
        // Both tokens pass authentication — RBAC decides what they may do.
        List<TokenEntry> tokens = List.of(
            new TokenEntry(READ_TOKEN,    0L),   // never-expiring
            new TokenEntry(NO_PERM_TOKEN, 0L));
        httpApi = new HttpApiServer(raftNode, sm, List.of(), Map.of(),
            "127.0.0.1", httpPort, false, null,
            8, null, null, Integer.MAX_VALUE, server, false, tokens);

        // Configure RBAC: 'reader' role has READ on /keys/a/ prefix.
        // READ_TOKEN is bound to 'reader'; NO_PERM_TOKEN has no binding.
        RbacManager rbac = new RbacManager(sm);
        rbac.putRole(raftNode, "reader",
            List.of(new PolicyRule("/keys/a/", Set.of(Permission.READ))));
        rbac.putBinding(raftNode, READ_TOKEN, "reader");
        httpApi.setRbacManager(rbac);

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
    // Authorised watch — token has READ on the key prefix
    // -----------------------------------------------------------------------

    @Test
    void watchOnPermittedKeyReturnsTimeoutNotForbidden() throws Exception {
        // READ_TOKEN has READ on /keys/a/ — watching a/foo should succeed.
        // With no key change in flight, we expect a timeout response.
        HttpURLConnection conn = open("GET", "/watch/a/foo?timeoutMs=500", READ_TOKEN);
        assertThat(conn.getResponseCode())
            .as("authorised watch should get 200 (timeout event), not 403")
            .isEqualTo(200);
        String body = readBody(conn);
        assertThat(body).contains("\"timeout\":true");
        assertThat(body).doesNotContain("forbidden");
    }

    // -----------------------------------------------------------------------
    // Unauthorised watch — token has no RBAC binding
    // -----------------------------------------------------------------------

    @Test
    void watchOnAnyKeyWithNoPermissionReturnsForbidden() throws Exception {
        // NO_PERM_TOKEN has no RBAC binding at all — any watch must be denied.
        HttpURLConnection conn = open("GET", "/watch/a/foo?timeoutMs=500", NO_PERM_TOKEN);
        assertThat(conn.getResponseCode())
            .as("unauthorised watch must return 403 Forbidden")
            .isEqualTo(403);
        String body = readErrorBody(conn);
        assertThat(body).contains("\"forbidden\"");
        assertThat(body).contains("a/foo");
    }

    @Test
    void watchOnKeyOutsidePermittedPrefixReturnsForbidden() throws Exception {
        // READ_TOKEN has READ on /keys/a/ but not on /keys/b/ — b/ watch is denied.
        HttpURLConnection conn = open("GET", "/watch/b/bar?timeoutMs=500", READ_TOKEN);
        assertThat(conn.getResponseCode())
            .as("watch outside permitted prefix must return 403")
            .isEqualTo(403);
        String body = readErrorBody(conn);
        assertThat(body).contains("\"forbidden\"");
        assertThat(body).contains("b/bar");
    }

    @Test
    void aclCheckHappensBeforeWatchRegistration() throws Exception {
        // Issuing a watch on a/key without auth should get 403 immediately,
        // not a long-poll timeout — confirming the check is pre-registration.
        long start = System.currentTimeMillis();
        HttpURLConnection conn = open("GET", "/watch/a/key?timeoutMs=9000", NO_PERM_TOKEN);
        int status = conn.getResponseCode();
        long elapsed = System.currentTimeMillis() - start;
        assertThat(status).isEqualTo(403);
        // The 403 must arrive far sooner than the 9-second watch timeout — the
        // ACL check must not park the worker thread in the long-poll loop first.
        assertThat(elapsed).isLessThan(5_000L);
    }

    // -----------------------------------------------------------------------
    // No RBAC installed — open cluster behaviour unchanged
    // -----------------------------------------------------------------------

    @Test
    void watchWithoutRbacInstalledAllowsAllRequests() throws Exception {
        // Spin up a second server with the same tokens but NO setRbacManager call.
        // Both tokens must pass the watch ACL check when rbacManager is null.
        int openPort = freePort();
        KvStateMachine sm2 = new KvStateMachine();
        // Use a fresh temp directory so node 'n2' does not see node 'n1's persisted state.
        Path dir2 = Files.createTempDirectory("kronos-watch-acl-open-");
        RpcDispatcher dispatcher2 = new RpcDispatcher(raftThread);
        NioServer nio2 = new NioServer("127.0.0.1", 0, dispatcher2::dispatch);
        dispatcher2.setWriter(nio2::enqueueWrite);
        Thread nioThread2 = new Thread(nio2, "nio-n2");
        nioThread2.setDaemon(true);
        RaftNode raft2 = new RaftNode(NodeId.of("n2"), List.of(), Map.of(),
            dispatcher2, new InMemoryRaftLog(), dir2, 150, 300, 50, raftThread, sm2);
        raft2.start();
        nioThread2.start();

        // Wait for n2 to become leader too
        long dl2 = System.currentTimeMillis() + 3_000;
        while (raft2.role() != RaftRole.LEADER && System.currentTimeMillis() < dl2) {
            Thread.sleep(20);
        }

        HttpApiServer openApi = new HttpApiServer(raft2, sm2, List.of(), Map.of(),
            "127.0.0.1", openPort, false, null,
            8, null, null, Integer.MAX_VALUE, nio2, false,
            List.of(new TokenEntry(READ_TOKEN, 0L), new TokenEntry(NO_PERM_TOKEN, 0L)));
        // No setRbacManager — open cluster
        openApi.start();
        try {
            // Both tokens must be allowed when RBAC is not installed.
            // A watch on an idle key times out and returns 200; it must never return 403.
            HttpURLConnection c1 = open(openPort, "GET", "/watch/a/foo?timeoutMs=300", READ_TOKEN);
            assertThat(c1.getResponseCode())
                .as("open cluster with valid token must not 403")
                .isNotEqualTo(403);

            HttpURLConnection c2 = open(openPort, "GET", "/watch/a/foo?timeoutMs=300", NO_PERM_TOKEN);
            assertThat(c2.getResponseCode())
                .as("open cluster with any valid token must not 403")
                .isNotEqualTo(403);
        } finally {
            openApi.stop();
            raft2.stop();
            nio2.close();
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private HttpURLConnection open(String method, String path, String token)
            throws IOException {
        return open(httpPort, method, path, token);
    }

    private HttpURLConnection open(int port, String method, String path, String token)
            throws IOException {
        HttpURLConnection conn = (HttpURLConnection)
            URI.create("http://127.0.0.1:" + port + path).toURL().openConnection();
        conn.setRequestMethod(method);
        conn.setConnectTimeout(3_000);
        conn.setReadTimeout(15_000);
        conn.setInstanceFollowRedirects(false);
        if (token != null) {
            conn.setRequestProperty("Authorization", "Bearer " + token);
        }
        return conn;
    }

    private static String readBody(HttpURLConnection conn) throws IOException {
        try (InputStream is = conn.getInputStream()) {
            return new String(is.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static String readErrorBody(HttpURLConnection conn) throws IOException {
        InputStream es = conn.getErrorStream();
        if (es == null) {
            return "";
        }
        try (es) {
            return new String(es.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            s.setReuseAddress(true);
            return s.getLocalPort();
        }
    }
}
