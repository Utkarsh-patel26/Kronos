package io.kronos.server.integration;

import io.kronos.common.model.NodeId;
import io.kronos.network.channel.NioServer;
import io.kronos.network.rpc.RpcDispatcher;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.raft.log.InMemoryRaftLog;
import io.kronos.server.http.HttpApiServer;
import io.kronos.server.kv.KvStateMachine;
import io.kronos.server.sharding.MultiRaftCoordinator;
import io.kronos.server.sharding.ShardRouter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end multi-raft routing tests (Item 45/118/119, now wired).
 *
 * <p>Prior to this change, {@code MultiRaftCoordinator}/{@code ShardRouter} existed
 * but were never instantiated by {@code NodeBootstrap}, so Kronos was a single-Raft-
 * group store no matter how the sharding classes were configured. This test spins up
 * two fully independent single-node Raft groups (each is its own trivial "cluster" —
 * a single node with no peers wins its own election immediately) representing shard 0
 * and shard 1, wires each one's {@link HttpApiServer} with
 * {@link HttpApiServer#enableMultiRaft} exactly as {@code NodeBootstrap} now does, and
 * verifies over real HTTP requests that:
 * <ul>
 *   <li>a key that hashes to a node's own shard is served locally, with no change
 *       in behavior from a non-sharded deployment;</li>
 *   <li>a key that hashes to a different shard is 307-redirected to that shard's
 *       configured address, with the correct shard id and Location header;</li>
 *   <li>following that redirect against the owning shard's node succeeds; and</li>
 *   <li>{@code GET /shards} reports accurate local shard placement.</li>
 * </ul>
 */
class ShardingIntegrationTest {

    private static final int SHARD_COUNT = 2;

    @TempDir
    Path tmpDir;

    private ShardNode node0;
    private ShardNode node1;

    /** One independent single-node Raft "shard" plus its HTTP API. */
    private static final class ShardNode {
        NioServer server;
        RaftNode raftNode;
        HttpApiServer httpApi;
        ScheduledExecutorService raftThread;
        KvStateMachine sm;
        int httpPort;
        int shardId;

        void stop() {
            try { httpApi.stop();  } catch (Exception ignored) { /* best effort */ }
            try { raftNode.stop(); } catch (Exception ignored) { /* best effort */ }
            try { server.close();  } catch (Exception ignored) { /* best effort */ }
            raftThread.shutdownNow();
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        node0 = bootShardNode("shard0-node", tmpDir.resolve("shard0"));
        node1 = bootShardNode("shard1-node", tmpDir.resolve("shard1"));

        // Shard placement is an operator decision (like which process gets which
        // group.id) — assign node0 to shard 0 and node1 to shard 1 explicitly.
        node0.shardId = 0;
        node1.shardId = 1;

        Map<Integer, List<String>> addresses = Map.of(
            0, List.of("127.0.0.1:" + node0.httpPort),
            1, List.of("127.0.0.1:" + node1.httpPort));

        wireMultiRaft(node0, addresses);
        wireMultiRaft(node1, addresses);
    }

    @AfterEach
    void tearDown() {
        if (node0 != null) node0.stop();
        if (node1 != null) node1.stop();
    }

    // -------------------------------------------------------------------
    // Tests
    // -------------------------------------------------------------------

    @Test
    void keyBelongingToLocalShardIsServedDirectly() throws Exception {
        String key = keyForShard(0);

        HttpResponse put = request(node0.httpPort, "PUT", "/keys/" + key, "v1".getBytes());
        assertThat(put.status).isEqualTo(200);

        HttpResponse get = request(node0.httpPort, "GET", "/keys/" + key, null);
        assertThat(get.status).isEqualTo(200);
        assertThat(new String(get.body, StandardCharsets.UTF_8)).isEqualTo("v1");
    }

    @Test
    void keyBelongingToRemoteShardIsRedirectedWithCorrectShardId() throws Exception {
        String key = keyForShard(1);

        HttpResponse put = request(node0.httpPort, "PUT", "/keys/" + key, "v1".getBytes());
        assertThat(put.status).isEqualTo(307);
        assertThat(put.shardIdHeader).isEqualTo("1");
        assertThat(put.locationHeader)
            .contains("127.0.0.1:" + node1.httpPort)
            .contains("/keys/" + key);
    }

    @Test
    void followingTheRedirectToTheOwningShardSucceeds() throws Exception {
        String key = keyForShard(1);

        // Misrouted PUT against node0 (shard 0) redirects...
        HttpResponse redirect = request(node0.httpPort, "PUT", "/keys/" + key, "v1".getBytes());
        assertThat(redirect.status).isEqualTo(307);

        // ...following it to node1 (shard 1) succeeds, exactly as a client (or the
        // CLI's existing leader-redirect follower) would do.
        HttpResponse put = request(node1.httpPort, "PUT", "/keys/" + key, "v1".getBytes());
        assertThat(put.status).isEqualTo(200);

        HttpResponse get = request(node1.httpPort, "GET", "/keys/" + key, null);
        assertThat(get.status).isEqualTo(200);
        assertThat(new String(get.body, StandardCharsets.UTF_8)).isEqualTo("v1");

        // The key never touched shard 0's state machine.
        assertThat(node0.sm.get(key)).isNull();
        assertThat(node1.sm.get(key)).isNotNull();
    }

    @Test
    void getForRemoteShardKeyIsAlsoRedirected() throws Exception {
        String key = keyForShard(1);
        request(node1.httpPort, "PUT", "/keys/" + key, "hello".getBytes());

        HttpResponse get = request(node0.httpPort, "GET", "/keys/" + key, null);
        assertThat(get.status).isEqualTo(307);
        assertThat(get.shardIdHeader).isEqualTo("1");
    }

    @Test
    void shardsEndpointReportsLocalPlacement() throws Exception {
        HttpResponse shards0 = request(node0.httpPort, "GET", "/shards", null);
        assertThat(shards0.status).isEqualTo(200);
        String body0 = new String(shards0.body, StandardCharsets.UTF_8);
        assertThat(body0).contains("\"shardCount\":2");
        assertThat(body0).contains("\"localShards\":[0]");

        HttpResponse shards1 = request(node1.httpPort, "GET", "/shards", null);
        String body1 = new String(shards1.body, StandardCharsets.UTF_8);
        assertThat(body1).contains("\"localShards\":[1]");
    }

    @Test
    void casOnRemoteShardKeyIsRedirected() throws Exception {
        String key = keyForShard(1);
        // POST /keys/{key}/cas must strip the /cas suffix before hashing so it
        // routes to the same shard as a plain PUT/GET on that key.
        HttpResponse cas = requestJson(node0.httpPort, "POST", "/keys/" + key + "/cas",
            "{\"expected\":null,\"newValue\":\"" + java.util.Base64.getEncoder()
                .encodeToString("v".getBytes(StandardCharsets.UTF_8)) + "\"}");
        assertThat(cas.status).isEqualTo(307);
        assertThat(cas.shardIdHeader).isEqualTo("1");
    }

    // -------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------

    /** Finds a sample key that deterministically hashes to the requested shard. */
    private static String keyForShard(int wantShard) {
        ShardRouter probe = new ShardRouter();
        probe.configureHashSharding(SHARD_COUNT);
        for (int i = 0; i < 10_000; i++) {
            String candidate = "k" + i;
            if (probe.shardFor(candidate) == wantShard) {
                return candidate;
            }
        }
        throw new AssertionError("could not find a sample key for shard " + wantShard);
    }

    private static void wireMultiRaft(ShardNode node, Map<Integer, List<String>> addresses)
            throws IOException {
        ShardRouter router = new ShardRouter();
        router.configureHashSharding(SHARD_COUNT);
        MultiRaftCoordinator coordinator =
            new MultiRaftCoordinator(NodeId.of("node" + node.shardId), router);
        coordinator.registerShard(node.shardId, node.raftNode, node.sm);
        node.httpApi.enableMultiRaft(coordinator, addresses);
    }

    private ShardNode bootShardNode(String nodeIdStr, Path dataDir) throws Exception {
        ShardNode node = new ShardNode();
        NodeId myId = NodeId.of(nodeIdStr);

        node.raftThread = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "raft-" + nodeIdStr);
            t.setDaemon(true);
            return t;
        });

        RpcDispatcher dispatcher = new RpcDispatcher(node.raftThread);
        node.server = new NioServer("127.0.0.1", 0, dispatcher::dispatch);
        dispatcher.setWriter(node.server::enqueueWrite);

        Thread nioThread = new Thread(node.server, "nio-" + nodeIdStr);
        nioThread.setDaemon(true);

        node.sm = new KvStateMachine();
        InMemoryRaftLog log = new InMemoryRaftLog();

        node.raftNode = new RaftNode(myId, List.of(), Map.of(), dispatcher,
            log, dataDir, 150, 300, 50, node.raftThread, node.sm);

        node.raftNode.start();
        nioThread.start();

        long deadline = System.currentTimeMillis() + 3000;
        while (node.raftNode.role() != RaftRole.LEADER && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        assertThat(node.raftNode.role())
            .as("single-node shard must become leader of its own group").isEqualTo(RaftRole.LEADER);

        node.httpPort = findFreePort();
        node.httpApi = new HttpApiServer(node.raftNode, node.sm, List.of(), Map.of(), node.httpPort);
        node.httpApi.start();
        return node;
    }

    private static int findFreePort() throws IOException {
        try (java.net.ServerSocket s = new java.net.ServerSocket(0)) {
            s.setReuseAddress(true);
            return s.getLocalPort();
        }
    }

    private static HttpResponse request(int port, String method, String path, byte[] body)
            throws IOException {
        HttpURLConnection conn = (HttpURLConnection)
            URI.create("http://127.0.0.1:" + port + path).toURL().openConnection();
        conn.setRequestMethod(method);
        conn.setConnectTimeout(3000);
        conn.setReadTimeout(10_000);
        conn.setInstanceFollowRedirects(false);
        if (body != null && body.length > 0) {
            conn.setDoOutput(true);
            try (OutputStream os = conn.getOutputStream()) {
                os.write(body);
            }
        }
        return readResponse(conn);
    }

    private static HttpResponse requestJson(int port, String method, String path, String jsonBody)
            throws IOException {
        HttpURLConnection conn = (HttpURLConnection)
            URI.create("http://127.0.0.1:" + port + path).toURL().openConnection();
        conn.setRequestMethod(method);
        conn.setConnectTimeout(3000);
        conn.setReadTimeout(10_000);
        conn.setInstanceFollowRedirects(false);
        conn.setRequestProperty("Content-Type", "application/json");
        conn.setDoOutput(true);
        try (OutputStream os = conn.getOutputStream()) {
            os.write(jsonBody.getBytes(StandardCharsets.UTF_8));
        }
        return readResponse(conn);
    }

    private static HttpResponse readResponse(HttpURLConnection conn) throws IOException {
        int status = conn.getResponseCode();
        InputStream is = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
        byte[] body = is == null ? new byte[0] : is.readAllBytes();
        // getHeaderField is case-insensitive per HttpURLConnection's contract, unlike
        // the raw map from getHeaderFields(), whose key casing is not guaranteed.
        return new HttpResponse(status, body,
            conn.getHeaderField("X-Shard-Id"), conn.getHeaderField("Location"));
    }

    private record HttpResponse(int status, byte[] body, String shardIdHeader, String locationHeader) {}
}
