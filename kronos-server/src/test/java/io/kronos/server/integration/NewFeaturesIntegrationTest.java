package io.kronos.server.integration;

import io.kronos.common.model.NodeId;
import io.kronos.network.channel.NioServer;
import io.kronos.network.protocol.Frame;
import io.kronos.network.protocol.FrameDecoder;
import io.kronos.network.protocol.FrameEncoder;
import io.kronos.network.protocol.MessageType;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.raft.log.InMemoryRaftLog;
import io.kronos.network.rpc.RpcDispatcher;
import io.kronos.server.binary.BinaryProtocolServer;
import io.kronos.server.http.HttpApiServer;
import io.kronos.server.kv.KvStateMachine;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static org.assertj.core.api.Assertions.assertThat;

class NewFeaturesIntegrationTest {

    @TempDir
    Path tmpDir;

    private NioServer                server;
    private RaftNode                 raftNode;
    private HttpApiServer            httpApi;
    private BinaryProtocolServer     binaryServer;
    private ScheduledExecutorService raftThread;
    private int                      httpPort;
    private int                      binaryPort;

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

        raftNode = new RaftNode(myId, List.of(), Map.of(), dispatcher,
            log, tmpDir,
            150, 300, 50, raftThread, sm);

        raftNode.start();
        nioThread.start();

        long deadline = System.currentTimeMillis() + 3000;
        while (raftNode.role() != RaftRole.LEADER && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        assertThat(raftNode.role()).isEqualTo(RaftRole.LEADER);

        httpPort = findFreePort();
        httpApi = new HttpApiServer(raftNode, sm, List.of(), Map.of(), httpPort);
        httpApi.start();

        binaryPort = findFreePort();
        binaryServer = new BinaryProtocolServer("127.0.0.1", binaryPort, raftNode, sm);
        binaryServer.start();
    }

    @AfterEach
    void tearDown() {
        if (httpApi != null) httpApi.stop();
        if (binaryServer != null) binaryServer.stop();
        if (raftNode != null) raftNode.stop();
        if (server != null) server.stop();
        if (raftThread != null) raftThread.shutdown();
    }

    private int findFreePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private String get(String path) throws Exception {
        URI uri = URI.create("http://127.0.0.1:" + httpPort + path);
        HttpURLConnection conn = (HttpURLConnection) uri.toURL().openConnection();
        conn.setRequestMethod("GET");
        int code = conn.getResponseCode();
        if (code != 200) {
            throw new IOException("HTTP error " + code + ": " + new String(conn.getErrorStream().readAllBytes(), StandardCharsets.UTF_8));
        }
        return new String(conn.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    }

    private String post(String path, String body) throws Exception {
        URI uri = URI.create("http://127.0.0.1:" + httpPort + path);
        HttpURLConnection conn = (HttpURLConnection) uri.toURL().openConnection();
        conn.setRequestMethod("POST");
        conn.setDoOutput(true);
        conn.getOutputStream().write(body.getBytes(StandardCharsets.UTF_8));
        int code = conn.getResponseCode();
        if (code != 200) {
            throw new IOException("HTTP error " + code + ": " + new String(conn.getErrorStream().readAllBytes(), StandardCharsets.UTF_8));
        }
        return new String(conn.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    }

    @Test
    void testEtcdCompatibleGateway() throws Exception {
        // 1. POST /v3/kv/put
        String putBody = "{\"key\":\"dGVzdC1rZXk=\",\"value\":\"dGVzdC12YWx1ZQ==\"}"; // test-key, test-value
        String putResp = post("/v3/kv/put", putBody);
        assertThat(putResp).contains("revision");

        // 2. POST /v3/kv/range
        String rangeBody = "{\"key\":\"dGVzdC1rZXk=\"}";
        String rangeResp = post("/v3/kv/range", rangeBody);
        assertThat(rangeResp).contains("dGVzdC12YWx1ZQ=="); // test-value in base64

        // 3. POST /v3/kv/deleterange
        String delResp = post("/v3/kv/deleterange", rangeBody);
        assertThat(delResp).contains("\"deleted\":1");
    }

    @Test
    void testFollowerStream() throws Exception {
        // Perform a write
        String putBody = "{\"key\":\"dGVzdC1rZXk=\",\"value\":\"dGVzdC12YWx1ZQ==\"}";
        post("/v3/kv/put", putBody);

        // Fetch stream
        URI uri = URI.create("http://127.0.0.1:" + httpPort + "/cluster/follower-stream?fromIndex=1");
        HttpURLConnection conn = (HttpURLConnection) uri.toURL().openConnection();
        conn.setRequestMethod("GET");
        assertThat(conn.getResponseCode()).isEqualTo(200);
        try (java.io.BufferedReader reader = new java.io.BufferedReader(new java.io.InputStreamReader(conn.getInputStream(), StandardCharsets.UTF_8))) {
            String line = reader.readLine();
            assertThat(line).contains("payload").contains("term");
        }
        conn.disconnect();
    }

    @Test
    void testServerSideScripting() throws Exception {
        // Script: pushes val, pushes key, PUTs it. Then gets it.
        String script = "\"hello\" \"my-key\" PUT \"my-key\" GET";
        String scriptResp = post("/admin/script", script);
        assertThat(scriptResp).contains("\"ok\":true");

        // Retrieve my-key
        String rangeBody = "{\"key\":\"bXkta2V5\"}"; // my-key in base64
        String rangeResp = post("/v3/kv/range", rangeBody);
        assertThat(rangeResp).contains("aGVsbG8="); // hello in base64
    }

    @Test
    void testBinaryClientProtocol() throws Exception {
        try (Socket socket = new Socket("127.0.0.1", binaryPort)) {
            OutputStream os = socket.getOutputStream();
            InputStream is = socket.getInputStream();

            // 1. Send CLIENT_PUT_REQUEST
            // Body format: [UTF key][4-byte value length][value bytes]
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream dos = new DataOutputStream(baos);
            dos.writeUTF("binary-key");
            byte[] valueBytes = "binary-val".getBytes(StandardCharsets.UTF_8);
            dos.writeInt(valueBytes.length);
            dos.write(valueBytes);
            dos.flush();
            byte[] putBody = baos.toByteArray();

            Frame putReq = new Frame(MessageType.CLIENT_PUT_REQUEST, 1, putBody);
            ByteBuffer sendBuf = FrameEncoder.encode(putReq);
            os.write(sendBuf.array(), sendBuf.arrayOffset() + sendBuf.position(), sendBuf.remaining());
            os.flush();

            // Read response
            byte[] header = new byte[12];
            is.readNBytes(header, 0, 12);
            ByteBuffer hBuf = ByteBuffer.wrap(header);
            hBuf.getShort(); // magic
            hBuf.getShort(); // type / version
            hBuf.getInt();   // reqId
            int bodyLen = hBuf.getInt();
            byte[] rest = new byte[bodyLen];
            is.readNBytes(rest, 0, bodyLen);

            Frame resp = FrameDecoder.decode(ByteBuffer.wrap(concat(header, rest))).get(0);
            assertThat(resp.type()).isEqualTo(MessageType.CLIENT_PUT_RESPONSE);
            assertThat(new String(resp.body(), StandardCharsets.UTF_8)).isEqualTo("OK");
        }
    }

    private byte[] concat(byte[] a, byte[] b) {
        byte[] c = new byte[a.length + b.length];
        System.arraycopy(a, 0, c, 0, a.length);
        System.arraycopy(b, 0, c, a.length, b.length);
        return c;
    }
}
