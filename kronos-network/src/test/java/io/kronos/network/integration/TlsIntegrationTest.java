package io.kronos.network.integration;

import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;
import io.kronos.common.model.Term;
import io.kronos.network.channel.NioServer;
import io.kronos.network.codec.InstallSnapshotCodec;
import io.kronos.network.codec.RequestVoteCodec;
import io.kronos.network.protocol.MessageType;
import io.kronos.network.rpc.RpcChannel;
import io.kronos.network.rpc.RpcDispatcher;
import io.kronos.network.rpc.message.InstallSnapshotRequest;
import io.kronos.network.rpc.message.InstallSnapshotResponse;
import io.kronos.network.rpc.message.RequestVoteRequest;
import io.kronos.network.rpc.message.RequestVoteResponse;
import io.kronos.network.tls.TlsContextProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Item 163 (wired) — end-to-end proof that the SSLEngine duty cycle in
 * {@code NioServer}/{@code TlsChannel} actually establishes a TLS session and
 * carries real Raft RPC frames over it, using the exact same {@link RpcChannel}
 * production code path as {@link NetworkIntegrationTest} (not a hand-rolled
 * test-only transport). Prior to this change, {@code TlsContextProvider} was
 * real but {@code NioServer} never read/wrote through an {@code SSLEngine} at
 * all — TLS configuration was accepted and silently had no effect on the wire.
 */
class TlsIntegrationTest {

    private static final String LOOPBACK = "127.0.0.1";
    private static final String KEYSTORE_PASSWORD = "changeit";

    @TempDir
    Path tmpDir;

    private NioServer        serverA;
    private NioServer        serverB;
    private RpcDispatcher    dispatcherA;
    private Thread           threadA;
    private Thread           threadB;
    private ExecutorService  executor;
    private ScheduledExecutorService scheduler;
    private Path              keystorePath;

    @BeforeEach
    void setUp() throws Exception {
        keystorePath = tmpDir.resolve("node.jks");
        generateSelfSignedKeystore(keystorePath, KEYSTORE_PASSWORD);

        executor  = Executors.newCachedThreadPool();
        scheduler = Executors.newSingleThreadScheduledExecutor();

        dispatcherA = new RpcDispatcher(executor);
        serverA = new NioServer(LOOPBACK, 0, dispatcherA::dispatch);
        dispatcherA.setWriter(serverA::enqueueWrite);

        serverB = new NioServer(LOOPBACK, 0, (f, ctx) -> {});

        threadA = new Thread(serverA, "tls-srv-a");
        threadB = new Thread(serverB, "tls-srv-b");
        threadA.setDaemon(true);
        threadB.setDaemon(true);
        threadA.start();
        threadB.start();
    }

    @AfterEach
    void tearDown() throws IOException {
        serverA.close();
        serverB.close();
        threadA.interrupt();
        threadB.interrupt();
        executor.shutdownNow();
        scheduler.shutdownNow();
    }

    // -----------------------------------------------------------------------

    @Test
    void handshakeCompletesAndFramesRoundTripOverTls() throws Exception {
        serverA.setTlsContextProvider(newProvider());

        dispatcherA.register(MessageType.REQUEST_VOTE_REQUEST, body -> {
            RequestVoteRequest req = RequestVoteCodec.decodeRequest(body);
            return RequestVoteCodec.encodeResponse(new RequestVoteResponse(req.term(), true));
        });

        RpcChannel ch = tlsChannel(NodeId.of("a"), serverA.localPort());

        RequestVoteRequest req = new RequestVoteRequest(
            Term.of(3), NodeId.of("b"), LogIndex.of(5), Term.of(2));
        RequestVoteResponse resp = ch.send(
            MessageType.REQUEST_VOTE_REQUEST,
            RequestVoteCodec.encodeRequest(req),
            frame -> RequestVoteCodec.decodeResponse(frame.body())
        ).get(5, TimeUnit.SECONDS);

        assertThat(resp.voteGranted()).isTrue();
        assertThat(resp.term()).isEqualTo(Term.of(3));
    }

    @Test
    void multipleFramesRoundTripOverTheSameTlsSession() throws Exception {
        serverA.setTlsContextProvider(newProvider());

        dispatcherA.register(MessageType.REQUEST_VOTE_REQUEST, body -> {
            RequestVoteRequest req = RequestVoteCodec.decodeRequest(body);
            return RequestVoteCodec.encodeResponse(new RequestVoteResponse(req.term(), true));
        });

        RpcChannel ch = tlsChannel(NodeId.of("a"), serverA.localPort());

        for (int i = 1; i <= 10; i++) {
            RequestVoteRequest req = new RequestVoteRequest(
                Term.of(i), NodeId.of("b"), LogIndex.of(i), Term.of(i));
            RequestVoteResponse resp = ch.send(
                MessageType.REQUEST_VOTE_REQUEST,
                RequestVoteCodec.encodeRequest(req),
                frame -> RequestVoteCodec.decodeResponse(frame.body())
            ).get(5, TimeUnit.SECONDS);
            assertThat(resp.term()).isEqualTo(Term.of(i));
        }
    }

    @Test
    void frameLargerThanInitialBuffersRoundTripsOverTls() throws Exception {
        // Exercises TlsChannel's growable netIn buffer and ConnectionContext's
        // growable app-read buffer together — the decrypted payload alone
        // exceeds the 64 KiB initial application read buffer.
        serverA.setTlsContextProvider(newProvider());

        byte[] bigPayload = new byte[400 * 1024];
        for (int i = 0; i < bigPayload.length; i++) {
            bigPayload[i] = (byte) (i * 31);
        }

        dispatcherA.register(MessageType.INSTALL_SNAPSHOT_REQUEST, body -> {
            InstallSnapshotRequest req = InstallSnapshotCodec.decodeRequest(body);
            assertThat(req.data()).isEqualTo(bigPayload);
            return InstallSnapshotCodec.encodeResponse(
                new InstallSnapshotResponse(req.term(), true));
        });

        RpcChannel ch = tlsChannel(NodeId.of("a"), serverA.localPort());

        InstallSnapshotRequest req = new InstallSnapshotRequest(
            Term.of(9), NodeId.of("leader"),
            LogIndex.of(500), Term.of(8),
            0, bigPayload, true);

        InstallSnapshotResponse resp = ch.send(
            MessageType.INSTALL_SNAPSHOT_REQUEST,
            InstallSnapshotCodec.encodeRequest(req),
            frame -> InstallSnapshotCodec.decodeResponse(frame.body())
        ).get(10, TimeUnit.SECONDS);

        assertThat(resp.term()).isEqualTo(Term.of(9));
        assertThat(resp.success()).isTrue();
    }

    @Test
    void plaintextClientCannotTalkToATlsOnlyServer() throws Exception {
        // Proves TLS is actually enforced on the wire, not merely configured and
        // ignored: a client that never attaches an SSLEngine sends the RequestVote
        // frame's raw bytes as if they were a TLS record. The server's SSLEngine
        // rejects them and the connection is torn down — the call must not
        // succeed as if the frame had been understood in plaintext.
        serverA.setTlsContextProvider(newProvider());

        dispatcherA.register(MessageType.REQUEST_VOTE_REQUEST, body ->
            RequestVoteCodec.encodeResponse(new RequestVoteResponse(Term.of(1), true)));

        // Plain (non-TLS) RpcChannel — same production class, just no TLS provider.
        RpcChannel plainChannel = new RpcChannel(NodeId.of("a"), LOOPBACK, serverA.localPort(),
            serverB, scheduler);
        plainChannel.connect();
        long deadline = System.currentTimeMillis() + 5000;
        while (!plainChannel.isConnected() && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        assertThat(plainChannel.isConnected())
            .as("plaintext TCP connect should still succeed — only the TLS record layer rejects it")
            .isTrue();

        RequestVoteRequest req = new RequestVoteRequest(
            Term.of(1), NodeId.of("b"), LogIndex.ZERO, Term.ZERO);

        assertThatThrownBy(() ->
            plainChannel.send(
                MessageType.REQUEST_VOTE_REQUEST,
                RequestVoteCodec.encodeRequest(req),
                frame -> RequestVoteCodec.decodeResponse(frame.body())
            ).get(3, TimeUnit.SECONDS)
        ).isInstanceOfAny(ExecutionException.class, TimeoutException.class);
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private TlsContextProvider newProvider() throws Exception {
        // Same self-signed cert used as both keystore and truststore — this is
        // the standard trick for a single-cert mutual-TLS test fixture (the
        // trust manager reads certificates out of any keystore entry, including
        // a PrivateKeyEntry's own chain).
        return new TlsContextProvider(
            keystorePath.toString(), KEYSTORE_PASSWORD, keystorePath.toString(), 3600L);
    }

    private RpcChannel tlsChannel(NodeId peerId, int targetPort) throws Exception {
        RpcChannel ch = new RpcChannel(peerId, LOOPBACK, targetPort, serverB, scheduler);
        ch.setTlsContextProvider(newProvider());
        ch.connect();
        // isConnected() only reflects TCP-level connect() completion, not TLS
        // handshake completion — that's fine: send() below queues the frame in
        // plaintext form and NioServer only wraps/flushes it once the handshake
        // finishes, so waiting here just avoids racing RpcChannel.send()'s
        // "not connected" guard against the async connect dispatch.
        long deadline = System.currentTimeMillis() + 5000;
        while (!ch.isConnected() && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        assertThat(ch.isConnected())
            .as("RpcChannel to port %d should be TCP-connected within 5s", targetPort)
            .isTrue();
        return ch;
    }

    /**
     * Generates a throwaway self-signed RSA keypair/certificate into a JKS
     * keystore via the {@code keytool} binary bundled with every JDK — avoids
     * depending on internal {@code sun.security.*} APIs or an external crypto
     * library just to produce a test fixture.
     */
    private static void generateSelfSignedKeystore(Path path, String password) throws Exception {
        String javaHome = System.getProperty("java.home");
        boolean windows = System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT)
            .contains("win");
        String keytool = javaHome + File.separator + "bin" + File.separator
            + (windows ? "keytool.exe" : "keytool");

        ProcessBuilder pb = new ProcessBuilder(
            keytool, "-genkeypair",
            "-alias", "kronos-test",
            "-keyalg", "RSA", "-keysize", "2048",
            "-validity", "3650",
            "-keystore", path.toString(),
            "-storepass", password,
            "-keypass", password,
            "-dname", "CN=kronos-test,OU=test,O=kronos,C=US",
            "-storetype", "JKS");
        pb.redirectErrorStream(true);
        Process proc = pb.start();
        String output = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        boolean finished = proc.waitFor(30, TimeUnit.SECONDS);
        if (!finished) {
            proc.destroyForcibly();
            throw new IllegalStateException("keytool timed out generating test keystore");
        }
        if (proc.exitValue() != 0) {
            throw new IllegalStateException("keytool failed (exit=" + proc.exitValue() + "): " + output);
        }
    }
}
