package io.kronos.network.rpc;

import io.kronos.common.log.KronosLogger;
import io.kronos.common.model.NodeId;
import io.kronos.network.auth.ClusterAuthCodec;
import io.kronos.network.channel.ConnectionContext;
import io.kronos.network.channel.NioServer;
import io.kronos.network.protocol.Frame;
import io.kronos.network.protocol.FrameEncoder;
import io.kronos.network.protocol.MessageType;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * Manages one persistent outbound TCP connection to a peer node.
 *
 * <p>Reconnects automatically with exponential backoff when the connection
 * drops. Concurrent sends return individual {@link CompletableFuture}s that
 * are resolved when the matching response frame arrives (keyed by reqId),
 * or failed after a 500 ms timeout.
 */
public final class RpcChannel {

    private static final KronosLogger log = KronosLogger.forClass(RpcChannel.class);

    private static final long DEFAULT_RPC_TIMEOUT_MS = 500;
    private static final long[] BACKOFF_MS   = {50, 100, 200, 400, 800, 1600, 3200, 5000};

    /**
     * Dedicated thread pool for blocking DNS lookups. Keeps address resolution
     * completely off the raft thread — a slow resolver cannot delay heartbeats or
     * elections. Daemon threads so the JVM can exit even if a lookup is in progress.
     */
    private static final ExecutorService DNS_RESOLVER = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "kronos-dns-resolver");
        t.setDaemon(true);
        return t;
    });

    /** How long a non-blocking connect may sit unfinished before it is abandoned.
     *  A SYN black-holed by a partition or firewall never completes and never fails
     *  at the NIO level, so without this deadline the channel would be stuck in
     *  OP_CONNECT limbo forever and the peer would never be retried. */
    private static final long CONNECT_TIMEOUT_MS = 3_000;

    /** Consecutive request timeouts after which the connection is presumed half-open
     *  (peer silently partitioned: TCP still ESTABLISHED on our side, nothing coming
     *  back) and is torn down so the normal reconnect/backoff path takes over. */
    private static final int MAX_CONSECUTIVE_TIMEOUTS = 3;

    private final NodeId                   peerId;
    private final String                   host;
    private final int                      port;
    private final NioServer                server;
    private final ScheduledExecutorService scheduler;
    private final long                     defaultTimeoutMs;
    // Item 27: when set, send a CLUSTER_AUTH frame immediately on every new connection.
    private volatile String                clusterSecret;
    // Item 163 (wired): when set, every new outbound connection gets a client-mode
    // SSLEngine attached before the socket is registered with the selector.
    private volatile io.kronos.network.tls.TlsContextProvider tlsContextProvider;

    /**
     * How long a connection must be up before its first response is counted as
     * proof of stability and backoff is reset. A flapping peer that accepts a
     * connection, serves one frame, then drops it would otherwise peg backoff at
     * the minimum and reconnect every 50ms — amplifying load on the struggling peer.
     */
    private static final long STABLE_CONNECTION_NANOS = 5_000_000_000L; // 5 s

    private volatile ConnectionContext     ctx;
    /** Nanos (from System.nanoTime) when the current ctx was created. */
    private volatile long                  ctxCreatedNanos;
    private final ConcurrentMap<Integer, CompletableFuture<Frame>> pending;
    private final AtomicInteger            reqIdGen;
    private final AtomicInteger            consecutiveTimeouts;
    private volatile int                   backoffIdx;
    /** Item 76: highest protocol version observed in response frames from this peer. */
    private volatile int                   peerMaxObservedVersion;
    /** Guards against duplicate reconnect chains when disconnect() and onConnectionClosed()
     *  race. Only the first closer that atomically sets this to false gets to schedule a
     *  reconnect; the second finds it already false and does nothing. */
    private final java.util.concurrent.atomic.AtomicBoolean connected =
        new java.util.concurrent.atomic.AtomicBoolean(false);

    public RpcChannel(NodeId peerId, String host, int port,
                      NioServer server, ScheduledExecutorService scheduler) {
        this(peerId, host, port, server, scheduler, DEFAULT_RPC_TIMEOUT_MS);
    }

    public RpcChannel(NodeId peerId, String host, int port,
                      NioServer server, ScheduledExecutorService scheduler,
                      long defaultTimeoutMs) {
        this.peerId    = peerId;
        this.host      = host;
        this.port      = port;
        this.server    = server;
        this.scheduler = scheduler;
        this.defaultTimeoutMs = defaultTimeoutMs;
        this.pending   = new ConcurrentHashMap<>();
        this.reqIdGen  = new AtomicInteger(0);
        this.consecutiveTimeouts = new AtomicInteger(0);
    }

    /** Begin connecting. Must be called once before any sends. */
    public void connect() {
        resolveAndConnect(0);
    }

    /**
     * Resolve the peer hostname off the raft thread, then schedule the actual TCP
     * connect on the raft scheduler. This prevents a slow or unresponsive DNS
     * resolver from stalling the consensus thread (which owns elections/heartbeats).
     *
     * @param backoffMs delay to wait on the scheduler before dispatching to DNS_RESOLVER;
     *                  0 = dispatch to DNS_RESOLVER immediately
     */
    private void resolveAndConnect(long backoffMs) {
        Runnable doResolve = () -> {
            InetAddress addr;
            try {
                addr = InetAddress.getByName(host);
            } catch (UnknownHostException e) {
                log.warn("DNS resolution failed for %s (%s): %s",
                    peerId.value(), host, e.getMessage());
                scheduleReconnect();
                return;
            }
            InetSocketAddress resolved = new InetSocketAddress(addr, port);
            try {
                scheduler.execute(() -> tryConnect(resolved));
            } catch (RejectedExecutionException ignored) {
                // Scheduler has been shut down — the node is stopping.
            }
        };

        if (backoffMs <= 0) {
            DNS_RESOLVER.execute(doResolve);
        } else {
            try {
                // The scheduler task itself is trivially cheap (just submits to DNS_RESOLVER).
                scheduler.schedule(() -> DNS_RESOLVER.execute(doResolve),
                    backoffMs, TimeUnit.MILLISECONDS);
            } catch (RejectedExecutionException ignored) {
                // Scheduler has been shut down — the node is stopping.
            }
        }
    }

    private void tryConnect(InetSocketAddress address) {
        SocketChannel ch = null;
        try {
            ch = SocketChannel.open();
            ch.configureBlocking(false);
            // Latency over throughput for consensus traffic — disable Nagle.
            ch.setOption(java.net.StandardSocketOptions.TCP_NODELAY, true);
            ch.connect(address);

            ConnectionContext newCtx = new ConnectionContext(
                ch,
                (frame, c) -> onResponse(frame),
                this::onConnectionClosed);
            // Item 163 (wired): attach TLS before anything is enqueued or the
            // channel is registered with the selector, so no byte — including the
            // CLUSTER_AUTH frame below — is ever sent outside the TLS record layer.
            io.kronos.network.tls.TlsContextProvider tlsProvider = tlsContextProvider;
            if (tlsProvider != null) {
                newCtx.tls = new io.kronos.network.tls.TlsChannel(
                    tlsProvider.newClientEngine(host, port), ch);
            }
            this.ctx = newCtx;
            this.ctxCreatedNanos = System.nanoTime();
            connected.set(true);
            // Item 27: enqueue CLUSTER_AUTH as the very first frame on this connection.
            // TCP ordering guarantees it arrives before any Raft RPCs queued later.
            // We use reqId=0 since we don't wait for a response future — if auth fails
            // the server closes the connection and the normal reconnect path takes over.
            String secret = clusterSecret;
            if (secret != null) {
                byte[] authBody = ClusterAuthCodec.encodeRequest(peerId.value(), secret);
                Frame authFrame = new Frame(MessageType.CLUSTER_AUTH, 0, authBody);
                newCtx.enqueue(FrameEncoder.encode(authFrame));
            }
            server.registerOutbound(ch, newCtx);
            // NB: do NOT reset backoff here. A non-blocking connect() to a routable-but-
            // down peer succeeds at initiation and only fails later in finishConnect(),
            // so resetting now would peg the backoff at its minimum and hammer the peer
            // every cycle. Backoff is reset in onResponse() once the link actually works.
            armConnectDeadline(newCtx);
            log.info("connecting to %s at %s:%d", peerId.value(), host, port);
        } catch (IOException e) {
            // Close the half-open channel so a peer that's down doesn't leak a file
            // descriptor on every backoff retry.
            if (ch != null) {
                try { ch.close(); } catch (IOException ignored) { /* best effort */ }
            }
            log.warn("failed to initiate connect to %s: %s", peerId.value(), e.getMessage());
            scheduleReconnect();
        }
    }

    private void onConnectionClosed() {
        // Guard: if disconnect() already ran first, connected is already false and we
        // must not schedule a second reconnect chain.
        if (!connected.compareAndSet(true, false)) {
            return;
        }
        ctx = null;
        failPending(new IOException("connection to " + peerId.value() + " closed"));
        scheduleReconnect();
    }

    /**
     * Abandon a connect attempt that has not completed within the deadline. A
     * directly-closed channel just has its selection key cancelled — the selector
     * never invokes onClose for it — so the teardown and reconnect are driven here.
     */
    private void armConnectDeadline(ConnectionContext attempt) {
        try {
            scheduler.schedule(() -> {
                if (ctx == attempt && !attempt.channel().isConnected()) {
                    log.warn("connect to %s timed out after %d ms",
                        peerId.value(), CONNECT_TIMEOUT_MS);
                    teardownAndReconnect(attempt);
                }
            }, CONNECT_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ignored) {
            // Scheduler shut down — the node is stopping, no deadline needed.
        }
    }

    /**
     * Close the given connection (if it is still the current one) and enter the
     * normal reconnect/backoff path. Used for connect deadlines and for half-open
     * connections detected via consecutive request timeouts — both cases where the
     * NIO layer will never report a close on its own.
     */
    private void teardownAndReconnect(ConnectionContext expected) {
        if (ctx != expected) {
            return; // a newer connection has already replaced it
        }
        ctx = null;
        try {
            expected.channel().close();
        } catch (IOException ignored) {
            // best-effort close of a dead connection
        }
        expected.drainWriteQueue();
        failPending(new IOException("connection to " + peerId.value() + " torn down"));
        scheduleReconnect();
    }

    private void scheduleReconnect() {
        long delay = BACKOFF_MS[Math.min(backoffIdx++, BACKOFF_MS.length - 1)];
        log.info("reconnecting to %s in %d ms", peerId.value(), delay);
        resolveAndConnect(delay);
    }

    /**
     * Send a request frame and return a future for the decoded response.
     *
     * @param type    message type (must be a request type)
     * @param body    serialized request body
     * @param decoder function to decode the raw response frame into {@code T}
     */
    public <T> CompletableFuture<T> send(MessageType type, byte[] body, Function<Frame, T> decoder) {
        return send(type, body, decoder, defaultTimeoutMs);
    }

    /**
     * As {@link #send(MessageType, byte[], Function)} but with a caller-supplied
     * timeout. Used for large/slow RPCs (e.g. snapshot chunks) that legitimately take
     * longer than the default and would otherwise abort and restart in a loop.
     */
    public <T> CompletableFuture<T> send(MessageType type, byte[] body,
                                         Function<Frame, T> decoder, long timeoutMs) {
        ConnectionContext current = ctx;
        // Accept sends while a connect is still pending (channel open, not yet
        // connected): the frame is queued and flushed the moment the connect
        // completes, instead of failing every RPC for the whole connect round-trip.
        // If the connect ultimately fails, the pending future times out / is failed
        // by the teardown path.
        if (current == null || !current.channel().isOpen()) {
            return CompletableFuture.failedFuture(
                new IOException("not connected to " + peerId.value()));
        }

        // Wrap within positive int space well before Integer.MAX_VALUE so long
        // uptimes cannot produce negative/duplicate ids colliding with pendings.
        int reqId = reqIdGen.updateAndGet(i -> i >= Integer.MAX_VALUE - 1 ? 1 : i + 1);

        // Encode (and validate the frame) BEFORE registering the pending future. A
        // Frame whose body exceeds the protocol limit throws here; doing this first
        // means we surface it as a failed future (uniform handling at the call site)
        // instead of throwing synchronously and leaking the pending entry forever.
        ByteBuffer buf;
        try {
            buf = FrameEncoder.encode(new Frame(type, reqId, body));
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }

        CompletableFuture<Frame> raw = new CompletableFuture<>();
        pending.put(reqId, raw);
        server.enqueueWrite(current, buf);

        return raw
            .orTimeout(timeoutMs, TimeUnit.MILLISECONDS)
            // Decode OFF the selector thread (which completes the raw future) — a
            // large response body decoded inline would stall reads for every peer.
            .thenApplyAsync(decoder, scheduler)
            .whenComplete((r, ex) -> {
                pending.remove(reqId);
                if (ex instanceof java.util.concurrent.TimeoutException
                        && consecutiveTimeouts.incrementAndGet() >= MAX_CONSECUTIVE_TIMEOUTS) {
                    consecutiveTimeouts.set(0);
                    log.warn("%d consecutive timeouts to %s — presuming half-open, tearing down",
                        MAX_CONSECUTIVE_TIMEOUTS, peerId.value());
                    teardownAndReconnect(current);
                }
            });
    }

    /** Called by the NIO thread when a response frame arrives on this channel. */
    void onResponse(Frame frame) {
        // Only reset backoff once the connection has been stable for a minimum
        // interval. A flapping link that reconnects, serves one frame, and drops
        // would otherwise reset backoff on every cycle and hammer the peer at the
        // minimum reconnect rate. We still clear consecutiveTimeouts unconditionally
        // because any response proves the channel is alive right now.
        if (System.nanoTime() - ctxCreatedNanos >= STABLE_CONNECTION_NANOS) {
            backoffIdx = 0;
        }
        consecutiveTimeouts.set(0);
        int v = frame.version();
        if (v > peerMaxObservedVersion) {
            peerMaxObservedVersion = v;
        }
        CompletableFuture<Frame> f = pending.get(frame.reqId());
        if (f != null) {
            f.complete(frame);
        } else {
            log.warn("no pending future for reqId=%d from %s", frame.reqId(), peerId.value());
        }
    }

    /** Item 76: highest protocol version observed in any response frame from this peer. */
    public int peerMaxObservedVersion() {
        return peerMaxObservedVersion;
    }

    public void disconnect() {
        // Clear the connected flag so onConnectionClosed (fired when we close the channel)
        // does not schedule a redundant second reconnect chain.
        connected.set(false);
        ConnectionContext current = ctx;
        if (current != null) {
            ctx = null;
            try {
                current.channel().close();
            } catch (IOException ignored) {
                // best-effort close on disconnect
            }
            current.drainWriteQueue();
        }
        failPending(new IOException("channel disconnected"));
    }

    public boolean isConnected() {
        ConnectionContext current = ctx;
        return current != null && current.channel().isConnected();
    }

    public NodeId peerId() { return peerId; }

    /** Item 27: configure the shared cluster secret for outbound CLUSTER_AUTH handshakes. */
    public void setClusterSecret(String secret) {
        this.clusterSecret = secret;
    }

    /** Item 163 (wired): installs a TLS context provider. Every connection attempt
     *  from this point on gets a client-mode SSLEngine attached before the socket
     *  is registered with the selector. */
    public void setTlsContextProvider(io.kronos.network.tls.TlsContextProvider provider) {
        this.tlsContextProvider = provider;
    }

    private void failPending(IOException reason) {
        pending.values().forEach(f -> f.completeExceptionally(reason));
        pending.clear();
    }
}
