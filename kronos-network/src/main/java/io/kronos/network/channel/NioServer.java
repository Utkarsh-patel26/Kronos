package io.kronos.network.channel;

import io.kronos.common.log.KronosLogger;
import io.kronos.network.auth.ClusterAuthCodec;
import io.kronos.network.protocol.Frame;
import io.kronos.network.protocol.FrameDecoder;
import io.kronos.network.protocol.FrameEncoder;
import io.kronos.network.protocol.MessageType;
import io.kronos.network.protocol.ProtocolException;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.util.ConcurrentModificationException;
import java.util.Iterator;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.BiConsumer;

/**
 * Single-threaded NIO selector loop.
 *
 * <p>Handles both inbound connections (via its embedded ServerSocketChannel) and
 * outbound connections registered by {@link io.kronos.network.rpc.RpcChannel}
 * through {@link #registerOutbound}. All channel operations happen on the
 * selector thread; external threads interact only via the pending-tasks queue
 * and {@link #enqueueWrite}.
 */
public final class NioServer implements Runnable, Closeable {

    private static final KronosLogger log = KronosLogger.forClass(NioServer.class);
    private static final int SELECT_TIMEOUT_MS = 100;
    /** Cap on concurrently accepted inbound connections — bounds fd exhaustion. */
    private static final int MAX_INBOUND_CONNECTIONS = 1024;
    /**
     * Maximum frames decoded and dispatched from a single connection per selector
     * pass. Once this limit is hit the connection is added to {@link #deferredKeys}
     * and re-processed on the next tick, giving other connections a chance to be
     * read and preventing one busy/malicious peer from monopolising the selector
     * thread.
     */
    private static final int MAX_FRAMES_PER_PASS = 16;
    /**
     * Inbound connections with no read or write activity for this long are closed
     * proactively to reclaim file descriptors from idle/scanner connections.
     * Only inbound connections are swept; outbound peer connections are managed
     * by RpcChannel's own reconnect/backoff logic.
     */
    private static final long IDLE_TIMEOUT_MS = 30_000;
    /** How often (in selector ticks) to run the idle sweep — every ~5 s at 100 ms/tick. */
    private static final int  IDLE_SWEEP_INTERVAL_TICKS = 50;

    // Item 27: when set, every inbound connection must send a valid CLUSTER_AUTH frame
    // before any Raft RPCs are dispatched. Null = no authentication required (default).
    private volatile String clusterSecret;

    // Item 163 (wired): when set, every inbound connection gets a server-mode
    // SSLEngine (mutual TLS if the provider has a truststore configured) attached
    // in accept(), before it is registered with the selector.
    private volatile io.kronos.network.tls.TlsContextProvider tlsContextProvider;

    private final Selector                            selector;
    private final ServerSocketChannel                 serverChannel;
    private final BiConsumer<Frame, ConnectionContext> inboundHandler;
    private final Queue<Runnable>                     pendingTasks;
    private volatile boolean                          running;
    // Set to true when the selector loop starts and false when it exits.
    // Health probes read this to detect a crashed NIO thread so orchestrators
    // can restart the node rather than leaving it deaf at the consensus layer.
    private volatile boolean                          alive;
    // Selector-thread only: count of live accepted (inbound) connections.
    private int                                       inboundCount;
    // Selector-thread only: tick counter for amortising the idle sweep.
    private int                                       idleSweepTick;
    // Selector-thread only: connections that hit MAX_FRAMES_PER_PASS last tick
    // and still have data buffered; re-processed at the top of each loop iteration.
    private java.util.Set<SelectionKey>               deferredKeys = new java.util.HashSet<>();

    public NioServer(String host, int port,
                     BiConsumer<Frame, ConnectionContext> inboundHandler) throws IOException {
        this.inboundHandler = inboundHandler;
        this.pendingTasks   = new ConcurrentLinkedQueue<>();
        this.running        = true;
        this.selector       = Selector.open();

        serverChannel = ServerSocketChannel.open();
        serverChannel.configureBlocking(false);
        serverChannel.bind(new InetSocketAddress(host, port));
        serverChannel.register(selector, SelectionKey.OP_ACCEPT);
        log.info("bound to %s:%d", host, port);
    }

    /** True while the selector loop is running; false once it exits for any reason. */
    public boolean isAlive() { return alive; }

    @Override
    public void run() {
        alive = true;
        try {
            while (running && !Thread.currentThread().isInterrupted()) {
                try {
                    selector.select(SELECT_TIMEOUT_MS);
                    drainTasks();
                    processDeferredKeys();
                    processSelectedKeys();
                    if (++idleSweepTick >= IDLE_SWEEP_INTERVAL_TICKS) {
                        idleSweepTick = 0;
                        sweepIdleConnections();
                    }
                } catch (ClosedSelectorException e) {
                    break;
                } catch (IOException e) {
                    if (running) {
                        log.error("selector error", e);
                    }
                }
            }
        } finally {
            alive = false;
            // Release the server socket and all connections when the loop exits.
            // stop() only signals the loop; without this the listen port stays bound
            // (and fds leak) after a stop/debug-kill, so a restart cannot rebind.
            closeResources();
            log.info("stopped");
        }
    }

    private void processDeferredKeys() {
        if (deferredKeys.isEmpty()) {
            return;
        }
        // Snapshot the set: decodeAndDispatch may re-add keys that still have data.
        java.util.Set<SelectionKey> current = deferredKeys;
        deferredKeys = new java.util.HashSet<>();
        for (SelectionKey key : current) {
            if (key.isValid()) {
                ConnectionContext ctx = key.attachment() instanceof ConnectionContext c ? c : null;
                if (ctx != null && ctx.readBuf.position() > 0) {
                    decodeAndDispatch(key, ctx);
                }
            }
        }
    }

    private void processSelectedKeys() {
        try {
            Iterator<SelectionKey> it = selector.selectedKeys().iterator();
            while (it.hasNext()) {
                SelectionKey key = it.next();
                it.remove();
                if (key.isValid()) {
                    processKey(key);
                }
            }
        } catch (ConcurrentModificationException ignored) {
            // close() called selectedKeys.clear() via selector.close() from another thread
            // while we were iterating — shutdown is in progress, stop processing keys.
        }
    }

    private void processKey(SelectionKey key) {
        try {
            if (key.isAcceptable()) {
                accept(key);
            } else if (key.isConnectable()) {
                connect(key);
            } else {
                if (key.isReadable()) {
                    read(key);
                }
                if (key.isValid() && key.isWritable()) {
                    write(key);
                }
            }
        } catch (Exception e) {
            log.warn("key handler error: %s", e.getMessage());
            closeKey(key);
        }
    }

    // -----------------------------------------------------------------------
    // Key handlers — all run on the selector thread
    // -----------------------------------------------------------------------

    private void accept(SelectionKey key) throws IOException {
        ServerSocketChannel srv = (ServerSocketChannel) key.channel();
        SocketChannel ch = srv.accept();
        if (ch == null) {
            return;
        }
        if (inboundCount >= MAX_INBOUND_CONNECTIONS) {
            log.warn("inbound connection limit (%d) reached — rejecting %s",
                MAX_INBOUND_CONNECTIONS, remoteAddr(ch));
            try { ch.close(); } catch (IOException ignored) { /* best effort */ }
            return;
        }
        inboundCount++;
        ch.configureBlocking(false);
        // Raft RPCs are small and latency-sensitive; disable Nagle so heartbeats and
        // AppendEntries are not delayed waiting to coalesce with later writes.
        ch.setOption(StandardSocketOptions.TCP_NODELAY, true);
        // Item 27: inbound connections start unauthenticated when a cluster secret is set.
        boolean needsAuth = (clusterSecret != null);
        ConnectionContext ctx = new ConnectionContext(ch, inboundHandler, null, !needsAuth);
        // Item 163 (wired): attach TLS before registering with the selector, so no
        // byte is ever read/written for this connection outside the TLS record layer.
        io.kronos.network.tls.TlsContextProvider tlsProvider = tlsContextProvider;
        if (tlsProvider != null) {
            ctx.tls = new io.kronos.network.tls.TlsChannel(tlsProvider.newServerEngine(), ch);
        }
        ch.register(selector, SelectionKey.OP_READ, ctx);
        log.debug("accepted %s", remoteAddr(ch));
    }

    private void connect(SelectionKey key) {
        ConnectionContext ctx = (ConnectionContext) key.attachment();
        try {
            if (ctx.channel.finishConnect()) {
                // Preserve write interest for frames enqueued while the connect was
                // still pending so they flush immediately instead of being dropped.
                int ops = SelectionKey.OP_READ;
                if (!ctx.writeQueue.isEmpty()) {
                    ops |= SelectionKey.OP_WRITE;
                }
                key.interestOps(ops);
                log.debug("connected to %s", remoteAddr(ctx.channel));
                if (ctx.tls != null) {
                    // Kick off the client-side handshake (ClientHello) immediately
                    // rather than waiting for the next selector tick.
                    writeTls(key, ctx);
                    if (key.isValid() && ctx.tls.needsWrite()) {
                        key.interestOps(key.interestOps() | SelectionKey.OP_WRITE);
                    }
                }
            }
        } catch (IOException e) {
            log.warn("connect failed: %s", e.getMessage());
            closeKey(key);
        }
    }

    private void read(SelectionKey key) throws IOException {
        ConnectionContext ctx = (ConnectionContext) key.attachment();
        if (ctx.tls != null) {
            readTls(key, ctx);
            return;
        }
        int n = ctx.channel.read(ctx.readBuf);
        if (n == -1) {
            log.debug("peer closed: %s", remoteAddr(ctx.channel));
            closeKey(key);
            return;
        }
        if (n > 0) {
            ctx.lastActivityMs = System.currentTimeMillis();
            decodeAndDispatch(key, ctx);
            // If the buffer filled up while a frame is still incomplete, grow it so
            // the next read can make progress (frames may be larger than the buffer).
            if (key.isValid() && !ctx.readBuf.hasRemaining() && !ctx.growReadBuffer()) {
                log.warn("frame exceeds max read buffer from %s", remoteAddr(ctx.channel));
                closeKey(key);
            }
        }
    }

    /**
     * Item 163 (wired) — TLS-aware counterpart of {@link #read}: unwraps ciphertext
     * from the socket into {@code ctx.readBuf} (growing it exactly like the
     * plaintext path does), drives the handshake to completion, dispatches decoded
     * frames once the handshake is done, and opportunistically flushes any
     * handshake response / queued application writes this read unblocked.
     */
    private void readTls(SelectionKey key, ConnectionContext ctx) throws IOException {
        io.kronos.network.tls.TlsChannel tls = ctx.tls;
        io.kronos.network.tls.TlsChannel.ReadOutcome outcome;
        while (true) {
            outcome = tls.readAndUnwrap(ctx.readBuf);
            if (outcome == io.kronos.network.tls.TlsChannel.ReadOutcome.NEED_BIGGER_APP_BUFFER) {
                if (!ctx.growReadBuffer()) {
                    log.warn("TLS application frame exceeds max read buffer from %s",
                        remoteAddr(ctx.channel));
                    closeKey(key);
                    return;
                }
                continue; // retry unwrap into the larger buffer, same net input
            }
            break;
        }
        if (outcome == io.kronos.network.tls.TlsChannel.ReadOutcome.PEER_CLOSED) {
            log.debug("peer closed (TLS): %s", remoteAddr(ctx.channel));
            closeKey(key);
            return;
        }
        ctx.lastActivityMs = System.currentTimeMillis();
        if (tls.isHandshakeComplete()) {
            decodeAndDispatch(key, ctx);
        }
        if (key.isValid()) {
            // Flush any handshake response bytes or queued application writes
            // produced/unblocked by this read, rather than waiting for a
            // separate OP_WRITE selector tick.
            writeTls(key, ctx);
            if (key.isValid()) {
                if (tls.needsWrite()) {
                    key.interestOps(key.interestOps() | SelectionKey.OP_WRITE);
                } else {
                    key.interestOps(key.interestOps() & ~SelectionKey.OP_WRITE);
                }
            }
        }
    }

    private void decodeAndDispatch(SelectionKey key, ConnectionContext ctx) {
        ByteBuffer buf = ctx.readBuf;
        buf.flip();
        List<Frame> frames;
        try {
            frames = FrameDecoder.decode(buf, MAX_FRAMES_PER_PASS);
        } catch (ProtocolException e) {
            log.warn("protocol error from %s: %s", remoteAddr(ctx.channel), e.getMessage());
            buf.compact();
            closeKey(key);
            return;
        }
        for (Frame f : frames) {
            // Item 27: intercept CLUSTER_AUTH before routing to the RPC dispatcher.
            if (f.type() == MessageType.CLUSTER_AUTH) {
                handleClusterAuth(f, ctx, key);
                continue;
            }
            // Reject any Raft RPC from a connection that has not passed auth.
            if (!ctx.authenticated) {
                log.warn("rejecting unauthenticated frame %s from %s — closing",
                    f.type(), remoteAddr(ctx.channel));
                buf.compact();
                closeKey(key);
                return;
            }
            ctx.frameHandler.accept(f, ctx);
        }
        buf.compact();
        ctx.maybeShrinkReadBuffer();
        // If we hit the per-pass cap and there are still complete frames in the
        // buffer, defer this key to the next tick rather than starving other peers.
        if (frames.size() == MAX_FRAMES_PER_PASS
                && key.isValid()
                && buf.position() >= FrameEncoder.HEADER_SIZE) {
            deferredKeys.add(key);
        }
    }

    private void write(SelectionKey key) throws IOException {
        ConnectionContext ctx = (ConnectionContext) key.attachment();
        if (ctx.tls != null) {
            writeTls(key, ctx);
            return;
        }
        ByteBuffer buf = ctx.writeQueue.peek();
        boolean wroteBytes = false;
        while (buf != null) {
            int before = buf.remaining();
            ctx.channel.write(buf);
            int written = before - buf.remaining();
            ctx.queuedWriteBytes.addAndGet(-written);
            if (written > 0) {
                wroteBytes = true;
            }
            if (buf.hasRemaining()) {
                break; // channel buffer full, wait for next OP_WRITE
            }
            ctx.writeQueue.poll();
            buf = ctx.writeQueue.peek();
        }
        if (wroteBytes) {
            ctx.lastActivityMs = System.currentTimeMillis();
        }
        if (ctx.writeQueue.isEmpty()) {
            key.interestOps(key.interestOps() & ~SelectionKey.OP_WRITE);
        }
    }

    /**
     * Item 163 (wired) — TLS-aware counterpart of {@link #write}. While the
     * handshake is incomplete, only advances/flushes handshake bytes (queued
     * application writes stay in {@code ctx.writeQueue} — they cannot be wrapped
     * until the session keys exist). Once complete, wraps and flushes any
     * plaintext frames queued by {@code enqueueWrite} exactly as the plaintext
     * path would have written them directly.
     */
    private void writeTls(SelectionKey key, ConnectionContext ctx) throws IOException {
        io.kronos.network.tls.TlsChannel tls = ctx.tls;
        if (!tls.isHandshakeComplete()) {
            boolean progressed = tls.pumpHandshakeOnWritable();
            if (!progressed || !tls.isHandshakeComplete()) {
                return; // still flushing a partial write, or waiting on NEED_UNWRAP
            }
            ctx.lastActivityMs = System.currentTimeMillis();
            // fall through: handshake just completed on this call — flush any
            // application writes that were queued while it was in progress.
        }
        ByteBuffer plain = ctx.writeQueue.peek();
        boolean wroteAny = false;
        while (plain != null) {
            int before = plain.remaining();
            tls.wrapApplicationData(plain);
            ctx.queuedWriteBytes.addAndGet(-before);
            wroteAny = true;
            ctx.writeQueue.poll();
            plain = ctx.writeQueue.peek();
        }
        boolean flushed = tls.flushNetOut();
        if (wroteAny) {
            ctx.lastActivityMs = System.currentTimeMillis();
        }
        if (flushed && ctx.writeQueue.isEmpty()) {
            key.interestOps(key.interestOps() & ~SelectionKey.OP_WRITE);
        }
    }

    // -----------------------------------------------------------------------
    // Item 27 — cluster auth
    // -----------------------------------------------------------------------

    /** Set the shared secret for peer authentication. Must be called before start(). */
    public void setClusterSecret(String secret) {
        this.clusterSecret = secret;
    }

    /**
     * Item 163 (wired) — installs a TLS context provider. Every inbound connection
     * accepted from this point on gets a server-mode {@link javax.net.ssl.SSLEngine}
     * attached before registration with the selector. Must be called before {@code run()}
     * starts accepting connections to avoid a window where early connections are plaintext.
     */
    public void setTlsContextProvider(io.kronos.network.tls.TlsContextProvider provider) {
        this.tlsContextProvider = provider;
    }

    private void handleClusterAuth(Frame frame, ConnectionContext ctx, SelectionKey key) {
        String secret = clusterSecret;
        if (secret == null) {
            // No secret configured on this side — accept all peers unconditionally.
            ctx.authenticated = true;
            Frame resp = new Frame(MessageType.CLUSTER_AUTH_RESPONSE, frame.reqId(),
                ClusterAuthCodec.encodeResponse(true));
            enqueueWrite(ctx, FrameEncoder.encode(resp));
            return;
        }
        try {
            String peerId = ClusterAuthCodec.decodeAndVerifyRequest(frame.body(), secret);
            ctx.authenticatedPeerId = peerId;
            ctx.authenticated = true;
            Frame resp = new Frame(MessageType.CLUSTER_AUTH_RESPONSE, frame.reqId(),
                ClusterAuthCodec.encodeResponse(true));
            enqueueWrite(ctx, FrameEncoder.encode(resp));
            log.debug("cluster auth accepted from peer %s (%s)", peerId, remoteAddr(ctx.channel));
        } catch (SecurityException e) {
            log.warn("cluster auth rejected from %s: %s", remoteAddr(ctx.channel), e.getMessage());
            Frame resp = new Frame(MessageType.CLUSTER_AUTH_RESPONSE, frame.reqId(),
                ClusterAuthCodec.encodeResponse(false));
            enqueueWrite(ctx, FrameEncoder.encode(resp));
            // Close after flushing the response so the peer sees the rejection.
            submit(() -> closeKey(key));
        }
    }

    // -----------------------------------------------------------------------
    // Cross-thread API
    // -----------------------------------------------------------------------

    /**
     * Register an outbound SocketChannel with the selector loop.
     * Safe to call from any thread.
     */
    public void registerOutbound(SocketChannel ch, ConnectionContext ctx) {
        submit(() -> {
            try {
                ch.register(selector, SelectionKey.OP_CONNECT, ctx);
            } catch (ClosedChannelException e) {
                log.warn("outbound channel closed before registration");
                if (ctx.onClose != null) {
                    ctx.onClose.run();
                }
            }
        });
    }

    /**
     * Enqueue a write on an existing connection.
     * Safe to call from any thread.
     */
    public void enqueueWrite(ConnectionContext ctx, ByteBuffer buf) {
        if (!ctx.enqueue(buf)) {
            log.warn("write queue overflow on %s — closing connection", remoteAddr(ctx.channel));
            submit(() -> {
                SelectionKey key = ctx.channel.keyFor(selector);
                if (key != null) {
                    closeKey(key);
                } else {
                    try { ctx.channel.close(); } catch (IOException ignored) { /* best effort */ }
                    ctx.drainWriteQueue();
                    if (ctx.onClose != null) {
                        ctx.onClose.run();
                    }
                }
            });
            return;
        }
        submit(() -> {
            SelectionKey key = ctx.channel.keyFor(selector);
            if (key != null && key.isValid()) {
                key.interestOps(key.interestOps() | SelectionKey.OP_WRITE);
            }
        });
    }

    public int localPort() {
        try {
            return ((InetSocketAddress) serverChannel.getLocalAddress()).getPort();
        } catch (IOException e) {
            throw new IllegalStateException("failed to get local port", e);
        }
    }

    public void stop() {
        running = false;
        selector.wakeup();
    }

    @Override
    public void close() throws IOException {
        running = false;
        selector.wakeup();
        closeResources();
    }

    /** Idempotent best-effort teardown of the selector and all registered channels. */
    private synchronized void closeResources() {
        if (!selector.isOpen()) {
            return;
        }
        for (SelectionKey key : selector.keys()) {
            try {
                key.channel().close();
            } catch (IOException ignored) {
                // best-effort close on shutdown
            }
        }
        try {
            selector.close();
        } catch (IOException ignored) {
            // best-effort close on shutdown
        }
    }

    // -----------------------------------------------------------------------
    // Internals
    // -----------------------------------------------------------------------

    private void submit(Runnable task) {
        pendingTasks.add(task);
        selector.wakeup();
    }

    private void drainTasks() {
        Runnable t = pendingTasks.poll();
        while (t != null) {
            try {
                t.run();
            } catch (Exception e) {
                log.warn("pending task error: %s", e.getMessage());
            }
            t = pendingTasks.poll();
        }
    }

    /**
     * Closes inbound connections that have had no read or write activity for
     * {@link #IDLE_TIMEOUT_MS}. Outbound peer connections are excluded — they are
     * managed by RpcChannel's own reconnect logic and may legitimately be quiet
     * between heartbeat intervals.
     */
    private void sweepIdleConnections() {
        long deadline = System.currentTimeMillis() - IDLE_TIMEOUT_MS;
        // Collect keys first; cancelling inside the iterator triggers CME.
        List<SelectionKey> toClose = null;
        for (SelectionKey key : selector.keys()) {
            if (!key.isValid()) {
                continue;
            }
            Object att = key.attachment();
            if (!(att instanceof ConnectionContext ctx)) {
                continue; // server socket key has no context
            }
            if (ctx.onClose != null) {
                continue; // outbound connection — skip
            }
            if (ctx.lastActivityMs < deadline) {
                if (toClose == null) {
                    toClose = new java.util.ArrayList<>();
                }
                toClose.add(key);
            }
        }
        if (toClose != null) {
            for (SelectionKey key : toClose) {
                log.debug("closing idle inbound connection from %s",
                    remoteAddr(((ConnectionContext) key.attachment()).channel));
                closeKey(key);
            }
        }
    }

    private void closeKey(SelectionKey key) {
        deferredKeys.remove(key);
        ConnectionContext ctx = key.attachment() instanceof ConnectionContext c ? c : null;
        if (ctx != null && ctx.tls != null && ctx.channel.isOpen()) {
            // Best-effort close_notify — a well-behaved TLS peer expects one, but
            // this is a non-blocking teardown path so we never wait for it.
            ctx.tls.closeOutbound();
        }
        key.cancel();
        try {
            key.channel().close();
        } catch (IOException ignored) {
            // channel may already be closed
        }
        if (ctx != null) {
            ctx.drainWriteQueue();
            if (ctx.onClose == null) {
                inboundCount--; // inbound connections have no onClose callback
            } else {
                try { ctx.onClose.run(); } catch (Exception e) {
                    log.warn("onClose callback error: %s", e.getMessage());
                }
            }
        }
    }

    private static String remoteAddr(SocketChannel ch) {
        try {
            SocketAddress addr = ch.getRemoteAddress();
            return addr != null ? addr.toString() : "unknown";
        } catch (IOException e) {
            return "unknown";
        }
    }
}
