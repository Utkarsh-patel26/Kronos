package io.kronos.network.channel;

import io.kronos.network.protocol.Frame;
import io.kronos.network.tls.TlsChannel;

import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

public final class ConnectionContext {

    /**
     * Item 27 / Issue 287 — cluster peer authentication state.
     *
     * <p>On inbound connections: starts as {@code false} when a cluster secret is
     * configured; set to {@code true} by NioServer once the CLUSTER_AUTH handshake
     * is validated. Outbound connections owned by RpcChannel are always
     * {@code true} from creation (they send the auth frame immediately after connect;
     * if auth fails the server closes the socket and the channel reconnects).
     *
     * <p>On inbound connections without a cluster secret: {@code true} from creation
     * (no authentication required).
     */
    volatile boolean authenticated;

    static final int READ_BUF_SIZE = 65536; // 64 KiB initial size
    /** Upper bound for the (growable) read buffer — must hold the largest legal frame. */
    static final int MAX_READ_BUF  = Frame.MAX_BODY_LEN + 64;
    /** Cap on bytes queued for write to one connection. A hung-but-connected peer
     *  otherwise makes the sender buffer every frame until OOM; past this bound the
     *  connection is closed and the normal reconnect/backoff path takes over. */
    static final long MAX_QUEUED_WRITE_BYTES = 128L * 1024 * 1024;

    /**
     * Issue 287: the authenticated peer NodeId for inbound connections. Set by NioServer
     * after a successful CLUSTER_AUTH handshake; null until then (and null for outbound
     * connections, which are identified by RpcChannel's peerId field). RPC handlers that
     * care about caller identity should read this field from the ConnectionContext.
     */
    volatile String                            authenticatedPeerId;

    /**
     * Item 163 (wired) — TLS record-layer state for this connection, or
     * {@code null} for a plaintext connection (the default). Set once, by
     * {@code NioServer.accept()} (server mode) or {@code RpcChannel.tryConnect()}
     * (client mode), immediately after creation and before the connection is
     * registered with the selector — so a connection is never partly plaintext,
     * partly TLS. When non-null, {@link #enqueue} still queues plaintext
     * application bytes exactly as before; {@code NioServer} wraps/unwraps
     * through this field rather than reading/writing the channel directly.
     */
    public volatile TlsChannel                 tls;

    final SocketChannel                        channel;
    // Grows on demand so frames larger than the initial buffer (large AppendEntries
    // batches, snapshot chunks) can be reassembled. Only touched on the selector thread.
    ByteBuffer                                 readBuf;
    final Queue<ByteBuffer>                    writeQueue;
    final AtomicLong                           queuedWriteBytes;
    final BiConsumer<Frame, ConnectionContext>  frameHandler;
    final Runnable                             onClose;  // null for inbound connections
    /** Epoch-ms of the last read or write activity; selector-thread-only. */
    long                                       lastActivityMs;

    public ConnectionContext(SocketChannel channel,
                             BiConsumer<Frame, ConnectionContext> frameHandler,
                             Runnable onClose) {
        this(channel, frameHandler, onClose, true);
    }

    /** Creates a context whose authentication status is explicitly set. Used by NioServer
     *  for inbound connections when a cluster secret is configured (starts unauthenticated). */
    ConnectionContext(SocketChannel channel,
                      BiConsumer<Frame, ConnectionContext> frameHandler,
                      Runnable onClose,
                      boolean authenticated) {
        this.channel           = channel;
        this.readBuf           = ByteBuffer.allocate(READ_BUF_SIZE);
        this.writeQueue        = new ConcurrentLinkedQueue<>();
        this.queuedWriteBytes  = new AtomicLong();
        this.frameHandler      = frameHandler;
        this.onClose           = onClose;
        this.lastActivityMs    = System.currentTimeMillis();
        this.authenticated     = authenticated;
    }

    /**
     * Doubles the read buffer (up to {@link #MAX_READ_BUF}) when it has filled up
     * while a single frame is still incomplete, preserving the bytes accumulated so
     * far. Must be called with {@code readBuf} in write mode (as left by compact()).
     *
     * @return false if the buffer is already at the maximum size (frame too large)
     */
    boolean growReadBuffer() {
        if (readBuf.capacity() >= MAX_READ_BUF) {
            return false;
        }
        int newCap = Math.min(readBuf.capacity() * 2, MAX_READ_BUF);
        ByteBuffer bigger = ByteBuffer.allocate(newCap);
        readBuf.flip();          // switch to read mode: 0 .. accumulated bytes
        bigger.put(readBuf);     // copy into the larger buffer (leaves it in write mode)
        readBuf = bigger;
        return true;
    }

    /**
     * Shrinks the read buffer back to its initial size once it has been fully drained,
     * so a connection that handled one large frame (e.g. a snapshot chunk) does not
     * retain the grown (up to {@link #MAX_READ_BUF}) buffer for its whole lifetime.
     * Must be called with {@code readBuf} in write mode (as left by compact()).
     */
    void maybeShrinkReadBuffer() {
        if (readBuf.capacity() > READ_BUF_SIZE && readBuf.position() == 0) {
            readBuf = ByteBuffer.allocate(READ_BUF_SIZE);
        }
    }

    public SocketChannel channel() { return channel; }

    /** Issue 287: returns the authenticated peer NodeId, or null if not yet authenticated. */
    public String authenticatedPeerId() { return authenticatedPeerId; }

    /** Issue 27: returns whether this connection has passed the cluster auth handshake. */
    public boolean isAuthenticated() { return authenticated; }

    /**
     * Enqueue a buffer to be written; the NIO thread will drain the queue on OP_WRITE.
     *
     * @return false if the per-connection write-queue byte cap is exceeded — the
     *         caller should close the connection rather than buffer further.
     */
    public boolean enqueue(ByteBuffer buf) {
        if (queuedWriteBytes.addAndGet(buf.remaining()) > MAX_QUEUED_WRITE_BYTES) {
            return false;
        }
        writeQueue.add(buf);
        return true;
    }

    /** Release all queued write buffers — called when the connection is closed so
     *  writes enqueued to a dead connection do not sit in an orphaned queue. */
    public void drainWriteQueue() {
        writeQueue.clear();
        queuedWriteBytes.set(0);
    }
}
