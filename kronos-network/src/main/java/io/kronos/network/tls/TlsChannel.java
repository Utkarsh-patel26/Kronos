package io.kronos.network.tls;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Item 163 (wired) — the SSLEngine WRAP/UNWRAP duty cycle for one NIO connection,
 * driven from {@code NioServer}'s selector loop.
 *
 * <p>All methods are non-blocking and must only be called from the selector
 * thread. Handshake bytes and application data share the same TLS record
 * stream, so this class interleaves both: while {@link #isHandshakeComplete()}
 * is false, {@link #readAndUnwrap} and {@link #pumpHandshakeOnWritable} drive
 * the handshake state machine — including running delegated tasks
 * synchronously. RSA/EC key-exchange tasks complete in low-single-digit
 * milliseconds, cheap enough not to warrant a dedicated executor on the
 * latency-sensitive Raft peer path (this mirrors how this codebase already
 * runs other bounded CPU-bound work, e.g. HMAC verification, directly on the
 * selector thread). Once the handshake completes, the same {@code readAndUnwrap}
 * and {@link #wrapApplicationData} carry decrypted/encrypted application bytes.
 */
public final class TlsChannel {

    /** Zero-capacity buffer used to drive handshake-only wrap() calls. */
    private static final ByteBuffer EMPTY = ByteBuffer.allocate(0);

    /** Outcome of a {@link #readAndUnwrap} call. */
    public enum ReadOutcome {
        /** The peer closed the connection (EOF or a TLS close_notify). */
        PEER_CLOSED,
        /** {@code appOut} has no room for the next decrypted record — no input
         *  was consumed; the caller should grow {@code appOut} and call again. */
        NEED_BIGGER_APP_BUFFER,
        /** Normal outcome: some progress was made (application bytes decrypted,
         *  a handshake record consumed, or simply nothing new was available). */
        PROGRESS
    }

    private final SSLEngine engine;
    private final SocketChannel channel;

    // Raw ciphertext read from the socket, not yet unwrapped. Grows like
    // ConnectionContext.readBuf if a single TLS record exceeds the initial size.
    private ByteBuffer netIn;
    // Ciphertext already wrapped and queued for the socket; flushed
    // opportunistically, mirroring ConnectionContext.writeQueue's own
    // partial-write handling for the plaintext path.
    private final Deque<ByteBuffer> netOutQueue = new ArrayDeque<>();
    // Scratch buffer reused across wrap() calls, sized to the session's packet size.
    private ByteBuffer wrapScratch;

    private volatile boolean handshakeComplete;

    public TlsChannel(SSLEngine engine, SocketChannel channel) throws SSLException {
        this.engine = engine;
        this.channel = channel;
        int netSize = Math.max(engine.getSession().getPacketBufferSize(), 16 * 1024);
        this.netIn = ByteBuffer.allocate(netSize);
        this.wrapScratch = ByteBuffer.allocate(netSize);
        engine.beginHandshake();
    }

    public SSLEngine engine() {
        return engine;
    }

    public boolean isHandshakeComplete() {
        return handshakeComplete;
    }

    /** True if there is already-wrapped ciphertext waiting to be flushed, or the
     *  engine currently wants to produce a handshake message — i.e. the caller
     *  should keep {@code OP_WRITE} armed. */
    public boolean needsWrite() {
        return !netOutQueue.isEmpty()
            || engine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_WRAP;
    }

    /**
     * Reads raw bytes from the socket and unwraps as many complete TLS records
     * as are available, appending decrypted application bytes into
     * {@code appOut} (which must be in write mode, e.g. freshly compact()ed).
     * Drives the handshake forward as a side effect, including synchronously
     * flushing any handshake response bytes the engine produces.
     */
    public ReadOutcome readAndUnwrap(ByteBuffer appOut) throws IOException {
        int n = channel.read(netIn);
        if (n == -1) {
            return ReadOutcome.PEER_CLOSED;
        }
        netIn.flip();
        try {
            return unwrapLoop(appOut);
        } finally {
            netIn.compact();
            growNetInIfNeeded();
        }
    }

    private ReadOutcome unwrapLoop(ByteBuffer appOut) throws IOException {
        while (true) {
            if (!netIn.hasRemaining()) {
                return ReadOutcome.PROGRESS;
            }
            SSLEngineResult result;
            try {
                result = engine.unwrap(netIn, appOut);
            } catch (SSLException e) {
                throw new IOException("TLS unwrap failed", e);
            }
            switch (result.getStatus()) {
                case BUFFER_UNDERFLOW:
                    // Not enough net bytes for a complete record yet — normal;
                    // wait for the next socket read.
                    return ReadOutcome.PROGRESS;
                case BUFFER_OVERFLOW:
                    // appOut has no room; no input was consumed, so a retry with
                    // a bigger appOut will make progress on the same bytes.
                    return ReadOutcome.NEED_BIGGER_APP_BUFFER;
                case CLOSED:
                    return ReadOutcome.PEER_CLOSED;
                case OK:
                    break;
                default:
                    return ReadOutcome.PROGRESS;
            }
            if (!pumpHandshakeStatus()) {
                // The engine produced a handshake message that could not be
                // fully flushed synchronously (rare) — the caller must arm
                // OP_WRITE (see needsWrite()) and retry later.
                return ReadOutcome.PROGRESS;
            }
        }
    }

    /**
     * Advances the handshake state machine as far as it can go without more
     * network input: runs delegated tasks synchronously and wraps+flushes any
     * handshake bytes the engine needs to send.
     *
     * @return false if a wrap's output could not be fully flushed to the
     *         socket (caller must keep {@code OP_WRITE} armed and retry)
     */
    private boolean pumpHandshakeStatus() throws IOException {
        while (true) {
            SSLEngineResult.HandshakeStatus hs = engine.getHandshakeStatus();
            switch (hs) {
                case NEED_TASK:
                    Runnable task;
                    while ((task = engine.getDelegatedTask()) != null) {
                        task.run();
                    }
                    break;
                case NEED_WRAP:
                    if (!wrapHandshakeMessage()) {
                        return false;
                    }
                    break;
                case FINISHED:
                    handshakeComplete = true;
                    return true;
                case NOT_HANDSHAKING:
                    handshakeComplete = true;
                    return true;
                case NEED_UNWRAP:
                case NEED_UNWRAP_AGAIN:
                default:
                    // Needs more network input to continue — the caller's
                    // unwrap loop will pick this back up on the next read.
                    return true;
            }
        }
    }

    /** Wraps a zero-length buffer to produce the next handshake message and
     *  attempts to flush it immediately. Returns false if it could not be
     *  fully flushed (leftover bytes are queued for the next OP_WRITE). */
    private boolean wrapHandshakeMessage() throws IOException {
        wrapScratch.clear();
        SSLEngineResult result;
        try {
            result = engine.wrap(EMPTY, wrapScratch);
        } catch (SSLException e) {
            throw new IOException("TLS handshake wrap failed", e);
        }
        if (result.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
            growWrapScratch();
            return wrapHandshakeMessage();
        }
        if (result.getStatus() == SSLEngineResult.Status.CLOSED) {
            throw new IOException("TLS engine closed during handshake wrap");
        }
        wrapScratch.flip();
        if (wrapScratch.hasRemaining()) {
            netOutQueue.add(copyOf(wrapScratch));
        }
        return flushNetOut();
    }

    /**
     * Wraps application bytes for sending. Must only be called once the
     * handshake is complete. Consumes all of {@code appIn}; wrapped ciphertext
     * is queued (see {@link #flushNetOut()}) rather than written directly, so
     * callers can batch multiple application buffers before flushing.
     */
    public void wrapApplicationData(ByteBuffer appIn) throws IOException {
        while (appIn.hasRemaining()) {
            wrapScratch.clear();
            SSLEngineResult result;
            try {
                result = engine.wrap(appIn, wrapScratch);
            } catch (SSLException e) {
                throw new IOException("TLS wrap failed", e);
            }
            if (result.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
                growWrapScratch();
                continue;
            }
            if (result.getStatus() == SSLEngineResult.Status.CLOSED) {
                throw new IOException("TLS engine closed during wrap");
            }
            wrapScratch.flip();
            netOutQueue.add(copyOf(wrapScratch));
        }
    }

    /**
     * Flushes queued ciphertext to the socket.
     *
     * @return true if the queue is now fully drained, false if the socket
     *         buffer is full (caller must keep {@code OP_WRITE} armed)
     */
    public boolean flushNetOut() throws IOException {
        ByteBuffer buf = netOutQueue.peek();
        while (buf != null) {
            channel.write(buf);
            if (buf.hasRemaining()) {
                return false;
            }
            netOutQueue.poll();
            buf = netOutQueue.peek();
        }
        return true;
    }

    /**
     * Advances the handshake using only currently-buffered state (no new
     * socket read) — used when {@code OP_WRITE} fires during a pending
     * handshake, e.g. to finish flushing a previously-partial wrap.
     *
     * @return false if it could not make progress because a previous partial
     *         write is still draining
     */
    public boolean pumpHandshakeOnWritable() throws IOException {
        if (!flushNetOut()) {
            return false;
        }
        return pumpHandshakeStatus();
    }

    /** Best-effort TLS close_notify — used during connection teardown. */
    public void closeOutbound() {
        try {
            engine.closeOutbound();
            wrapScratch.clear();
            engine.wrap(EMPTY, wrapScratch);
            wrapScratch.flip();
            if (wrapScratch.hasRemaining()) {
                channel.write(wrapScratch);
            }
        } catch (Exception ignored) {
            // best-effort on shutdown — the connection is being torn down anyway
        }
    }

    private void growNetInIfNeeded() {
        if (!netIn.hasRemaining()) {
            ByteBuffer bigger = ByteBuffer.allocate(netIn.capacity() * 2);
            netIn.flip();
            bigger.put(netIn);
            netIn = bigger;
        }
    }

    private void growWrapScratch() {
        wrapScratch = ByteBuffer.allocate(wrapScratch.capacity() * 2);
    }

    private static ByteBuffer copyOf(ByteBuffer flipped) {
        ByteBuffer copy = ByteBuffer.allocate(flipped.remaining());
        copy.put(flipped).flip();
        return copy;
    }
}
