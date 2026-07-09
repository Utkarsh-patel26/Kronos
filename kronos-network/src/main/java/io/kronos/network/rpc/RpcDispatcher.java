package io.kronos.network.rpc;

import io.kronos.common.log.KronosLogger;
import io.kronos.network.channel.ConnectionContext;
import io.kronos.network.protocol.Frame;
import io.kronos.network.protocol.FrameEncoder;
import io.kronos.network.protocol.MessageType;

import java.nio.ByteBuffer;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.BiConsumer;

/**
 * Routes incoming request frames to registered handlers and writes responses
 * back through the connection.
 *
 * <p>Usage:
 * <pre>{@code
 *   RpcDispatcher dispatcher = new RpcDispatcher(executor);
 *   NioServer server = new NioServer(host, port, dispatcher::dispatch);
 *   dispatcher.setWriter(server::enqueueWrite);
 *   dispatcher.register(MessageType.REQUEST_VOTE_REQUEST, body -> { ... });
 * }</pre>
 */
public final class RpcDispatcher {

    private static final KronosLogger log = KronosLogger.forClass(RpcDispatcher.class);

    private final Map<MessageType, RpcHandler>       handlers;
    private final Executor                           executor;
    private       BiConsumer<ConnectionContext, ByteBuffer> writer;

    public RpcDispatcher(Executor executor) {
        this.handlers = new EnumMap<>(MessageType.class);
        this.executor = executor;
    }

    /** Wire up the write-back path. Must be called before any frames arrive. */
    public void setWriter(BiConsumer<ConnectionContext, ByteBuffer> writer) {
        this.writer = writer;
    }

    public void register(MessageType type, RpcHandler handler) {
        if (!type.isRequest()) {
            throw new IllegalArgumentException("can only register handlers for request types, got: " + type);
        }
        handlers.put(type, handler);
    }

    /**
     * Dispatch one frame. Called by the NIO thread; hands work off to the
     * executor so Raft logic never blocks the selector loop.
     *
     * <p>When a request arrives for an unregistered type (startup race, mixed-version
     * cluster, forged frame) we send back an empty response with the matching response
     * type rather than dropping silently. The caller decodes an empty body and fails
     * fast with a decode error instead of blocking for the full RPC timeout — making
     * "peer does not support this message type" diagnosable in the caller's log.
     */
    public void dispatch(Frame frame, ConnectionContext ctx) {
        RpcHandler handler = handlers.get(frame.type());
        if (handler == null) {
            if (frame.type().isRequest()) {
                // Reply immediately so the caller fails fast rather than timing out.
                // The empty body will cause a decode exception at the call site.
                log.warn("no handler for request type %s (reqId=%d) — sending empty NACK",
                    frame.type(), frame.reqId());
                BiConsumer<ConnectionContext, ByteBuffer> w = writer;
                if (w != null) {
                    try {
                        Frame nack = new Frame(frame.type().responseType(), frame.reqId(), new byte[0]);
                        w.accept(ctx, FrameEncoder.encode(nack));
                    } catch (RuntimeException e) {
                        log.warn("failed to send NACK for %s: %s", frame.type(), e.getMessage());
                    }
                }
            } else {
                log.warn("unexpected response-type frame %s on inbound connection (reqId=%d) — dropped",
                    frame.type(), frame.reqId());
            }
            return;
        }
        try {
            executor.execute(() -> {
                BiConsumer<ConnectionContext, ByteBuffer> w = writer;
                if (w == null) {
                    log.warn("no writer wired; dropping response for %s", frame.type());
                    return;
                }
                // handleAsync runs the synchronous part on this executor thread (raft thread),
                // then returns a future that may complete on another thread (WAL executor).
                // enqueueWrite is thread-safe so sending from the WAL executor is safe.
                handler.handleAsync(frame.body(), ctx.authenticatedPeerId()).whenComplete((responseBody, ex) -> {
                    if (ex != null) {
                        log.warn("handler for %s failed: %s", frame.type(), ex.getMessage());
                        return;
                    }
                    try {
                        Frame response = new Frame(frame.type().responseType(), frame.reqId(), responseBody);
                        w.accept(ctx, FrameEncoder.encode(response));
                    } catch (RuntimeException e) {
                        log.warn("failed to encode/send response for %s: %s", frame.type(), e.getMessage());
                    }
                });
            });
        } catch (RejectedExecutionException ignored) {
            // Executor shut down — node is stopping, drop the frame silently.
        }
    }
}
