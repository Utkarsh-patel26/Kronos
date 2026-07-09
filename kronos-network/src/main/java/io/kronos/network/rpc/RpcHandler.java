package io.kronos.network.rpc;

import java.util.concurrent.CompletableFuture;

/**
 * Handler for one Raft RPC message type.
 *
 * <p>Called on the Raft event-queue thread with the raw request body bytes.
 * Returns the raw response body bytes that will be sent back to the caller.
 *
 * <p>The two-argument {@link #handle(byte[], String)} overload carries the
 * authenticated peer ID from the connection's cluster-auth handshake (null when
 * no cluster secret is configured). Override it to perform caller-identity
 * validation; the default delegates to the single-argument variant so existing
 * handlers are unaffected.
 *
 * <p>Handlers that need to offload blocking work (e.g. WAL fsync) to a separate
 * thread should override {@link #handleAsync(byte[], String)} instead. The
 * dispatcher calls {@code handleAsync} exclusively; the default wraps
 * {@link #handle(byte[], String)} synchronously so all existing handlers continue
 * to work without change.
 */
public interface RpcHandler {
    byte[] handle(byte[] body);

    /** Handle with the authenticated peer ID (Issue 287). Null = no auth configured. */
    default byte[] handle(byte[] body, String authenticatedPeerId) {
        return handle(body);
    }

    /**
     * Async variant with authenticated peer ID (Issues 207 + 287).
     * Override to return a future that completes after any blocking work (WAL fsync).
     * The default wraps {@link #handle(byte[], String)} synchronously.
     */
    default CompletableFuture<byte[]> handleAsync(byte[] body, String authenticatedPeerId) {
        try {
            return CompletableFuture.completedFuture(handle(body, authenticatedPeerId));
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    default CompletableFuture<byte[]> handleAsync(byte[] body) {
        return handleAsync(body, null);
    }
}
