package io.kronos.server;

import io.kronos.common.config.KronosConfig;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;

/**
 * Item 86 — Embedded-mode API. Wraps a fully-started Kronos node and exposes
 * typed KV operations for use without an HTTP layer. Intended for tests,
 * embedded deployments, or library usage.
 *
 * <pre>
 *   KronosNode node = KronosNode.start(config);
 *   node.put("k", "v".getBytes()).get();
 *   byte[] val = node.get("k").get();
 *   node.stop();
 * </pre>
 */
public final class KronosNode {

    private final RaftNode       raft;
    private final KvStateMachine sm;
    private final Runnable       stopper;

    private KronosNode(RaftNode raft, KvStateMachine sm, Runnable stopper) {
        this.raft    = raft;
        this.sm      = sm;
        this.stopper = stopper;
    }

    /**
     * Starts a fully-wired Kronos node from the given config and returns a
     * {@link KronosNode} handle. Equivalent to {@link NodeBootstrap#start()} but
     * returns handles for programmatic use.
     */
    public static KronosNode start(KronosConfig config) throws IOException {
        return NodeBootstrap.startEmbedded(config);
    }

    /** Factory used by NodeBootstrap — internal. */
    static KronosNode of(RaftNode raft, KvStateMachine sm, Runnable stopper) {
        return new KronosNode(raft, sm, stopper);
    }

    /** Linearizable GET: confirms leadership, then reads from the local state machine. */
    public CompletableFuture<byte[]> get(String key) {
        return raft.confirmLeadership().thenApply(v -> sm.get(key));
    }

    /** Stale (possibly follower-served) GET. Returns immediately without leadership check. */
    public CompletableFuture<byte[]> getStale(String key) {
        return CompletableFuture.completedFuture(sm.get(key));
    }

    /**
     * Linearizable PUT. Returns the log index at which the write was committed.
     */
    public CompletableFuture<Long> put(String key, byte[] value) {
        byte[] cmd = CommandEncoder.encodePut(key, value);
        return raft.appendCommandWithResult(cmd)
            .thenApply(res -> res.index().value());
    }

    /**
     * Linearizable DELETE. Returns the log index at which the delete was committed.
     */
    public CompletableFuture<Long> delete(String key) {
        byte[] cmd = CommandEncoder.encodeDelete(key);
        return raft.appendCommandWithResult(cmd)
            .thenApply(res -> res.index().value());
    }

    /**
     * Linearizable CAS. Returns {@code true} if the swap was applied (expected matched),
     * {@code false} if the compare failed.
     */
    public CompletableFuture<Boolean> cas(String key, byte[] expected, byte[] newValue) {
        byte[] cmd = CommandEncoder.encodeCas(key, expected, newValue);
        return raft.appendCommandWithResult(cmd)
            .thenApply(res -> Boolean.TRUE.equals(res.result()));
    }

    /** Returns the underlying {@link RaftNode} for advanced usage. */
    public RaftNode raftNode() { return raft; }

    /** Returns the underlying {@link KvStateMachine} for advanced usage. */
    public KvStateMachine stateMachine() { return sm; }

    /** Stops all node components (Raft, NIO, HTTP). */
    public void stop() {
        stopper.run();
    }
}
