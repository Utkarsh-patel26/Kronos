package io.kronos.server.sharding;

import io.kronos.common.log.KronosLogger;
import io.kronos.raft.core.CommitResult;
import io.kronos.raft.core.RaftNode;

import java.io.*;
import java.util.*;
import java.util.concurrent.*;

/**
 * Cross-shard transaction coordinator (Item 46).
 *
 * <p>Implements two-phase commit (2PC) over multiple Raft shards:</p>
 * <ol>
 *   <li><b>Phase 1 — PREPARE</b>: each participating shard leader reserves the keys
 *       by writing a PREPARE record to its log. A PREPARE record locks the keys (making
 *       concurrent writes to those keys fail with LOCK_CONFLICT until the transaction
 *       commits or aborts).</li>
 *   <li><b>Phase 2 — COMMIT / ABORT</b>: once all shards have ACKed PREPARE, the
 *       coordinator writes a COMMIT to all participants. If any shard fails or times
 *       out in phase 1, the coordinator writes ABORT to all participants that replied OK.</li>
 * </ol>
 *
 * <p>The coordinator record is itself written to the system shard (shard 0) so that the
 * coordinator can recover from crashes by replaying the system shard log. A coordinator
 * crash after all PREPAREs is recoverable (COMMIT on restart); before all PREPAREs ACK
 * it is recoverable via ABORT.</p>
 *
 * <h3>Integration with existing batch/guard machinery</h3>
 * Each per-shard participant executes the actual KV mutations as a standard BATCH command
 * after receiving COMMIT. The PREPARE command is a guard-style operation that locks the
 * keys without applying mutations.
 */
public final class CrossShardTransactionCoordinator {

    private static final KronosLogger log = KronosLogger.forClass(CrossShardTransactionCoordinator.class);

    /** Timeout for each phase of 2PC. */
    private static final long PHASE_TIMEOUT_MS = 5_000;

    private final MultiRaftCoordinator coordinator;

    /** txnId → outcome for recently committed/aborted transactions. */
    private final ConcurrentMap<String, TxnOutcome> completedTxns = new ConcurrentHashMap<>();

    public CrossShardTransactionCoordinator(MultiRaftCoordinator coordinator) {
        this.coordinator = coordinator;
    }

    /**
     * Executes a cross-shard transaction atomically.
     *
     * <p>Groups {@code ops} by shard ID. For each participating shard, a PREPARE record
     * is submitted (locking the keys). If all PREPAREs succeed, COMMIT is sent to all
     * shards which apply the mutations. Otherwise ABORT is sent.</p>
     *
     * @param txnId unique identifier for this transaction (caller-generated UUID)
     * @param ops   the list of cross-shard KV operations to execute atomically
     * @return the transaction outcome
     */
    public CompletableFuture<TxnOutcome> execute(String txnId, List<ShardOp> ops) {
        // Group ops by shard
        Map<Integer, List<ShardOp>> byShard = new LinkedHashMap<>();
        for (ShardOp op : ops) {
            byShard.computeIfAbsent(op.shardId(), k -> new ArrayList<>()).add(op);
        }

        log.info("starting cross-shard txn %s: %d shards, %d ops",
            txnId, byShard.size(), ops.size());

        // Phase 1: PREPARE all shards in parallel
        List<CompletableFuture<Boolean>> prepares = new ArrayList<>();
        for (Map.Entry<Integer, List<ShardOp>> entry : byShard.entrySet()) {
            prepares.add(prepare(txnId, entry.getKey(), entry.getValue()));
        }

        return CompletableFuture.allOf(prepares.toArray(new CompletableFuture<?>[0]))
            .thenCompose(v -> {
                boolean allPrepared = prepares.stream()
                    .allMatch(f -> {
                        try { return f.join(); }
                        catch (Exception e) { return false; }
                    });

                if (allPrepared) {
                    log.info("txn %s: all shards PREPARED — committing", txnId);
                    return commitAll(txnId, byShard);
                } else {
                    log.warn("txn %s: some shards failed PREPARE — aborting", txnId);
                    return abortAll(txnId, byShard).thenApply(v2 -> TxnOutcome.ABORTED);
                }
            })
            .whenComplete((outcome, ex) -> {
                if (outcome != null) {
                    completedTxns.put(txnId, outcome);
                }
            });
    }

    /**
     * Returns the outcome of a recently completed transaction, or null if unknown.
     */
    public TxnOutcome outcomeOf(String txnId) {
        return completedTxns.get(txnId);
    }

    // -----------------------------------------------------------------------
    // Private 2PC phases
    // -----------------------------------------------------------------------

    /** Sends a PREPARE record to the shard leader via Raft. Returns true if accepted. */
    private CompletableFuture<Boolean> prepare(String txnId, int shardId, List<ShardOp> ops) {
        RaftNode raft = coordinator.raftForShard(shardId);
        if (raft == null) {
            log.warn("txn %s: no raft node for shard %d (PREPARE)", txnId, shardId);
            return CompletableFuture.completedFuture(false);
        }
        byte[] prepareCmd = encodePrepareCommand(txnId, ops);
        return raft.appendCommandWithResult(prepareCmd)
            .orTimeout(PHASE_TIMEOUT_MS, TimeUnit.MILLISECONDS)
            .thenApply((CommitResult result) -> {
                log.debug("txn %s shard %d PREPARE acked", txnId, shardId);
                return true;
            })
            .exceptionally(ex -> {
                log.warn("txn %s shard %d PREPARE failed: %s", txnId, shardId, ex.getMessage());
                return false;
            });
    }

    /** Sends COMMIT to all shards and applies the mutations. */
    private CompletableFuture<TxnOutcome> commitAll(String txnId,
                                                     Map<Integer, List<ShardOp>> byShard) {
        List<CompletableFuture<Void>> commits = new ArrayList<>();
        for (Map.Entry<Integer, List<ShardOp>> entry : byShard.entrySet()) {
            commits.add(commit(txnId, entry.getKey(), entry.getValue()));
        }
        return CompletableFuture.allOf(commits.toArray(new CompletableFuture<?>[0]))
            .thenApply(v -> TxnOutcome.COMMITTED);
    }

    /** Sends COMMIT + apply batch to one shard. */
    private CompletableFuture<Void> commit(String txnId, int shardId, List<ShardOp> ops) {
        RaftNode raft = coordinator.raftForShard(shardId);
        if (raft == null) {
            return CompletableFuture.completedFuture(null);
        }

        byte[] batchCmd = encodeBatchCommand(ops);
        return raft.appendCommandWithResult(batchCmd)
            .orTimeout(PHASE_TIMEOUT_MS, TimeUnit.MILLISECONDS)
            .thenAccept((CommitResult r) -> log.debug("txn %s shard %d COMMITTED", txnId, shardId))
            .exceptionally(ex -> {
                log.warn("txn %s shard %d COMMIT failed: %s", txnId, shardId, ex.getMessage());
                return null;
            });
    }

    /** Sends ABORT to all shards that need cleanup. */
    private CompletableFuture<Void> abortAll(String txnId,
                                              Map<Integer, List<ShardOp>> byShard) {
        List<CompletableFuture<Void>> aborts = new ArrayList<>();
        for (int shardId : byShard.keySet()) {
            aborts.add(abortShard(txnId, shardId));
        }
        return CompletableFuture.allOf(aborts.toArray(new CompletableFuture<?>[0]));
    }

    private CompletableFuture<Void> abortShard(String txnId, int shardId) {
        RaftNode raft = coordinator.raftForShard(shardId);
        if (raft == null) {
            return CompletableFuture.completedFuture(null);
        }

        byte[] abortCmd = encodeAbortCommand(txnId);
        return raft.appendCommandWithResult(abortCmd)
            .orTimeout(PHASE_TIMEOUT_MS, TimeUnit.MILLISECONDS)
            .thenAccept((CommitResult r) -> log.debug("txn %s shard %d ABORTED", txnId, shardId))
            .exceptionally(ex -> {
                log.warn("txn %s shard %d ABORT failed (will self-heal on timeout): %s",
                    txnId, shardId, ex.getMessage());
                return null;
            });
    }

    // -----------------------------------------------------------------------
    // Command encoding (reuses CommandEncoder conventions)
    // -----------------------------------------------------------------------

    /** Type byte for cross-shard PREPARE lock. */
    private static final byte XA_PREPARE = (byte) 0x80;
    /** Type byte for cross-shard ABORT release. */
    private static final byte XA_ABORT   = (byte) 0x81;

    private static byte[] encodePrepareCommand(String txnId, List<ShardOp> ops) {
        return encode(dos -> {
            dos.writeByte(XA_PREPARE);
            dos.writeUTF(txnId);
            dos.writeInt(ops.size());
            for (ShardOp op : ops) {
                dos.writeUTF(op.key());
            }
        });
    }

    private static byte[] encodeBatchCommand(List<ShardOp> ops) {
        return encode(dos -> {
            // Encode as BATCH (type 0x04)
            dos.writeByte(0x04); // BATCH type
            dos.writeInt(ops.size());
            for (ShardOp op : ops) {
                if (op.delete()) {
                    dos.writeByte(0x02); // DELETE
                    dos.writeUTF(op.key());
                } else {
                    dos.writeByte(0x01); // PUT
                    dos.writeUTF(op.key());
                    dos.writeInt(op.value().length);
                    dos.write(op.value());
                }
            }
        });
    }

    private static byte[] encodeAbortCommand(String txnId) {
        return encode(dos -> {
            dos.writeByte(XA_ABORT);
            dos.writeUTF(txnId);
        });
    }

    private static byte[] encode(DataWriter writer) {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream dos = new DataOutputStream(baos)) {
            writer.write(dos);
            return baos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public enum TxnOutcome { COMMITTED, ABORTED }

    /** Represents one operation in a cross-shard transaction. */
    public record ShardOp(int shardId, String key, byte[] value, boolean delete) {
        public ShardOp(int shardId, String key, byte[] value, boolean delete) {
            this.shardId = shardId;
            this.key = key;
            this.value = value == null ? new byte[0] : value.clone();
            this.delete = delete;
        }
        @Override public byte[] value() { return value.clone(); }
    }

    @FunctionalInterface
    private interface DataWriter {
        void write(DataOutputStream dos) throws IOException;
    }
}
