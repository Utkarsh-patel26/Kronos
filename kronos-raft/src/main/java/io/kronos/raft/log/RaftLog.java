package io.kronos.raft.log;

import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.Term;

import java.util.List;
import java.util.concurrent.CompletableFuture;

public interface RaftLog {
    /** Last entry, or a sentinel with term=ZERO and index=ZERO if the log is empty. */
    LogEntry lastEntry();

    /** Entry at the given 1-based index, or the sentinel if index is ZERO. */
    LogEntry entryAt(LogIndex index);

    void append(LogEntry entry);

    /**
     * Append a batch of consecutive entries. Persistent implementations override this
     * to make the whole batch durable with a single fsync instead of one per entry.
     */
    default void appendAll(List<LogEntry> batch) {
        for (LogEntry e : batch) {
            append(e);
        }
    }

    /**
     * Issue 207 — async append: add {@code batch} to in-memory log immediately and
     * return a future that completes once the batch is durable on disk. The caller
     * MUST NOT send a success response until the future completes.
     * The default calls {@link #appendAll} synchronously and returns a completed future
     * so in-memory implementations (tests) need no changes.
     */
    default CompletableFuture<Void> appendAllAsync(List<LogEntry> batch) {
        if (batch.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        try {
            appendAll(batch);
            return CompletableFuture.completedFuture(null);
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /** All entries at index >= from (inclusive). Returns an empty list if none exist. */
    List<LogEntry> entriesFrom(LogIndex from);

    /**
     * Up to {@code limit} entries at index >= from. Overridden by implementations to
     * avoid copying the whole tail when only a batch is needed (the replication path
     * only ever sends a bounded batch per AppendEntries).
     */
    default List<LogEntry> entriesFrom(LogIndex from, int limit) {
        List<LogEntry> all = entriesFrom(from);
        return all.size() > limit ? List.copyOf(all.subList(0, limit)) : all;
    }

    /** Remove all entries with index >= from (used for conflict resolution). */
    void truncateFrom(LogIndex from);

    int size();

    /**
     * Approximate total byte size of in-memory log payload bytes (excludes WAL overhead).
     * Used for byte-based snapshot thresholds (issue 271). Implementations that keep a
     * payload mirror should override this for an accurate count; the default returns 0.
     */
    default long sizeBytes() { return 0L; }

    /** Index of the last entry covered by the most recent snapshot; ZERO if no snapshot. */
    default LogIndex snapshotIndex() { return LogIndex.ZERO; }

    /** Discard all in-memory entries and set the snapshot boundary. */
    default void resetToSnapshot(LogIndex lastIndex, Term lastTerm) {}
}
