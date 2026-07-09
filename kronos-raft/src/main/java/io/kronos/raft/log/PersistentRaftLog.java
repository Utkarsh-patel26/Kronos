package io.kronos.raft.log;

import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.Term;
import io.kronos.storage.wal.WriteAheadLog;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * WAL-backed {@link RaftLog}. In-memory list mirrors the WAL for O(1) access;
 * the WAL provides durability across restarts.
 *
 * <p>Entries whose index is at or below {@code snapshotBase.index()} have been
 * compacted into a snapshot and are no longer stored in memory. The snapshot base
 * entry acts as a sentinel for the log-consistency checks.
 *
 * <p><strong>Persist-before-publish contract:</strong> every entry that appears in
 * the in-memory {@code entries} list MUST already be durably written to the WAL.
 * The reverse is not required — the WAL may contain entries not yet visible in
 * memory during a crash-recovery replay — but the forward direction is a hard
 * invariant: if the WAL fsync fails, the entry must NOT be added to {@code entries}.
 * Violating this would let the leader respond to a write as "committed" while that
 * entry is actually missing from the durable log, breaking durability on restart.
 * All append methods below enforce this by staging entries outside the list and
 * publishing them only after {@code wal.persistAll()} returns successfully.
 *
 * <p>Not thread-safe — must only be accessed from the Raft thread.
 */
public final class PersistentRaftLog implements RaftLog {

    private static final LogEntry SENTINEL = new LogEntry(Term.ZERO, LogIndex.ZERO, new byte[0]);

    private final WriteAheadLog wal;
    private final List<LogEntry> entries = new ArrayList<>();
    /** The snapshot boundary: entries at or below this index have been compacted. */
    private LogEntry snapshotBase;

    /** Construct with no prior snapshot (fresh node). */
    public PersistentRaftLog(WriteAheadLog wal) {
        this(wal, null);
    }

    /**
     * Construct with a known snapshot base (used when restarting a node that has
     * taken at least one snapshot). WAL entries at or below {@code initialSnapshotBase}
     * are skipped during recovery.
     */
    public PersistentRaftLog(WriteAheadLog wal, LogEntry initialSnapshotBase) {
        this.wal          = wal;
        this.snapshotBase = initialSnapshotBase != null ? initialSnapshotBase : SENTINEL;
        recover();
    }

    private void recover() {
        try {
            long snapIdx = snapshotBase.index().value();
            long expected = snapIdx + 1; // first non-compacted index we expect to see
            for (LogEntry e : wal.recover()) {
                long idx = e.index().value();
                if (idx <= snapIdx) {
                    continue; // covered by the snapshot
                }
                // The in-memory log must be contiguous from snapshotBase+1: a gap means
                // the snapshot and WAL are inconsistent (e.g. a segment was lost), and
                // silently accepting it would corrupt every index→offset calculation.
                if (idx != expected) {
                    throw new UncheckedIOException(new IOException(
                        "WAL gap during recovery: expected index " + expected
                        + " but found " + idx + " (snapshot base=" + snapIdx + ")"));
                }
                entries.add(e);
                expected++;
            }
        } catch (IOException e) {
            throw new UncheckedIOException("WAL recovery failed", e);
        }
    }

    @Override
    public LogEntry lastEntry() {
        return entries.isEmpty() ? snapshotBase : entries.get(entries.size() - 1);
    }

    @Override
    public LogEntry entryAt(LogIndex index) {
        if (index.value() == 0) {
            return SENTINEL;
        }
        if (index.equals(snapshotBase.index())) {
            return snapshotBase;
        }
        long snapIdx = snapshotBase.index().value();
        long offset  = index.value() - snapIdx - 1;
        if (offset < 0 || offset >= entries.size()) {
            throw new IndexOutOfBoundsException("no entry at index " + index.value()
                + " (snapshot base=" + snapIdx + ", in-memory entries=" + entries.size() + ")");
        }
        return entries.get((int) offset);
    }

    @Override
    public void append(LogEntry entry) {
        // Persist first; add to the in-memory mirror only on success (contract above).
        try {
            wal.persist(entry);
        } catch (IOException e) {
            // entry was NOT added to entries — in-memory log is consistent with the WAL.
            throw new UncheckedIOException("WAL persist failed for index " + entry.index(), e);
        }
        entries.add(entry);
    }

    @Override
    public void appendAll(List<LogEntry> batch) {
        if (batch.isEmpty()) {
            return;
        }
        // Persist the entire batch with a single fsync before publishing any entry to
        // the in-memory mirror. WriteAheadLog.persistAll rolls back the active segment
        // position on IOException, so a partial channel write does not leave a torn
        // record. Our in-memory list is not touched until the call below returns cleanly,
        // so a failure here leaves entries[] consistent with the durable WAL.
        try {
            wal.persistAll(batch);
        } catch (IOException e) {
            // None of the batch entries were added to entries — caller may retry.
            throw new UncheckedIOException(
                "WAL persist failed for batch [" + batch.getFirst().index()
                + ".." + batch.getLast().index() + "]", e);
        }
        entries.addAll(batch);
    }

    /**
     * Issue 207 — async follower append: publish entries to in-memory log immediately
     * (on the raft thread), then submit the WAL fsync to the WAL executor.
     * On fsync failure, in-memory entries are rolled back so the log stays consistent.
     */
    @Override
    public CompletableFuture<Void> appendAllAsync(List<LogEntry> batch) {
        if (batch.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        int rollbackFrom = entries.size();
        entries.addAll(batch);

        return wal.persistAsync(batch).exceptionally(ex -> {
            if (entries.size() > rollbackFrom) {
                entries.subList(rollbackFrom, entries.size()).clear();
            }
            if (ex instanceof RuntimeException re) {
                throw re;
            }
            throw new UncheckedIOException("WAL persistAsync failed",
                ex instanceof java.io.IOException ioe ? ioe : new java.io.IOException(ex));
        });
    }

    @Override
    public List<LogEntry> entriesFrom(LogIndex from) {
        long snapIdx = snapshotBase.index().value();
        if (from.value() <= snapIdx) {
            return List.copyOf(entries);
        }
        int offset = (int) (from.value() - snapIdx - 1);
        if (offset >= entries.size()) {
            return List.of();
        }
        return List.copyOf(entries.subList(offset, entries.size()));
    }

    @Override
    public List<LogEntry> entriesFrom(LogIndex from, int limit) {
        if (limit <= 0) {
            return List.of();
        }
        long snapIdx = snapshotBase.index().value();
        int offset = from.value() <= snapIdx ? 0 : (int) (from.value() - snapIdx - 1);
        if (offset >= entries.size()) {
            return List.of();
        }
        int end = (int) Math.min((long) offset + limit, entries.size());
        return List.copyOf(entries.subList(offset, end));
    }

    @Override
    public void truncateFrom(LogIndex from) {
        try {
            wal.truncateFrom(from);
        } catch (IOException e) {
            throw new UncheckedIOException("WAL truncate failed", e);
        }
        long snapIdx = snapshotBase.index().value();
        if (from.value() <= snapIdx) {
            entries.clear();
            return;
        }
        int offset = (int) (from.value() - snapIdx - 1);
        if (offset < entries.size()) {
            entries.subList(offset, entries.size()).clear();
        }
    }

    @Override
    public int size() {
        return entries.size();
    }

    @Override
    public long sizeBytes() {
        long total = 0L;
        for (LogEntry e : entries) {
            total += e.payloadLength();
        }
        return total;
    }

    @Override
    public LogIndex snapshotIndex() {
        return snapshotBase.index();
    }

    @Override
    public void resetToSnapshot(LogIndex lastIndex, Term lastTerm) {
        // Compaction must only discard entries the snapshot covers (index <= lastIndex).
        // Entries beyond it must be kept: on a leader these are in-flight, not-yet-
        // committed entries that clearing would silently lose; on a follower installing
        // a snapshot they are reconciled by the next AppendEntries consistency check.
        long lastVal = lastIndex.value();
        entries.removeIf(e -> e.index().value() <= lastVal);
        snapshotBase = new LogEntry(lastTerm, lastIndex, new byte[0]);
        try {
            wal.deleteSegmentsBefore(lastIndex);
        } catch (IOException e) {
            throw new UncheckedIOException("WAL compaction failed", e);
        }
    }
}
