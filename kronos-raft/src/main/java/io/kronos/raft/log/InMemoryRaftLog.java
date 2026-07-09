package io.kronos.raft.log;

import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.Term;

import java.util.ArrayList;
import java.util.List;

/**
 * In-memory Raft log. Not thread-safe — must only be accessed from the raft thread.
 * Phase 5 will replace this with a WAL-backed implementation.
 */
public final class InMemoryRaftLog implements RaftLog {

    private static final LogEntry SENTINEL = new LogEntry(Term.ZERO, LogIndex.ZERO, new byte[0]);

    private final List<LogEntry> entries = new ArrayList<>();
    /** Snapshot base sentinel — updated by resetToSnapshot so tests can simulate compaction. */
    private LogEntry snapshotSentinel = SENTINEL;

    @Override
    public LogEntry lastEntry() {
        if (entries.isEmpty()) {
            return snapshotSentinel;
        }
        return entries.get(entries.size() - 1);
    }

    @Override
    public LogEntry entryAt(LogIndex index) {
        if (index.value() == 0) {
            return SENTINEL;
        }
        int i = (int) (index.value() - 1);
        if (i >= entries.size()) {
            throw new IndexOutOfBoundsException("no entry at index " + index.value());
        }
        return entries.get(i);
    }

    @Override
    public void append(LogEntry entry) {
        entries.add(entry);
    }

    @Override
    public List<LogEntry> entriesFrom(LogIndex from) {
        if (from.value() == 0) {
            return List.copyOf(entries);
        }
        int i = (int) (from.value() - 1);
        if (i >= entries.size()) {
            return List.of();
        }
        return List.copyOf(entries.subList(i, entries.size()));
    }

    @Override
    public List<LogEntry> entriesFrom(LogIndex from, int limit) {
        if (limit <= 0) {
            return List.of();
        }
        int i = from.value() == 0 ? 0 : (int) (from.value() - 1);
        if (i >= entries.size()) {
            return List.of();
        }
        int end = (int) Math.min((long) i + limit, entries.size());
        return List.copyOf(entries.subList(i, end));
    }

    @Override
    public void truncateFrom(LogIndex from) {
        if (from.value() == 0) {
            entries.clear();
            return;
        }
        int i = (int) (from.value() - 1);
        if (i < entries.size()) {
            entries.subList(i, entries.size()).clear();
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
        return snapshotSentinel.index();
    }

    @Override
    public void resetToSnapshot(LogIndex lastIndex, Term lastTerm) {
        long boundary = lastIndex.value();
        entries.removeIf(e -> e.index().value() <= boundary);
        snapshotSentinel = new LogEntry(lastTerm, lastIndex, new byte[0]);
    }
}
