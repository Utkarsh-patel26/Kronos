package io.kronos.storage.wal;

import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.Term;
import net.jqwik.api.*;
import net.jqwik.api.constraints.IntRange;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Property-based tests for WAL persist/recover identity and truncation invariants (item 179).
 *
 * Each property uses a fresh temporary directory so tests are fully isolated.
 * All tries use small entry counts to keep the test suite under 30 s on CI.
 */
class WalRoundTripProperties {

    // -----------------------------------------------------------------------
    // Arbitraries
    // -----------------------------------------------------------------------

    /** Arbitrary byte arrays 0–512 bytes representing log entry payloads. */
    @Provide
    Arbitrary<byte[]> smallPayload() {
        return Arbitraries.bytes().array(byte[].class).ofMinSize(0).ofMaxSize(512);
    }

    /**
     * A list of 1–200 LogEntry values with sequentially increasing indices
     * starting from 1 and term ≥ 1. The WAL recovery test relies on the index
     * sequence being gapless — this mirrors how PersistentRaftLog feeds entries.
     */
    @Provide
    Arbitrary<List<LogEntry>> entryList() {
        return smallPayload().list().ofMinSize(1).ofMaxSize(200)
            .map(payloads -> {
                List<LogEntry> entries = new ArrayList<>(payloads.size());
                for (int i = 0; i < payloads.size(); i++) {
                    // term is 1 + (i / 10) so term occasionally increments, exercising
                    // multi-term WALs without becoming a unique term per entry.
                    long term  = 1L + (i / 10);
                    long index = i + 1L;
                    entries.add(new LogEntry(Term.of(term), LogIndex.of(index), payloads.get(i)));
                }
                return entries;
            });
    }

    // -----------------------------------------------------------------------
    // Helper
    // -----------------------------------------------------------------------

    private static Path freshWalDir() throws IOException {
        return Files.createTempDirectory("wal-prop-");
    }

    // -----------------------------------------------------------------------
    // Property 1: persist then recover returns identical entries
    // -----------------------------------------------------------------------

    /**
     * For any non-empty list of log entries written to a fresh WAL, closing and
     * reopening the WAL must return the identical sequence of entries.
     */
    @Property(tries = 150)
    void persistAndRecoverIdentity(@ForAll("entryList") List<LogEntry> entries)
            throws IOException {
        Path walDir = freshWalDir();
        try {
            // Write all entries to a fresh WAL.
            try (WriteAheadLog wal = new WriteAheadLog(walDir)) {
                for (LogEntry e : entries) {
                    wal.persist(e);
                }
            }

            // Reopen and recover.
            List<LogEntry> recovered;
            try (WriteAheadLog wal = new WriteAheadLog(walDir)) {
                recovered = wal.recover();
            }

            assertThat(recovered).hasSameSizeAs(entries);
            for (int i = 0; i < entries.size(); i++) {
                LogEntry orig = entries.get(i);
                LogEntry rec  = recovered.get(i);
                assertThat(rec.term()).as("term at position %d", i).isEqualTo(orig.term());
                assertThat(rec.index()).as("index at position %d", i).isEqualTo(orig.index());
                assertThat(rec.payload()).as("payload at position %d", i).isEqualTo(orig.payload());
            }
        } finally {
            deleteDir(walDir);
        }
    }

    // -----------------------------------------------------------------------
    // Property 2: truncateFrom(k) leaves entries 1..k-1 intact
    // -----------------------------------------------------------------------

    /**
     * After persisting N entries and truncating from index k (1 ≤ k ≤ N),
     * recovery must return exactly the entries whose index is < k.
     */
    @Property(tries = 150)
    void truncateFromRemovesTrailingEntries(
            @ForAll("entryList") List<LogEntry> entries,
            @ForAll @IntRange(min = 0, max = 199) int rawCutIndex)
            throws IOException {
        // Clamp the cut index to [0, entries.size() - 1] regardless of the raw value.
        int cutIndex = rawCutIndex % entries.size(); // 0 .. entries.size()-1

        // cutIndex == 0 means truncateFrom(index 1) → keep nothing.
        // cutIndex == entries.size()-1 means keep all but the last.
        long truncateAtIndex = entries.get(cutIndex).index().value(); // 1-based

        Path walDir = freshWalDir();
        try {
            try (WriteAheadLog wal = new WriteAheadLog(walDir)) {
                for (LogEntry e : entries) {
                    wal.persist(e);
                }
                wal.truncateFrom(LogIndex.of(truncateAtIndex));
            }

            List<LogEntry> recovered;
            try (WriteAheadLog wal = new WriteAheadLog(walDir)) {
                recovered = wal.recover();
            }

            // Entries before truncateAtIndex must survive.
            List<LogEntry> expected = entries.subList(0, cutIndex);
            assertThat(recovered).hasSameSizeAs(expected);
            for (int i = 0; i < expected.size(); i++) {
                LogEntry orig = expected.get(i);
                LogEntry rec  = recovered.get(i);
                assertThat(rec.term()).as("term at position %d", i).isEqualTo(orig.term());
                assertThat(rec.index()).as("index at position %d", i).isEqualTo(orig.index());
                assertThat(rec.payload()).as("payload at position %d", i).isEqualTo(orig.payload());
            }

            // No entry at or after the truncation point must appear.
            for (LogEntry r : recovered) {
                assertThat(r.index().value())
                    .as("no entry at/after truncation point should survive")
                    .isLessThan(truncateAtIndex);
            }
        } finally {
            deleteDir(walDir);
        }
    }

    // -----------------------------------------------------------------------
    // Property 3: persistAll batch round-trips identically to per-entry persist
    // -----------------------------------------------------------------------

    /**
     * Persisting a batch via {@code persistAll} must produce the same recovered
     * sequence as persisting entries one-by-one.
     */
    @Property(tries = 150)
    void persistAllMatchesPersistOneByOne(@ForAll("entryList") List<LogEntry> entries)
            throws IOException {
        Path walDirBatch  = freshWalDir();
        Path walDirSingle = freshWalDir();
        try {
            // Batch write.
            try (WriteAheadLog wal = new WriteAheadLog(walDirBatch)) {
                wal.persistAll(entries);
            }
            List<LogEntry> batchRecovered;
            try (WriteAheadLog wal = new WriteAheadLog(walDirBatch)) {
                batchRecovered = wal.recover();
            }

            // Single write.
            try (WriteAheadLog wal = new WriteAheadLog(walDirSingle)) {
                for (LogEntry e : entries) {
                    wal.persist(e);
                }
            }
            List<LogEntry> singleRecovered;
            try (WriteAheadLog wal = new WriteAheadLog(walDirSingle)) {
                singleRecovered = wal.recover();
            }

            assertThat(batchRecovered).hasSameSizeAs(singleRecovered);
            for (int i = 0; i < singleRecovered.size(); i++) {
                assertThat(batchRecovered.get(i).term())
                    .isEqualTo(singleRecovered.get(i).term());
                assertThat(batchRecovered.get(i).index())
                    .isEqualTo(singleRecovered.get(i).index());
                assertThat(batchRecovered.get(i).payload())
                    .isEqualTo(singleRecovered.get(i).payload());
            }
        } finally {
            deleteDir(walDirBatch);
            deleteDir(walDirSingle);
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private static void deleteDir(Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (var stream = Files.walk(dir)) {
            stream.sorted(java.util.Comparator.reverseOrder())
                .forEach(p -> {
                    try {
                        Files.deleteIfExists(p);
                    } catch (IOException ignored) {
                        // best-effort cleanup
                    }
                });
        } catch (IOException ignored) {
            // best-effort cleanup
        }
    }
}
