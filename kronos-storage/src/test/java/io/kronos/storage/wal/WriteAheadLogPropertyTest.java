package io.kronos.storage.wal;

import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.Term;
import net.jqwik.api.*;
import net.jqwik.api.constraints.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import static org.assertj.core.api.Assertions.*;

/**
 * Property-based tests for {@link WriteAheadLog} persist/recover identity (item 179).
 *
 * <p>jqwik @Property methods do not support @TempDir injection (that is a JUnit 5
 * parameter-resolution feature). Each property therefore creates its own temp directory
 * inside the system temp root and deletes it in a finally block.
 */
class WriteAheadLogPropertyTest {

    // -----------------------------------------------------------------------
    // Arbitraries
    // -----------------------------------------------------------------------

    /** Byte arrays 0-512 bytes representing arbitrary log entry payloads. */
    @Provide
    Arbitrary<byte[]> payload() {
        return Arbitraries.bytes().array(byte[].class).ofMinSize(0).ofMaxSize(512);
    }

    // -----------------------------------------------------------------------
    // Core identity: persist N entries, close, reopen, recover = same entries
    // -----------------------------------------------------------------------

    @Property(tries = 100)
    void persistThenRecoverIdentity(
            @ForAll @IntRange(min = 1, max = 30) int count,
            @ForAll @LongRange(min = 1, max = 50) long startTerm) throws Exception {

        Path walDir = Files.createTempDirectory("kronos-wal-prop-");
        try {
            List<LogEntry> written = buildEntries(count, startTerm);

            try (WriteAheadLog wal = new WriteAheadLog(walDir)) {
                for (LogEntry e : written) {
                    wal.persist(e);
                }
            }

            List<LogEntry> recovered;
            try (WriteAheadLog wal2 = new WriteAheadLog(walDir)) {
                recovered = wal2.recover();
            }

            assertThat(recovered).hasSameSizeAs(written);
            for (int i = 0; i < written.size(); i++) {
                LogEntry exp = written.get(i);
                LogEntry got = recovered.get(i);
                assertThat(got.term()).isEqualTo(exp.term());
                assertThat(got.index()).isEqualTo(exp.index());
                assertThat(got.payload()).isEqualTo(exp.payload());
            }
        } finally {
            deleteDir(walDir);
        }
    }

    // -----------------------------------------------------------------------
    // persistAll (batch write) recovers identically to per-entry persist
    // -----------------------------------------------------------------------

    @Property(tries = 100)
    void persistAllThenRecoverIdentity(
            @ForAll @IntRange(min = 1, max = 30) int count,
            @ForAll @LongRange(min = 1, max = 50) long startTerm) throws Exception {

        Path walDir = Files.createTempDirectory("kronos-wal-prop-batch-");
        try {
            List<LogEntry> written = buildEntries(count, startTerm);

            try (WriteAheadLog wal = new WriteAheadLog(walDir)) {
                wal.persistAll(written);
            }

            List<LogEntry> recovered;
            try (WriteAheadLog wal2 = new WriteAheadLog(walDir)) {
                recovered = wal2.recover();
            }

            assertThat(recovered).hasSameSizeAs(written);
            for (int i = 0; i < written.size(); i++) {
                LogEntry exp = written.get(i);
                LogEntry got = recovered.get(i);
                assertThat(got.term()).isEqualTo(exp.term());
                assertThat(got.index()).isEqualTo(exp.index());
                assertThat(got.payload()).isEqualTo(exp.payload());
            }
        } finally {
            deleteDir(walDir);
        }
    }

    // -----------------------------------------------------------------------
    // Arbitrary binary payloads (including empty and all-byte-values) survive
    // -----------------------------------------------------------------------

    @Property(tries = 100)
    void arbitraryPayloadSurvivesRoundTrip(
            @ForAll("payload") byte[] payloadBytes,
            @ForAll @LongRange(min = 1, max = 100) long termVal,
            @ForAll @LongRange(min = 1, max = 100) long indexVal) throws Exception {

        Path walDir = Files.createTempDirectory("kronos-wal-prop-payload-");
        try {
            LogEntry entry = new LogEntry(Term.of(termVal), LogIndex.of(indexVal), payloadBytes);

            try (WriteAheadLog wal = new WriteAheadLog(walDir)) {
                wal.persist(entry);
            }

            List<LogEntry> recovered;
            try (WriteAheadLog wal2 = new WriteAheadLog(walDir)) {
                recovered = wal2.recover();
            }

            assertThat(recovered).hasSize(1);
            assertThat(recovered.get(0).payload()).isEqualTo(payloadBytes);
        } finally {
            deleteDir(walDir);
        }
    }

    // -----------------------------------------------------------------------
    // Empty WAL recovers as empty list
    // -----------------------------------------------------------------------

    @Property(tries = 10)
    void emptyWalRecoversEmpty(@ForAll @LongRange(min = 0, max = 0) long ignored) throws Exception {
        Path walDir = Files.createTempDirectory("kronos-wal-prop-empty-");
        try {
            List<LogEntry> recovered;
            try (WriteAheadLog wal = new WriteAheadLog(walDir)) {
                recovered = wal.recover();
            }
            assertThat(recovered).isEmpty();
        } finally {
            deleteDir(walDir);
        }
    }

    // -----------------------------------------------------------------------
    // Term and index metadata is preserved exactly (no truncation or shift)
    // -----------------------------------------------------------------------

    @Property(tries = 200)
    void termAndIndexPreservedExactly(
            @ForAll @LongRange(min = 1, max = 10_000) long termVal,
            @ForAll @LongRange(min = 1, max = 10_000) long indexVal) throws Exception {

        Path walDir = Files.createTempDirectory("kronos-wal-prop-meta-");
        try {
            byte[] payload = "payload".getBytes();
            LogEntry entry = new LogEntry(Term.of(termVal), LogIndex.of(indexVal), payload);

            try (WriteAheadLog wal = new WriteAheadLog(walDir)) {
                wal.persist(entry);
            }

            LogEntry recovered;
            try (WriteAheadLog wal2 = new WriteAheadLog(walDir)) {
                List<LogEntry> list = wal2.recover();
                assertThat(list).hasSize(1);
                recovered = list.get(0);
            }

            assertThat(recovered.term().value()).isEqualTo(termVal);
            assertThat(recovered.index().value()).isEqualTo(indexVal);
            assertThat(recovered.payload()).isEqualTo(payload);
        } finally {
            deleteDir(walDir);
        }
    }

    // -----------------------------------------------------------------------
    // Recover after two separate persist sessions appends (not overwrites)
    // -----------------------------------------------------------------------

    @Property(tries = 50)
    void appendAcrossSessionsPreservesAll(
            @ForAll @IntRange(min = 1, max = 15) int firstBatch,
            @ForAll @IntRange(min = 1, max = 15) int secondBatch) throws Exception {

        Path walDir = Files.createTempDirectory("kronos-wal-prop-append-");
        try {
            List<LogEntry> first = buildEntries(firstBatch, 1);
            List<LogEntry> second = buildEntries(secondBatch, 2, firstBatch + 1);

            try (WriteAheadLog wal = new WriteAheadLog(walDir)) {
                wal.persistAll(first);
            }
            try (WriteAheadLog wal2 = new WriteAheadLog(walDir)) {
                wal2.persistAll(second);
            }

            List<LogEntry> recovered;
            try (WriteAheadLog wal3 = new WriteAheadLog(walDir)) {
                recovered = wal3.recover();
            }

            int total = firstBatch + secondBatch;
            assertThat(recovered).hasSize(total);
            // Verify index sequence is monotonically correct
            for (int i = 0; i < total; i++) {
                assertThat(recovered.get(i).index().value()).isEqualTo(i + 1);
            }
        } finally {
            deleteDir(walDir);
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private static List<LogEntry> buildEntries(int count, long term) {
        return buildEntries(count, term, 1);
    }

    private static List<LogEntry> buildEntries(int count, long term, long startIndex) {
        List<LogEntry> entries = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            byte[] payload = ("cmd-" + (startIndex + i)).getBytes();
            entries.add(new LogEntry(Term.of(term), LogIndex.of(startIndex + i), payload));
        }
        return entries;
    }

    /** Recursively delete a directory tree (best-effort). */
    private static void deleteDir(Path dir) {
        try {
            Files.walk(dir)
                .sorted(Comparator.reverseOrder())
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
