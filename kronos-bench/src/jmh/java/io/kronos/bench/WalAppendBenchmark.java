package io.kronos.bench;

import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.Term;
import io.kronos.storage.wal.WriteAheadLog;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * JMH benchmarks for WAL append throughput and latency (item 181).
 *
 * <p>Measures {@link WriteAheadLog#persist(LogEntry)} for two payload sizes:
 * a 256-byte "small" entry (typical KV command) and a 1-KiB "large" entry.
 * Each iteration uses a fresh index via an {@link AtomicLong} so the log grows
 * monotonically and no entry is ever overwritten.
 *
 * <p>The dominant cost is the per-call {@code fsync} inside {@code persistAll};
 * these numbers expose I/O stack overhead on the host, making them useful as
 * CI performance guards once a baseline is established.
 */
@SuppressWarnings({"unused", "PMD", "checkstyle:all"})
@State(Scope.Benchmark)
@BenchmarkMode({Mode.Throughput, Mode.AverageTime})
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class WalAppendBenchmark {

    private static final int PAYLOAD_256  = 256;
    private static final int PAYLOAD_1KIB = 1024;

    private WriteAheadLog wal;
    private Path          walDir;

    private final byte[] payload256  = new byte[PAYLOAD_256];
    private final byte[] payload1Kib = new byte[PAYLOAD_1KIB];

    /** Monotonically-increasing index shared across all benchmark methods in this state. */
    private final AtomicLong indexGen = new AtomicLong(1);

    @Setup(Level.Trial)
    public void setup() throws IOException {
        walDir = Files.createTempDirectory("kronos-bench-wal-");
        wal    = new WriteAheadLog(walDir);
        Arrays.fill(payload256,  (byte) 0xAB);
        Arrays.fill(payload1Kib, (byte) 0xCD);
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        if (wal != null) {
            wal.close();
        }
        deleteRecursive(walDir);
    }

    // ------------------------------------------------------------------
    // Benchmarks
    // ------------------------------------------------------------------

    /** Throughput / average-latency of appending a 256-byte entry with fsync. */
    @Benchmark
    public void append256Bytes() {
        long idx = indexGen.getAndIncrement();
        try {
            wal.persist(entry(idx, payload256));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Throughput / average-latency of appending a 1-KiB entry with fsync. */
    @Benchmark
    public void append1KiB() {
        long idx = indexGen.getAndIncrement();
        try {
            wal.persist(entry(idx, payload1Kib));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private static LogEntry entry(long index, byte[] payload) {
        return new LogEntry(Term.of(1), LogIndex.of(index), payload);
    }

    private static void deleteRecursive(Path root) throws IOException {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (var stream = Files.walk(root)) {
            stream.sorted(Comparator.reverseOrder())
                  .forEach(p -> {
                      try {
                          Files.deleteIfExists(p);
                      } catch (IOException ignored) {
                          // best-effort cleanup
                      }
                  });
        }
    }
}
