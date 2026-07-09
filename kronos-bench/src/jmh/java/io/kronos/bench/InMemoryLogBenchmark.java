package io.kronos.bench;

import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.Term;
import io.kronos.raft.log.InMemoryRaftLog;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * JMH benchmark for {@link InMemoryRaftLog#append(LogEntry)} (item 181).
 *
 * <p>This gives a ceiling on log-path throughput that is entirely free of
 * WAL I/O.  The difference between these numbers and {@link WalAppendBenchmark}
 * shows the fsync overhead introduced by the persistent log — useful for
 * reasoning about item 12 (group commit) impact.
 *
 * <p>A fresh {@link InMemoryRaftLog} is created per trial so the ArrayList
 * backing it doesn't grow indefinitely across benchmark iterations (which would
 * skew GC pressure in a way that isn't representative of steady-state Raft).
 */
@SuppressWarnings({"unused", "PMD", "checkstyle:all"})
@State(Scope.Benchmark)
@BenchmarkMode({Mode.Throughput, Mode.AverageTime})
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class InMemoryLogBenchmark {

    private static final int PAYLOAD_SIZE = 256;

    private InMemoryRaftLog log;
    private final byte[]    payload   = new byte[PAYLOAD_SIZE];
    private final AtomicLong indexGen = new AtomicLong(1);

    @Setup(Level.Trial)
    public void setup() {
        log = new InMemoryRaftLog();
        Arrays.fill(payload, (byte) 0x7E);
    }

    // ------------------------------------------------------------------
    // Benchmark
    // ------------------------------------------------------------------

    /**
     * Appends a single 256-byte in-memory log entry.
     * Each invocation uses a unique, monotonically-increasing index so the log
     * correctly reflects sequential Raft entries without any compaction.
     */
    @Benchmark
    public void appendEntry() {
        long idx   = indexGen.getAndIncrement();
        LogEntry e = new LogEntry(Term.of(1), LogIndex.of(idx), payload);
        log.append(e);
    }
}
