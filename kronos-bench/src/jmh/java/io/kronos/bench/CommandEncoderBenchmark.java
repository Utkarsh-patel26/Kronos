package io.kronos.bench;

import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.CommandEncoder.BatchOp;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * JMH benchmarks for {@link CommandEncoder} throughput (item 181).
 *
 * <p>Each benchmark encodes one command type from pre-built inputs and returns
 * the resulting byte array so the JIT cannot dead-code-eliminate the call.
 * Covers PUT, DELETE, CAS, and BATCH (100 ops) — the four write paths that
 * flow through the Raft log on every client mutation.
 */
@SuppressWarnings({"unused", "PMD", "checkstyle:all"})
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class CommandEncoderBenchmark {

    private static final int VALUE_SIZE = 256;
    private static final int BATCH_OPS  = 100;

    private String   key;
    private byte[]   value;
    private byte[]   expected;
    private List<BatchOp> batchOps;

    @Setup(Level.Trial)
    public void setup() {
        key      = "benchmark/key/example";
        value    = new byte[VALUE_SIZE];
        expected = new byte[VALUE_SIZE];
        Arrays.fill(value,    (byte) 0x01);
        Arrays.fill(expected, (byte) 0x02);

        batchOps = new ArrayList<>(BATCH_OPS);
        for (int i = 0; i < BATCH_OPS; i++) {
            if (i % 5 == 0) {
                batchOps.add(BatchOp.delete("bench/key/" + i));
            } else {
                byte[] v = new byte[64];
                Arrays.fill(v, (byte) (i & 0xFF));
                batchOps.add(BatchOp.put("bench/key/" + i, v));
            }
        }
    }

    // ------------------------------------------------------------------
    // Benchmarks
    // ------------------------------------------------------------------

    /** Encodes a PUT command (key + 256-byte value). */
    @Benchmark
    public byte[] encodePut() {
        return CommandEncoder.encodePut(key, value);
    }

    /** Encodes a DELETE command (key only). */
    @Benchmark
    public byte[] encodeDelete() {
        return CommandEncoder.encodeDelete(key);
    }

    /** Encodes a CAS command (key + expected 256 B + new 256 B). */
    @Benchmark
    public byte[] encodeCas() {
        return CommandEncoder.encodeCas(key, expected, value);
    }

    /** Encodes a BATCH of 100 mixed PUT/DELETE ops as a single log command. */
    @Benchmark
    public byte[] encodeBatch() {
        return CommandEncoder.encodeBatch(batchOps);
    }
}
