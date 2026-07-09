package io.kronos.bench;

import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;
import io.kronos.common.model.Term;
import io.kronos.network.codec.AppendEntriesCodec;
import io.kronos.network.protocol.Frame;
import io.kronos.network.protocol.FrameDecoder;
import io.kronos.network.protocol.FrameEncoder;
import io.kronos.network.protocol.MessageType;
import io.kronos.network.rpc.message.AppendEntriesRequest;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * JMH benchmarks for Kronos network frame encode/decode (item 181).
 *
 * <p>Benchmarks:
 * <ul>
 *   <li>{@link #encodeAppendEntries} — encode an {@link AppendEntriesRequest}
 *       carrying 10 entries of 256 bytes each via {@link AppendEntriesCodec} +
 *       {@link FrameEncoder}.</li>
 *   <li>{@link #decodeAppendEntries} — decode the same pre-encoded
 *       {@link ByteBuffer} (rewound each call).</li>
 *   <li>{@link #roundTrip} — encode then immediately decode.</li>
 * </ul>
 *
 * <p>These numbers track the hot path cost of the wire protocol and serve as
 * regression guards for changes to the codec (items 12/29/115).
 */
@SuppressWarnings({"unused", "PMD", "checkstyle:all"})
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class FrameCodecBenchmark {

    private static final int ENTRY_COUNT   = 10;
    private static final int ENTRY_PAYLOAD = 256;

    private AppendEntriesRequest request;
    /** Pre-encoded bytes of one full frame — reused by the decode benchmark. */
    private byte[] encodedFrame;

    @Setup(Level.Trial)
    public void setup() {
        byte[] payload = new byte[ENTRY_PAYLOAD];
        Arrays.fill(payload, (byte) 0x42);

        List<LogEntry> entries = new ArrayList<>(ENTRY_COUNT);
        for (int i = 0; i < ENTRY_COUNT; i++) {
            entries.add(new LogEntry(Term.of(1), LogIndex.of(i + 1L), payload));
        }

        request = new AppendEntriesRequest(
                Term.of(1),
                NodeId.of("node1"),
                LogIndex.ZERO,
                Term.ZERO,
                entries,
                LogIndex.ZERO);

        // Pre-encode one frame for the decode benchmark.
        encodedFrame = encodeFrame(request);
    }

    // ------------------------------------------------------------------
    // Benchmarks
    // ------------------------------------------------------------------

    /** Encodes a 10-entry AppendEntriesRequest to a complete wire frame. */
    @Benchmark
    public byte[] encodeAppendEntries() {
        return encodeFrame(request);
    }

    /**
     * Decodes a pre-encoded AppendEntriesRequest frame.
     * The buffer is rewound before each call so every invocation starts from position 0.
     */
    @Benchmark
    public List<Frame> decodeAppendEntries() {
        ByteBuffer buf = ByteBuffer.wrap(encodedFrame);
        return FrameDecoder.decode(buf);
    }

    /** Encodes then immediately decodes the same AppendEntriesRequest. */
    @Benchmark
    public List<Frame> roundTrip() {
        byte[] wire = encodeFrame(request);
        ByteBuffer buf = ByteBuffer.wrap(wire);
        return FrameDecoder.decode(buf);
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private static byte[] encodeFrame(AppendEntriesRequest req) {
        byte[] body  = AppendEntriesCodec.encodeRequest(req);
        Frame  frame = new Frame(MessageType.APPEND_ENTRIES_REQUEST, 1, body);
        ByteBuffer buf = FrameEncoder.encode(frame);
        byte[] bytes = new byte[buf.remaining()];
        buf.get(bytes);
        return bytes;
    }
}
