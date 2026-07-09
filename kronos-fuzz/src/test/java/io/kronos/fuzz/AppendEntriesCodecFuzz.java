package io.kronos.fuzz;

import com.code_intelligence.jazzer.junit.FuzzTest;
import io.kronos.network.codec.AppendEntriesCodec;

import java.io.UncheckedIOException;

/**
 * Coverage-guided fuzz harness for {@link AppendEntriesCodec}.
 *
 * <p>Invariant: decode methods must never throw anything other than
 * {@link UncheckedIOException} (wrapping an expected parse failure) for
 * arbitrary byte input.  OOM, NPE, {@link NegativeArraySizeException}, and
 * {@link java.nio.BufferUnderflowException} are all bugs.
 */
public class AppendEntriesCodecFuzz {

    @FuzzTest
    public void fuzzDecodeRequest(byte[] data) {
        try {
            AppendEntriesCodec.decodeRequest(data);
        } catch (UncheckedIOException e) {
            // Expected — short read, invalid count/length guard, etc.
        }
    }

    @FuzzTest
    public void fuzzDecodeResponse(byte[] data) {
        try {
            AppendEntriesCodec.decodeResponse(data);
        } catch (UncheckedIOException e) {
            // Expected — short read or EOF on boolean/long.
        }
    }
}
