package io.kronos.fuzz;

import com.code_intelligence.jazzer.junit.FuzzTest;
import io.kronos.network.codec.InstallSnapshotCodec;

import java.io.UncheckedIOException;

/**
 * Coverage-guided fuzz harness for {@link InstallSnapshotCodec}.
 *
 * <p>Invariant: decode methods must never throw anything other than
 * {@link UncheckedIOException} for arbitrary byte input. The data-length
 * guard in decodeRequest prevents OOM from attacker-controlled lengths.
 */
public class InstallSnapshotCodecFuzz {

    @FuzzTest
    public void fuzzDecodeRequest(byte[] data) {
        try {
            InstallSnapshotCodec.decodeRequest(data);
        } catch (UncheckedIOException e) {
            // Expected — short read, negative/oversized data length guard, etc.
        }
    }

    @FuzzTest
    public void fuzzDecodeResponse(byte[] data) {
        try {
            InstallSnapshotCodec.decodeResponse(data);
        } catch (UncheckedIOException e) {
            // Expected — truncated term or boolean.
        }
    }
}
