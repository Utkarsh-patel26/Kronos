package io.kronos.fuzz;

import com.code_intelligence.jazzer.junit.FuzzTest;
import io.kronos.network.codec.RequestVoteCodec;

import java.io.UncheckedIOException;

/**
 * Coverage-guided fuzz harness for {@link RequestVoteCodec}.
 *
 * <p>Invariant: decode methods must never throw anything other than
 * {@link UncheckedIOException} for arbitrary byte input.
 */
public class RequestVoteCodecFuzz {

    @FuzzTest
    public void fuzzDecodeRequest(byte[] data) {
        try {
            RequestVoteCodec.decodeRequest(data);
        } catch (UncheckedIOException e) {
            // Expected — truncated term/candidateId/index bytes.
        }
    }

    @FuzzTest
    public void fuzzDecodeResponse(byte[] data) {
        try {
            RequestVoteCodec.decodeResponse(data);
        } catch (UncheckedIOException e) {
            // Expected — truncated term or boolean.
        }
    }
}
