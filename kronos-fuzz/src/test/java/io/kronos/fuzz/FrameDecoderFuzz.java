package io.kronos.fuzz;

import com.code_intelligence.jazzer.junit.FuzzTest;
import io.kronos.network.protocol.FrameDecoder;
import io.kronos.network.protocol.ProtocolException;

import java.nio.ByteBuffer;

/**
 * Coverage-guided fuzz harness for {@link FrameDecoder}.
 *
 * <p>Invariant: {@code FrameDecoder.decode} must never throw anything other than
 * {@link ProtocolException} for arbitrary byte input.  NPE, AIOOBE, OOME, and
 * {@link NegativeArraySizeException} are all bugs.
 */
public class FrameDecoderFuzz {

    @FuzzTest
    public void fuzzDecode(byte[] data) {
        ByteBuffer buf = ByteBuffer.wrap(data);
        try {
            FrameDecoder.decode(buf);
        } catch (ProtocolException e) {
            // Expected — invalid magic or out-of-range body length.
        }
        // Any other unchecked exception propagates and is treated as a finding by Jazzer.
    }

    @FuzzTest
    public void fuzzDecodeWithLimit(byte[] data) {
        if (data.length < 1) {
            return;
        }
        // Use first byte (masked to a small positive range) as maxFrames so Jazzer
        // also exercises the early-stop path.
        int maxFrames = (data[0] & 0x0F) + 1; // 1..16
        byte[] payload = new byte[data.length - 1];
        System.arraycopy(data, 1, payload, 0, payload.length);

        ByteBuffer buf = ByteBuffer.wrap(payload);
        try {
            FrameDecoder.decode(buf, maxFrames);
        } catch (ProtocolException e) {
            // Expected.
        }
    }
}
