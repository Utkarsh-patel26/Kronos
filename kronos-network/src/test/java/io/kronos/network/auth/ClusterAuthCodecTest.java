package io.kronos.network.auth;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

class ClusterAuthCodecTest {

    private static final String SECRET  = "s3cret-key";
    private static final String NODE_ID = "node-1";

    @Test
    void encodeAndVerifyRequestRoundTrip() {
        byte[] frame = ClusterAuthCodec.encodeRequest(NODE_ID, SECRET);
        assertThat(frame).isNotNull();

        String verified = ClusterAuthCodec.decodeAndVerifyRequest(frame, SECRET);
        assertThat(verified).isEqualTo(NODE_ID);
    }

    @Test
    void wrongSecretThrowsSecurityException() {
        byte[] frame = ClusterAuthCodec.encodeRequest(NODE_ID, SECRET);
        assertThatThrownBy(() -> ClusterAuthCodec.decodeAndVerifyRequest(frame, "wrong-secret"))
            .isInstanceOf(SecurityException.class)
            .hasMessageContaining("HMAC mismatch");
    }

    @Test
    void shortFrameThrows() {
        assertThatThrownBy(() -> ClusterAuthCodec.decodeAndVerifyRequest(new byte[5], SECRET))
            .isInstanceOf(Exception.class);
    }

    @Test
    void responseEncodeDecodeRoundTrip() {
        byte[] ok  = ClusterAuthCodec.encodeResponse(true);
        byte[] rej = ClusterAuthCodec.encodeResponse(false);

        assertThat(ClusterAuthCodec.decodeResponse(ok)).isTrue();
        assertThat(ClusterAuthCodec.decodeResponse(rej)).isFalse();
    }

    @Test
    void differentNodeIdProducesDistinctFrame() {
        byte[] frame1 = ClusterAuthCodec.encodeRequest("node-1", SECRET);
        byte[] frame2 = ClusterAuthCodec.encodeRequest("node-2", SECRET);
        assertThat(frame1).isNotEqualTo(frame2);
    }

    @Test
    void nonceMakesEachFrameUnique() {
        byte[] frame1 = ClusterAuthCodec.encodeRequest(NODE_ID, SECRET);
        byte[] frame2 = ClusterAuthCodec.encodeRequest(NODE_ID, SECRET);
        // The nonce (first 8 bytes) should differ between calls
        boolean noncesDiffer = false;
        for (int i = 0; i < 8; i++) {
            if (frame1[i] != frame2[i]) {
                noncesDiffer = true;
                break;
            }
        }
        assertThat(noncesDiffer)
            .as("nonce should be random; two consecutive calls should produce different frames")
            .isTrue();
    }

    @Test
    void emptyResponseBodyReturnsFalse() {
        assertThat(ClusterAuthCodec.decodeResponse(new byte[0])).isFalse();
    }
}
