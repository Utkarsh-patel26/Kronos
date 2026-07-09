package io.kronos.network.codec;

import io.kronos.common.model.NodeId;
import io.kronos.common.model.Term;
import io.kronos.network.rpc.message.TimeoutNowRequest;
import io.kronos.network.rpc.message.TimeoutNowResponse;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

class TimeoutNowCodecTest {

    @Test
    void requestRoundTrips() {
        TimeoutNowRequest req = new TimeoutNowRequest(Term.of(7), NodeId.of("leader-1"));
        byte[] encoded = TimeoutNowCodec.encodeRequest(req);
        TimeoutNowRequest decoded = TimeoutNowCodec.decodeRequest(encoded);

        assertThat(decoded.term()).isEqualTo(Term.of(7));
        assertThat(decoded.leaderId()).isEqualTo(NodeId.of("leader-1"));
    }

    @Test
    void responseSuccessRoundTrips() {
        TimeoutNowResponse resp = new TimeoutNowResponse(Term.of(8), true);
        byte[] encoded = TimeoutNowCodec.encodeResponse(resp);
        TimeoutNowResponse decoded = TimeoutNowCodec.decodeResponse(encoded);

        assertThat(decoded.term()).isEqualTo(Term.of(8));
        assertThat(decoded.success()).isTrue();
    }

    @Test
    void responseRejectedRoundTrips() {
        TimeoutNowResponse resp = new TimeoutNowResponse(Term.of(3), false);
        byte[] encoded = TimeoutNowCodec.encodeResponse(resp);
        TimeoutNowResponse decoded = TimeoutNowCodec.decodeResponse(encoded);

        assertThat(decoded.term()).isEqualTo(Term.of(3));
        assertThat(decoded.success()).isFalse();
    }
}
