package io.kronos.network.codec;

import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;
import io.kronos.common.model.Term;
import io.kronos.network.rpc.message.RequestVoteRequest;
import io.kronos.network.rpc.message.RequestVoteResponse;
import net.jqwik.api.*;
import net.jqwik.api.constraints.*;

import static org.assertj.core.api.Assertions.*;

/**
 * Property-based tests for {@link RequestVoteCodec}.
 * Verifies encode→decode is an identity transformation for both request and response.
 */
class RequestVoteCodecPropertyTest {

    // -----------------------------------------------------------------------
    // Request round-trip
    // -----------------------------------------------------------------------

    @Property
    void requestRoundTrip(
            @ForAll @LongRange(min = 0, max = 1_000) long term,
            @ForAll @StringLength(min = 1, max = 20) @AlphaChars String candidateId,
            @ForAll @LongRange(min = 0, max = 10_000) long lastLogIndex,
            @ForAll @LongRange(min = 0, max = 1_000) long lastLogTerm) {

        RequestVoteRequest req = new RequestVoteRequest(
            Term.of(term),
            NodeId.of(candidateId),
            LogIndex.of(lastLogIndex),
            Term.of(lastLogTerm));

        byte[] encoded = RequestVoteCodec.encodeRequest(req);
        RequestVoteRequest decoded = RequestVoteCodec.decodeRequest(encoded);

        assertThat(decoded.term()).isEqualTo(req.term());
        assertThat(decoded.candidateId()).isEqualTo(req.candidateId());
        assertThat(decoded.lastLogIndex()).isEqualTo(req.lastLogIndex());
        assertThat(decoded.lastLogTerm()).isEqualTo(req.lastLogTerm());
    }

    @Property
    void requestRoundTripBoundaryTerms(
            @ForAll @LongRange(min = 0, max = 1_000) long term,
            @ForAll @StringLength(min = 1, max = 20) @AlphaChars String candidateId) {

        // Test with ZERO log index and term (pre-log state)
        RequestVoteRequest req = new RequestVoteRequest(
            Term.of(term),
            NodeId.of(candidateId),
            LogIndex.ZERO,
            Term.ZERO);

        RequestVoteRequest decoded = RequestVoteCodec.decodeRequest(
            RequestVoteCodec.encodeRequest(req));

        assertThat(decoded.term()).isEqualTo(req.term());
        assertThat(decoded.candidateId()).isEqualTo(req.candidateId());
        assertThat(decoded.lastLogIndex()).isEqualTo(LogIndex.ZERO);
        assertThat(decoded.lastLogTerm()).isEqualTo(Term.ZERO);
    }

    // -----------------------------------------------------------------------
    // Response round-trip
    // -----------------------------------------------------------------------

    @Property
    void responseRoundTrip(
            @ForAll @LongRange(min = 0, max = 1_000) long term,
            @ForAll boolean voteGranted) {

        RequestVoteResponse resp = new RequestVoteResponse(Term.of(term), voteGranted);

        byte[] encoded = RequestVoteCodec.encodeResponse(resp);
        RequestVoteResponse decoded = RequestVoteCodec.decodeResponse(encoded);

        assertThat(decoded.term()).isEqualTo(resp.term());
        assertThat(decoded.voteGranted()).isEqualTo(resp.voteGranted());
    }

    // -----------------------------------------------------------------------
    // Node IDs with various valid formats survive the codec
    // -----------------------------------------------------------------------

    @Property
    void nodeIdWithDigitsSurvivesCodec(
            @ForAll @LongRange(min = 0, max = 100) long term,
            @ForAll @IntRange(min = 1, max = 99) int nodeNum) {

        String id = "node" + nodeNum;
        RequestVoteRequest req = new RequestVoteRequest(
            Term.of(term), NodeId.of(id),
            LogIndex.ZERO, Term.ZERO);

        RequestVoteRequest decoded = RequestVoteCodec.decodeRequest(
            RequestVoteCodec.encodeRequest(req));

        assertThat(decoded.candidateId().value()).isEqualTo(id);
    }

    // -----------------------------------------------------------------------
    // Encoding is deterministic
    // -----------------------------------------------------------------------

    @Property
    void requestEncodingIsDeterministic(
            @ForAll @LongRange(min = 0, max = 100) long term,
            @ForAll @StringLength(min = 1, max = 10) @AlphaChars String candidateId,
            @ForAll @LongRange(min = 0, max = 1_000) long lastLogIndex) {

        RequestVoteRequest req = new RequestVoteRequest(
            Term.of(term), NodeId.of(candidateId),
            LogIndex.of(lastLogIndex), Term.of(term));

        assertThat(RequestVoteCodec.encodeRequest(req))
            .isEqualTo(RequestVoteCodec.encodeRequest(req));
    }

    @Property
    void responseEncodingIsDeterministic(
            @ForAll @LongRange(min = 0, max = 100) long term,
            @ForAll boolean voteGranted) {

        RequestVoteResponse resp = new RequestVoteResponse(Term.of(term), voteGranted);

        assertThat(RequestVoteCodec.encodeResponse(resp))
            .isEqualTo(RequestVoteCodec.encodeResponse(resp));
    }
}
