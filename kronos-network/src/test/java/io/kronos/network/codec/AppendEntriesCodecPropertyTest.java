package io.kronos.network.codec;

import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;
import io.kronos.common.model.Term;
import io.kronos.network.rpc.message.AppendEntriesRequest;
import io.kronos.network.rpc.message.AppendEntriesResponse;
import net.jqwik.api.*;
import net.jqwik.api.constraints.*;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.*;

/**
 * Property-based tests for {@link AppendEntriesCodec}.
 * Verifies encode→decode is an identity transformation for both request and response.
 */
class AppendEntriesCodecPropertyTest {

    // -----------------------------------------------------------------------
    // Request round-trip (empty entries list — heartbeat shape)
    // -----------------------------------------------------------------------

    @Property
    void heartbeatRequestRoundTrip(
            @ForAll @LongRange(min = 0, max = 1_000) long term,
            @ForAll @StringLength(min = 1, max = 20) @AlphaChars String leaderId,
            @ForAll @LongRange(min = 0, max = 10_000) long prevIdx,
            @ForAll @LongRange(min = 0, max = 1_000) long prevTerm,
            @ForAll @LongRange(min = 0, max = 10_000) long leaderCommit) {

        AppendEntriesRequest req = new AppendEntriesRequest(
            Term.of(term),
            NodeId.of(leaderId),
            LogIndex.of(prevIdx),
            Term.of(prevTerm),
            List.of(),
            LogIndex.of(leaderCommit));

        byte[] encoded = AppendEntriesCodec.encodeRequest(req);
        AppendEntriesRequest decoded = AppendEntriesCodec.decodeRequest(encoded);

        assertThat(decoded.term()).isEqualTo(req.term());
        assertThat(decoded.leaderId()).isEqualTo(req.leaderId());
        assertThat(decoded.prevLogIndex()).isEqualTo(req.prevLogIndex());
        assertThat(decoded.prevLogTerm()).isEqualTo(req.prevLogTerm());
        assertThat(decoded.leaderCommit()).isEqualTo(req.leaderCommit());
        assertThat(decoded.entries()).isEmpty();
    }

    // -----------------------------------------------------------------------
    // Request round-trip with actual entries
    // -----------------------------------------------------------------------

    @Property
    void requestWithEntriesRoundTrip(
            @ForAll @LongRange(min = 1, max = 100) long term,
            @ForAll @StringLength(min = 1, max = 20) @AlphaChars String leaderId,
            @ForAll @LongRange(min = 0, max = 1_000) long prevIdx,
            @ForAll @LongRange(min = 0, max = 100) long prevTerm,
            @ForAll @LongRange(min = 0, max = 1_000) long leaderCommit,
            @ForAll @IntRange(min = 1, max = 10) int entryCount,
            @ForAll @LongRange(min = 1, max = 100) long entryTerm) {

        // Build a sequential batch of entries starting just after prevIdx
        List<LogEntry> entries = buildEntries(entryCount, prevIdx + 1, entryTerm);

        AppendEntriesRequest req = new AppendEntriesRequest(
            Term.of(term),
            NodeId.of(leaderId),
            LogIndex.of(prevIdx),
            Term.of(prevTerm),
            entries,
            LogIndex.of(leaderCommit));

        byte[] encoded = AppendEntriesCodec.encodeRequest(req);
        AppendEntriesRequest decoded = AppendEntriesCodec.decodeRequest(encoded);

        assertThat(decoded.term()).isEqualTo(req.term());
        assertThat(decoded.leaderId()).isEqualTo(req.leaderId());
        assertThat(decoded.prevLogIndex()).isEqualTo(req.prevLogIndex());
        assertThat(decoded.prevLogTerm()).isEqualTo(req.prevLogTerm());
        assertThat(decoded.leaderCommit()).isEqualTo(req.leaderCommit());
        assertThat(decoded.entries()).hasSize(entries.size());

        for (int i = 0; i < entries.size(); i++) {
            LogEntry expected = entries.get(i);
            LogEntry actual = decoded.entries().get(i);
            assertThat(actual.term()).isEqualTo(expected.term());
            assertThat(actual.index()).isEqualTo(expected.index());
            assertThat(actual.payload()).isEqualTo(expected.payload());
        }
    }

    // -----------------------------------------------------------------------
    // Entry payloads survive binary round-trip
    // -----------------------------------------------------------------------

    @Property
    void entryPayloadBytesPreserved(
            @ForAll @LongRange(min = 1, max = 10) long term,
            @ForAll @StringLength(min = 1, max = 10) @AlphaChars String leaderId,
            @ForAll byte[] payload) {

        LogEntry entry = new LogEntry(Term.of(term), LogIndex.of(1), payload);
        AppendEntriesRequest req = new AppendEntriesRequest(
            Term.of(term), NodeId.of(leaderId),
            LogIndex.ZERO, Term.ZERO,
            List.of(entry), LogIndex.ZERO);

        AppendEntriesRequest decoded = AppendEntriesCodec.decodeRequest(
            AppendEntriesCodec.encodeRequest(req));

        assertThat(decoded.entries().get(0).payload()).isEqualTo(payload);
    }

    // -----------------------------------------------------------------------
    // Response round-trip (with conflict hints)
    // -----------------------------------------------------------------------

    @Property
    void successResponseRoundTrip(
            @ForAll @LongRange(min = 0, max = 1_000) long term,
            @ForAll @LongRange(min = 0, max = 10_000) long matchIndex) {

        AppendEntriesResponse resp = new AppendEntriesResponse(
            Term.of(term), true, LogIndex.of(matchIndex));

        byte[] encoded = AppendEntriesCodec.encodeResponse(resp);
        AppendEntriesResponse decoded = AppendEntriesCodec.decodeResponse(encoded);

        assertThat(decoded.term()).isEqualTo(resp.term());
        assertThat(decoded.success()).isTrue();
        assertThat(decoded.matchIndex()).isEqualTo(resp.matchIndex());
        // Conflict hints not meaningful on success; just confirm they're non-null
        assertThat(decoded.conflictTerm()).isNotNull();
        assertThat(decoded.conflictFirstIndex()).isNotNull();
    }

    @Property
    void failureResponseWithConflictHintsRoundTrip(
            @ForAll @LongRange(min = 0, max = 1_000) long term,
            @ForAll @LongRange(min = 0, max = 10_000) long matchIndex,
            @ForAll @LongRange(min = 0, max = 500) long conflictTerm,
            @ForAll @LongRange(min = 0, max = 10_000) long conflictFirst) {

        AppendEntriesResponse resp = new AppendEntriesResponse(
            Term.of(term), false, LogIndex.of(matchIndex),
            Term.of(conflictTerm), LogIndex.of(conflictFirst));

        byte[] encoded = AppendEntriesCodec.encodeResponse(resp);
        AppendEntriesResponse decoded = AppendEntriesCodec.decodeResponse(encoded);

        assertThat(decoded.term()).isEqualTo(resp.term());
        assertThat(decoded.success()).isFalse();
        assertThat(decoded.matchIndex()).isEqualTo(resp.matchIndex());
        assertThat(decoded.conflictTerm()).isEqualTo(resp.conflictTerm());
        assertThat(decoded.conflictFirstIndex()).isEqualTo(resp.conflictFirstIndex());
    }

    // -----------------------------------------------------------------------
    // Encoded length is deterministic (encode twice, same bytes)
    // -----------------------------------------------------------------------

    @Property
    void requestEncodingIsDeterministic(
            @ForAll @LongRange(min = 0, max = 100) long term,
            @ForAll @StringLength(min = 1, max = 10) @AlphaChars String leaderId) {

        AppendEntriesRequest req = new AppendEntriesRequest(
            Term.of(term), NodeId.of(leaderId),
            LogIndex.ZERO, Term.ZERO, List.of(), LogIndex.ZERO);

        assertThat(AppendEntriesCodec.encodeRequest(req))
            .isEqualTo(AppendEntriesCodec.encodeRequest(req));
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private static List<LogEntry> buildEntries(int count, long startIndex, long term) {
        List<LogEntry> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            byte[] payload = ("cmd-" + (startIndex + i)).getBytes();
            list.add(new LogEntry(Term.of(term), LogIndex.of(startIndex + i), payload));
        }
        return list;
    }
}
