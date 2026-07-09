package io.kronos.network.codec;

import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;
import io.kronos.common.model.Term;
import io.kronos.network.rpc.message.AppendEntriesRequest;
import io.kronos.network.rpc.message.AppendEntriesResponse;
import io.kronos.network.rpc.message.InstallSnapshotRequest;
import io.kronos.network.rpc.message.InstallSnapshotResponse;
import io.kronos.network.rpc.message.RequestVoteRequest;
import io.kronos.network.rpc.message.RequestVoteResponse;
import net.jqwik.api.*;
import net.jqwik.api.constraints.*;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Property-based tests for codec round-trips (item 179).
 *
 * Each property generates arbitrary inputs, encodes them with the production
 * codec, decodes the result and asserts field-level equality. This encodes the
 * invariant once instead of one example per test.
 */
@SuppressWarnings("unchecked")
class CodecRoundTripProperties {

    // -----------------------------------------------------------------------
    // Arbitraries
    // -----------------------------------------------------------------------

    /** Non-negative long term values (Raft terms start at 0). */
    @Provide
    Arbitrary<Long> nonNegLong() {
        return Arbitraries.longs().between(0L, Long.MAX_VALUE / 2);
    }

    /** Non-negative log index values. */
    @Provide
    Arbitrary<Long> nonNegIndex() {
        return Arbitraries.longs().between(0L, Long.MAX_VALUE / 2);
    }

    /** Non-empty ASCII node-id strings safe for DataOutputStream.writeUTF (max 65535 UTF bytes). */
    @Provide
    Arbitrary<String> nodeId() {
        return Arbitraries.strings()
            .withCharRange('a', 'z')
            .ofMinLength(1)
            .ofMaxLength(64);
    }

    /** Byte arrays 0–1024 bytes representing arbitrary log entry payloads. */
    @Provide
    Arbitrary<byte[]> payload() {
        return Arbitraries.bytes().array(byte[].class).ofMinSize(0).ofMaxSize(1024);
    }

    /** A single arbitrary LogEntry with term ≥ 1 and index ≥ 1. */
    @Provide
    Arbitrary<LogEntry> logEntry() {
        return Combinators.combine(
            Arbitraries.longs().between(1L, 1_000_000L),
            Arbitraries.longs().between(1L, 1_000_000L),
            payload()
        ).as((t, i, p) -> new LogEntry(Term.of(t), LogIndex.of(i), p));
    }

    /** A list of 0–50 LogEntry values. */
    @Provide
    Arbitrary<List<LogEntry>> entryList() {
        return logEntry().list().ofMinSize(0).ofMaxSize(50);
    }

    // -----------------------------------------------------------------------
    // AppendEntriesRequest round-trip
    // -----------------------------------------------------------------------

    @Property(tries = 200)
    void appendEntriesRequestRoundTrip(
            @ForAll("nonNegLong") long termVal,
            @ForAll("nodeId") String leaderId,
            @ForAll("nonNegIndex") long prevLogIndex,
            @ForAll("nonNegLong") long prevLogTerm,
            @ForAll("entryList") List<LogEntry> entries,
            @ForAll("nonNegIndex") long leaderCommit) {

        AppendEntriesRequest original = new AppendEntriesRequest(
            Term.of(termVal),
            NodeId.of(leaderId),
            LogIndex.of(prevLogIndex),
            Term.of(prevLogTerm),
            entries,
            LogIndex.of(leaderCommit)
        );

        byte[] encoded = AppendEntriesCodec.encodeRequest(original);
        AppendEntriesRequest decoded = AppendEntriesCodec.decodeRequest(encoded);

        assertThat(decoded.term()).isEqualTo(original.term());
        assertThat(decoded.leaderId()).isEqualTo(original.leaderId());
        assertThat(decoded.prevLogIndex()).isEqualTo(original.prevLogIndex());
        assertThat(decoded.prevLogTerm()).isEqualTo(original.prevLogTerm());
        assertThat(decoded.leaderCommit()).isEqualTo(original.leaderCommit());
        assertThat(decoded.entries()).hasSameSizeAs(original.entries());
        for (int i = 0; i < original.entries().size(); i++) {
            LogEntry orig = original.entries().get(i);
            LogEntry dec  = decoded.entries().get(i);
            assertThat(dec.term()).isEqualTo(orig.term());
            assertThat(dec.index()).isEqualTo(orig.index());
            assertThat(dec.payload()).isEqualTo(orig.payload());
        }
    }

    // -----------------------------------------------------------------------
    // AppendEntriesResponse round-trip
    // -----------------------------------------------------------------------

    @Property(tries = 200)
    void appendEntriesResponseRoundTrip(
            @ForAll("nonNegLong") long termVal,
            @ForAll boolean success,
            @ForAll("nonNegIndex") long matchIndex,
            @ForAll("nonNegLong") long conflictTermVal,
            @ForAll("nonNegIndex") long conflictFirstIndex) {

        AppendEntriesResponse original = new AppendEntriesResponse(
            Term.of(termVal),
            success,
            LogIndex.of(matchIndex),
            Term.of(conflictTermVal),
            LogIndex.of(conflictFirstIndex)
        );

        byte[] encoded = AppendEntriesCodec.encodeResponse(original);
        AppendEntriesResponse decoded = AppendEntriesCodec.decodeResponse(encoded);

        assertThat(decoded.term()).isEqualTo(original.term());
        assertThat(decoded.success()).isEqualTo(original.success());
        assertThat(decoded.matchIndex()).isEqualTo(original.matchIndex());
        assertThat(decoded.conflictTerm()).isEqualTo(original.conflictTerm());
        assertThat(decoded.conflictFirstIndex()).isEqualTo(original.conflictFirstIndex());
    }

    // -----------------------------------------------------------------------
    // RequestVoteRequest round-trip
    // -----------------------------------------------------------------------

    @Property(tries = 200)
    void requestVoteRequestRoundTrip(
            @ForAll("nonNegLong") long termVal,
            @ForAll("nodeId") String candidateId,
            @ForAll("nonNegIndex") long lastLogIndex,
            @ForAll("nonNegLong") long lastLogTerm) {

        RequestVoteRequest original = new RequestVoteRequest(
            Term.of(termVal),
            NodeId.of(candidateId),
            LogIndex.of(lastLogIndex),
            Term.of(lastLogTerm)
        );

        byte[] encoded = RequestVoteCodec.encodeRequest(original);
        RequestVoteRequest decoded = RequestVoteCodec.decodeRequest(encoded);

        assertThat(decoded.term()).isEqualTo(original.term());
        assertThat(decoded.candidateId()).isEqualTo(original.candidateId());
        assertThat(decoded.lastLogIndex()).isEqualTo(original.lastLogIndex());
        assertThat(decoded.lastLogTerm()).isEqualTo(original.lastLogTerm());
    }

    // -----------------------------------------------------------------------
    // RequestVoteResponse round-trip
    // -----------------------------------------------------------------------

    @Property(tries = 200)
    void requestVoteResponseRoundTrip(
            @ForAll("nonNegLong") long termVal,
            @ForAll boolean voteGranted) {

        RequestVoteResponse original = new RequestVoteResponse(Term.of(termVal), voteGranted);

        byte[] encoded = RequestVoteCodec.encodeResponse(original);
        RequestVoteResponse decoded = RequestVoteCodec.decodeResponse(encoded);

        assertThat(decoded.term()).isEqualTo(original.term());
        assertThat(decoded.voteGranted()).isEqualTo(original.voteGranted());
    }

    // -----------------------------------------------------------------------
    // InstallSnapshotRequest round-trip (no HMAC)
    // -----------------------------------------------------------------------

    @Property(tries = 150)
    void installSnapshotRequestRoundTrip(
            @ForAll("nonNegLong") long termVal,
            @ForAll("nodeId") String leaderId,
            @ForAll("nonNegIndex") long lastIncludedIndex,
            @ForAll("nonNegLong") long lastIncludedTerm,
            @ForAll @IntRange(min = 0, max = 1_000_000) int offset,
            @ForAll("payload") byte[] data,
            @ForAll boolean done) {

        InstallSnapshotRequest original = new InstallSnapshotRequest(
            Term.of(termVal),
            NodeId.of(leaderId),
            LogIndex.of(lastIncludedIndex),
            Term.of(lastIncludedTerm),
            offset,
            data,
            done
        );

        byte[] encoded = InstallSnapshotCodec.encodeRequest(original);
        InstallSnapshotRequest decoded = InstallSnapshotCodec.decodeRequest(encoded);

        assertThat(decoded.term()).isEqualTo(original.term());
        assertThat(decoded.leaderId()).isEqualTo(original.leaderId());
        assertThat(decoded.lastIncludedIndex()).isEqualTo(original.lastIncludedIndex());
        assertThat(decoded.lastIncludedTerm()).isEqualTo(original.lastIncludedTerm());
        assertThat(decoded.offset()).isEqualTo(original.offset());
        assertThat(decoded.data()).isEqualTo(original.data());
        assertThat(decoded.done()).isEqualTo(original.done());
    }

    // -----------------------------------------------------------------------
    // InstallSnapshotResponse round-trip
    // -----------------------------------------------------------------------

    @Property(tries = 200)
    void installSnapshotResponseRoundTrip(
            @ForAll("nonNegLong") long termVal,
            @ForAll boolean success,
            @ForAll @LongRange(min = 0) long assembledBytes) {

        InstallSnapshotResponse original = new InstallSnapshotResponse(
            Term.of(termVal), success, assembledBytes);

        byte[] encoded = InstallSnapshotCodec.encodeResponse(original);
        InstallSnapshotResponse decoded = InstallSnapshotCodec.decodeResponse(encoded);

        assertThat(decoded.term()).isEqualTo(original.term());
        assertThat(decoded.success()).isEqualTo(original.success());
        assertThat(decoded.assembledBytes()).isEqualTo(original.assembledBytes());
    }
}
