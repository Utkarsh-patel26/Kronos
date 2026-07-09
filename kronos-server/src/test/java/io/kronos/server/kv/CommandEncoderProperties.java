package io.kronos.server.kv;

import io.kronos.common.model.LogIndex;
import net.jqwik.api.*;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Property-based tests for CommandEncoder → KvStateMachine round-trips (item 179).
 *
 * Each property encodes a command, applies it to a fresh {@link KvStateMachine},
 * then verifies the resulting store state matches the expected outcome. This
 * encodes the encoding invariants once instead of one example per type.
 */
@SuppressWarnings("unchecked")
class CommandEncoderProperties {

    // -----------------------------------------------------------------------
    // Arbitraries
    // -----------------------------------------------------------------------

    /** Non-empty string keys safe for DataOutputStream.writeUTF. */
    @Provide
    Arbitrary<String> nonEmptyKey() {
        return Arbitraries.strings()
            .withCharRange('a', 'z')
            .ofMinLength(1)
            .ofMaxLength(200);
    }

    /** Arbitrary byte-array values 0–1024 bytes. */
    @Provide
    Arbitrary<byte[]> value() {
        return Arbitraries.bytes().array(byte[].class).ofMinSize(0).ofMaxSize(1024);
    }

    /**
     * Non-empty byte-array values (1–1024 bytes).
     * Used in CAS tests to avoid the KvStateMachine special case where an empty
     * expected value means "key must be absent", which would fail for a key that
     * already has a value in the store.
     */
    @Provide
    Arbitrary<byte[]> nonEmptyValue() {
        return Arbitraries.bytes().array(byte[].class).ofMinSize(1).ofMaxSize(1024);
    }

    /** Monotonically increasing LogIndex supplier — each call returns index + 1. */
    private static LogIndex nextIndex(long[] counter) {
        return LogIndex.of(++counter[0]);
    }

    // -----------------------------------------------------------------------
    // Property 1: PUT encode → apply → key present with exact value
    // -----------------------------------------------------------------------

    @Property(tries = 300)
    void putRoundTrip(
            @ForAll("nonEmptyKey") String key,
            @ForAll("value") byte[] val) {

        KvStateMachine sm = new KvStateMachine();
        long[] counter = {0};

        byte[] command = CommandEncoder.encodePut(key, val);
        sm.apply(nextIndex(counter), command);

        assertThat(sm.get(key))
            .as("PUT key must be present with the written value")
            .isEqualTo(val);
    }

    // -----------------------------------------------------------------------
    // Property 2: DELETE encode → apply → key absent
    // -----------------------------------------------------------------------

    @Property(tries = 300)
    void deleteAfterPutRemovesKey(
            @ForAll("nonEmptyKey") String key,
            @ForAll("value") byte[] val) {

        KvStateMachine sm = new KvStateMachine();
        long[] counter = {0};

        sm.apply(nextIndex(counter), CommandEncoder.encodePut(key, val));
        sm.apply(nextIndex(counter), CommandEncoder.encodeDelete(key));

        assertThat(sm.get(key))
            .as("DELETE must remove the key")
            .isNull();
    }

    @Property(tries = 200)
    void deleteNonExistentKeyIsNoOp(@ForAll("nonEmptyKey") String key) {
        KvStateMachine sm = new KvStateMachine();
        long[] counter = {0};

        // Delete without any prior PUT — key must simply stay absent.
        sm.apply(nextIndex(counter), CommandEncoder.encodeDelete(key));

        assertThat(sm.get(key))
            .as("DELETE on absent key must leave it absent")
            .isNull();
    }

    // -----------------------------------------------------------------------
    // Property 3: CAS — swap matches only when expected equals stored
    // -----------------------------------------------------------------------

    @Property(tries = 200)
    void casSwapsWhenExpectedMatches(
            @ForAll("nonEmptyKey") String key,
            @ForAll("nonEmptyValue") byte[] initial,
            @ForAll("value") byte[] newVal) {

        KvStateMachine sm = new KvStateMachine();
        long[] counter = {0};

        // Pre-condition: put the initial value. Use a non-empty initial so the CAS
        // expected check cannot hit the "empty expected == key must be absent" branch.
        sm.apply(nextIndex(counter), CommandEncoder.encodePut(key, initial));

        // CAS with the correct expected value must succeed.
        byte[] casCmd = CommandEncoder.encodeCas(key, initial, newVal);
        Object result = sm.applyWithResult(nextIndex(counter), casCmd);

        assertThat(result).as("CAS should return Boolean").isInstanceOf(Boolean.class);
        assertThat((Boolean) result).as("CAS should succeed when expected matches").isTrue();
        assertThat(sm.get(key))
            .as("store must hold the new value after a successful CAS")
            .isEqualTo(newVal);
    }

    @Property(tries = 200)
    void casFailsWhenExpectedMismatches(
            @ForAll("nonEmptyKey") String key,
            @ForAll("nonEmptyValue") byte[] stored,
            @ForAll("value") byte[] newVal) {

        // We need a guaranteed mismatch: use a wrong expected whose length always
        // differs from stored (stored has length >= 1; we make wrongExpected's
        // encoded form have length stored.length + 1 by concatenating a sentinel).
        // distinctWrong = stored bytes + one extra 0x00 byte → always different length.
        byte[] distinctWrong = new byte[stored.length + 1];
        System.arraycopy(stored, 0, distinctWrong, 0, stored.length);
        // Last byte is 0 by default, making it a different array even if the prefix matches.

        KvStateMachine sm = new KvStateMachine();
        long[] counter = {0};

        sm.apply(nextIndex(counter), CommandEncoder.encodePut(key, stored));

        Object result = sm.applyWithResult(nextIndex(counter),
            CommandEncoder.encodeCas(key, distinctWrong, newVal));

        // `distinctWrong` has length stored.length+1, which != stored.length,
        // so Arrays.equals(stored, distinctWrong) is always false.
        assertThat(result).as("CAS should return Boolean").isInstanceOf(Boolean.class);
        assertThat((Boolean) result).as("CAS should fail when expected mismatches").isFalse();
        assertThat(sm.get(key))
            .as("store must be unchanged after a failed CAS")
            .isEqualTo(stored);
    }

    // -----------------------------------------------------------------------
    // Property 4: BATCH encode → apply → final store state matches replay
    // -----------------------------------------------------------------------

    /** An arbitrary list of 1–100 put/delete batch operations on keys from a small alphabet. */
    @Provide
    Arbitrary<List<CommandEncoder.BatchOp>> batchOps() {
        // Use a small key space so ops can conflict and later ops override earlier ones.
        Arbitrary<String> shortKey = Arbitraries.strings()
            .withCharRange('a', 'e')
            .ofMinLength(1)
            .ofMaxLength(4);
        Arbitrary<byte[]> val = Arbitraries.bytes().array(byte[].class).ofMinSize(0).ofMaxSize(64);

        // Each op is either a PUT or a DELETE chosen uniformly.
        Arbitrary<CommandEncoder.BatchOp> singleOp = Arbitraries.oneOf(
            Combinators.combine(shortKey, val).as(CommandEncoder.BatchOp::put),
            shortKey.map(CommandEncoder.BatchOp::delete)
        );

        return singleOp.list().ofMinSize(1).ofMaxSize(100);
    }

    @Property(tries = 200)
    void batchFinalStateMatchesReplay(@ForAll("batchOps") List<CommandEncoder.BatchOp> ops) {
        KvStateMachine sm = new KvStateMachine();
        long[] counter = {0};

        byte[] batchCmd = CommandEncoder.encodeBatch(ops);
        sm.apply(nextIndex(counter), batchCmd);

        // Compute the expected final state by replaying ops in order (last write wins).
        Map<String, byte[]> expected = new HashMap<>();
        for (CommandEncoder.BatchOp op : ops) {
            if (op.type() == CommandEncoder.PUT) {
                expected.put(op.key(), op.value());
            } else {
                expected.remove(op.key());
            }
        }

        for (Map.Entry<String, byte[]> e : expected.entrySet()) {
            assertThat(sm.get(e.getKey()))
                .as("key '%s' must hold the expected value after batch", e.getKey())
                .isEqualTo(e.getValue());
        }

        // Keys that the replay determined are absent must not appear in the store either.
        // Collect all keys mentioned in the batch, then check that keys not in expected
        // result are absent from the SM (barring any pre-existing state — but SM is fresh).
        List<String> allKeys = new ArrayList<>();
        for (CommandEncoder.BatchOp op : ops) {
            allKeys.add(op.key());
        }
        for (String key : allKeys) {
            if (!expected.containsKey(key)) {
                assertThat(sm.get(key))
                    .as("key '%s' must be absent after batch deletes it", key)
                    .isNull();
            }
        }
    }

    // -----------------------------------------------------------------------
    // Property 5: two sequential PUTs to the same key — last write wins
    // -----------------------------------------------------------------------

    @Property(tries = 200)
    void lastPutWins(
            @ForAll("nonEmptyKey") String key,
            @ForAll("value") byte[] first,
            @ForAll("value") byte[] second) {

        KvStateMachine sm = new KvStateMachine();
        long[] counter = {0};

        sm.apply(nextIndex(counter), CommandEncoder.encodePut(key, first));
        sm.apply(nextIndex(counter), CommandEncoder.encodePut(key, second));

        assertThat(sm.get(key))
            .as("second PUT must overwrite the first")
            .isEqualTo(second);
    }
}
