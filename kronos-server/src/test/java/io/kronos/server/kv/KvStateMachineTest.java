package io.kronos.server.kv;

import io.kronos.common.model.LogIndex;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class KvStateMachineTest {

    private static final String OLD_VAL = "old";
    private static final String NEW_VAL = "new";

    private KvStateMachine sm;

    @BeforeEach
    void setUp() { sm = new KvStateMachine(); }

    @Test
    void putStoresValue() {
        apply(1, CommandEncoder.encodePut("x", bytes("hello")));
        assertThat(sm.get("x")).isEqualTo(bytes("hello"));
    }

    @Test
    void putOverwritesExisting() {
        apply(1, CommandEncoder.encodePut("x", bytes("a")));
        apply(2, CommandEncoder.encodePut("x", bytes("b")));
        assertThat(sm.get("x")).isEqualTo(bytes("b"));
    }

    @Test
    void deleteRemovesKey() {
        apply(1, CommandEncoder.encodePut("x", bytes("v")));
        apply(2, CommandEncoder.encodeDelete("x"));
        assertThat(sm.get("x")).isNull();
        assertThat(sm.size()).isEqualTo(0);
    }

    @Test
    void casSwapsWhenMatches() {
        apply(1, CommandEncoder.encodePut("k", bytes(OLD_VAL)));
        apply(2, CommandEncoder.encodeCas("k", bytes(OLD_VAL), bytes(NEW_VAL)));
        assertThat(sm.get("k")).isEqualTo(bytes(NEW_VAL));
    }

    @Test
    void casIgnoresWhenMismatch() {
        apply(1, CommandEncoder.encodePut("k", bytes(OLD_VAL)));
        apply(2, CommandEncoder.encodeCas("k", bytes("wrong"), bytes(NEW_VAL)));
        assertThat(sm.get("k")).isEqualTo(bytes(OLD_VAL));
    }

    @Test
    void casWithEmptyExpectedCreatesAbsentKey() {
        // An empty expected value means "key must be absent" — create-if-absent.
        apply(1, CommandEncoder.encodeCas("missing", new byte[0], bytes("v")));
        assertThat(sm.get("missing")).isEqualTo(bytes("v"));
    }

    @Test
    void casWithEmptyExpectedDoesNotOverwriteExistingKey() {
        apply(1, CommandEncoder.encodePut("k", bytes(OLD_VAL)));
        apply(2, CommandEncoder.encodeCas("k", new byte[0], bytes(NEW_VAL)));
        assertThat(sm.get("k")).isEqualTo(bytes(OLD_VAL));
    }

    @Test
    void unknownCommandTypeIsIgnored() {
        apply(1, new byte[]{(byte) 0xFF});
        assertThat(sm.size()).isEqualTo(0);
    }

    @Test
    void emptyCommandIsIgnored() {
        apply(1, new byte[0]);
        assertThat(sm.size()).isEqualTo(0);
    }

    // -----------------------------------------------------------------------
    // Batch
    // -----------------------------------------------------------------------

    @Test
    void batchAppliesAllOps() {
        apply(1, CommandEncoder.encodeBatch(java.util.List.of(
            CommandEncoder.BatchOp.put("a", bytes("1")),
            CommandEncoder.BatchOp.put("b", bytes("2")),
            CommandEncoder.BatchOp.put("c", bytes("3")))));

        assertThat(sm.get("a")).isEqualTo(bytes("1"));
        assertThat(sm.get("b")).isEqualTo(bytes("2"));
        assertThat(sm.get("c")).isEqualTo(bytes("3"));
    }

    @Test
    void batchMixesPutsAndDeletes() {
        apply(1, CommandEncoder.encodePut("victim", bytes("v")));
        apply(2, CommandEncoder.encodeBatch(java.util.List.of(
            CommandEncoder.BatchOp.put("kept", bytes("k")),
            CommandEncoder.BatchOp.delete("victim"))));

        assertThat(sm.get("kept")).isEqualTo(bytes("k"));
        assertThat(sm.get("victim")).isNull();
    }

    @Test
    void corruptBatchIsRejectedWhole() {
        // A batch whose second op has an invalid type byte: nothing must apply.
        java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream();
        java.io.DataOutputStream dos = new java.io.DataOutputStream(baos);
        try {
            dos.writeByte(0x04);          // BATCH
            dos.writeInt(2);              // two ops
            dos.writeByte(0x01);          // PUT
            dos.writeUTF("good");
            dos.writeInt(1);
            dos.write(new byte[]{'x'});
            dos.writeByte(0x7F);          // invalid op type
            dos.writeUTF("bad");
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }

        apply(1, baos.toByteArray());

        assertThat(sm.get("good")).as("corrupt batch must not half-apply").isNull();
        assertThat(sm.size()).isEqualTo(0);
    }

    @Test
    void emptyBatchEncodingIsRejected() {
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> CommandEncoder.encodeBatch(java.util.List.of()))
            .isInstanceOf(IllegalArgumentException.class);
    }

    // -----------------------------------------------------------------------
    // Watch
    // -----------------------------------------------------------------------

    @Test
    void watchCompletesOnPut() throws Exception {
        var f = sm.watch("w", 0);
        assertThat(f).isNotDone();

        apply(1, CommandEncoder.encodePut("w", bytes("v1")));

        KvStateMachine.WatchEvent ev = f.get(1, java.util.concurrent.TimeUnit.SECONDS);
        assertThat(ev.key()).isEqualTo("w");
        assertThat(ev.value()).isEqualTo(bytes("v1"));
        assertThat(ev.deleted()).isFalse();
        assertThat(ev.rev()).isGreaterThan(0);
    }

    @Test
    void watchReportsDelete() throws Exception {
        apply(1, CommandEncoder.encodePut("w", bytes("v")));
        long rev = sm.keyRevision("w");

        var f = sm.watch("w", rev);
        apply(2, CommandEncoder.encodeDelete("w"));

        KvStateMachine.WatchEvent ev = f.get(1, java.util.concurrent.TimeUnit.SECONDS);
        assertThat(ev.deleted()).isTrue();
        assertThat(ev.value()).isNull();
        assertThat(ev.rev()).isGreaterThan(rev);
    }

    @Test
    void watchCompletesImmediatelyWhenChangeAlreadyHappened() throws Exception {
        apply(1, CommandEncoder.encodePut("w", bytes("v")));

        var f = sm.watch("w", 0); // rev 0 predates the put

        assertThat(f).isDone();
        assertThat(f.get().value()).isEqualTo(bytes("v"));
    }

    @Test
    void watchReplaysRapidChangesInsteadOfCoalescing() throws Exception {
        // Item 70: guaranteed watch history replay.
        apply(1, CommandEncoder.encodePut("w", bytes("v1")));
        apply(2, CommandEncoder.encodePut("w", bytes("v2")));

        var f = sm.watch("w", 0); // cursor predates both changes
        assertThat(f).isDone();
        assertThat(f.get().value()).isEqualTo(bytes("v1"));
        assertThat(f.get().rev()).isEqualTo(1L);

        var f2 = sm.watch("w", 1L);
        assertThat(f2).isDone();
        assertThat(f2.get().value()).isEqualTo(bytes("v2"));
        assertThat(f2.get().rev()).isEqualTo(2L);
    }

    @Test
    void failedCasDoesNotWakeWatchers() {
        apply(1, CommandEncoder.encodePut("w", bytes(OLD_VAL)));
        var f = sm.watch("w", sm.keyRevision("w"));

        apply(2, CommandEncoder.encodeCas("w", bytes("wrong"), bytes(NEW_VAL)));

        assertThat(f).as("a CAS that did not swap is not a change").isNotDone();
    }

    @Test
    void deleteOfMissingKeyDoesNotWakeWatchers() {
        var f = sm.watch("ghost", 0);
        apply(1, CommandEncoder.encodeDelete("ghost"));
        assertThat(f).isNotDone();
    }

    @Test
    void unwatchedFutureIsNotCompleted() {
        var f = sm.watch("w", 0);
        sm.unwatch("w", f);

        apply(1, CommandEncoder.encodePut("w", bytes("v")));

        assertThat(f).isNotDone();
    }

    @Test
    void revisionIncreasesAcrossKeysMonotonically() {
        apply(1, CommandEncoder.encodePut("a", bytes("1")));
        long revA = sm.keyRevision("a");
        apply(2, CommandEncoder.encodePut("b", bytes("2")));
        long revB = sm.keyRevision("b");

        assertThat(revA).isGreaterThan(0);
        assertThat(revB).isGreaterThan(revA);
    }

    // -----------------------------------------------------------------------
    // Snapshot round-trip
    // -----------------------------------------------------------------------

    @Test
    void snapshotRoundTrip() {
        apply(1, CommandEncoder.encodePut("a", bytes("1")));
        apply(2, CommandEncoder.encodePut("b", bytes("2")));
        apply(3, CommandEncoder.encodePut("c", bytes("3")));

        byte[] snapshot = sm.takeSnapshot();

        KvStateMachine restored = new KvStateMachine();
        restored.installSnapshot(snapshot);

        assertThat(restored.get("a")).isEqualTo(bytes("1"));
        assertThat(restored.get("b")).isEqualTo(bytes("2"));
        assertThat(restored.get("c")).isEqualTo(bytes("3"));
        assertThat(restored.size()).isEqualTo(3);
    }

    @Test
    void installSnapshotReplacesExistingState() {
        apply(1, CommandEncoder.encodePut(OLD_VAL, bytes("v")));
        byte[] snapshot = sm.takeSnapshot();

        KvStateMachine sm2 = new KvStateMachine();
        sm2.apply(LogIndex.ONE, CommandEncoder.encodePut("other", bytes("x")));
        sm2.installSnapshot(snapshot);

        assertThat(sm2.get(OLD_VAL)).isEqualTo(bytes("v"));
        assertThat(sm2.get("other")).isNull();
    }

    @Test
    void installEmptySnapshot() {
        apply(1, CommandEncoder.encodePut("x", bytes("v")));
        sm.installSnapshot(new byte[0]);
        assertThat(sm.size()).isEqualTo(0);
    }

    @Test
    void emptySnapshotRoundTrip() {
        byte[] snapshot = sm.takeSnapshot();
        KvStateMachine restored = new KvStateMachine();
        restored.installSnapshot(snapshot);
        assertThat(restored.size()).isEqualTo(0);
    }

    // -----------------------------------------------------------------------
    // Client request dedup (item 4)
    // -----------------------------------------------------------------------

    @Test
    void dedupRetryReturnsCachedResultWithoutReapplying() {
        apply(1, CommandEncoder.encodePut("k", bytes(OLD_VAL)));
        byte[] cas     = CommandEncoder.encodeCas("k", bytes(OLD_VAL), bytes(NEW_VAL));
        byte[] wrapped = CommandEncoder.encodeDedup("client-1", 1L, cas);

        // First application: the CAS swaps old -> new and reports true.
        Object first = sm.applyWithResult(LogIndex.of(2), wrapped);
        assertThat(first).isEqualTo(Boolean.TRUE);
        assertThat(sm.get("k")).isEqualTo(bytes(NEW_VAL));

        // Reset the key so a *re-application* of the CAS would behave differently.
        apply(3, CommandEncoder.encodePut("k", bytes(OLD_VAL)));

        // Retried request (same clientId + seq) must NOT re-apply the CAS: it returns
        // the cached true and leaves the just-reset value untouched.
        Object retry = sm.applyWithResult(LogIndex.of(4), wrapped);
        assertThat(retry).isEqualTo(Boolean.TRUE);
        assertThat(sm.get("k")).isEqualTo(bytes(OLD_VAL));
        assertThat(sm.sessionCount()).isEqualTo(1);
    }

    @Test
    void dedupAppliesNewSequenceForSameClient() {
        byte[] p1 = CommandEncoder.encodeDedup("c", 1L, CommandEncoder.encodePut("a", bytes("1")));
        byte[] p2 = CommandEncoder.encodeDedup("c", 2L, CommandEncoder.encodePut("a", bytes("2")));
        sm.applyWithResult(LogIndex.of(1), p1);
        sm.applyWithResult(LogIndex.of(2), p2);
        assertThat(sm.get("a")).isEqualTo(bytes("2"));
    }

    @Test
    void dedupTableSurvivesSnapshotRoundTrip() {
        byte[] cas     = CommandEncoder.encodeCas("k", bytes(""), bytes(NEW_VAL)); // create-if-absent
        byte[] wrapped = CommandEncoder.encodeDedup("client-7", 5L, cas);
        assertThat(sm.applyWithResult(LogIndex.of(1), wrapped)).isEqualTo(Boolean.TRUE);

        // Restore from snapshot — the dedup session must come back with the KV state.
        KvStateMachine restored = new KvStateMachine();
        restored.installSnapshot(sm.takeSnapshot());
        assertThat(restored.get("k")).isEqualTo(bytes(NEW_VAL));
        assertThat(restored.sessionCount()).isEqualTo(1);

        // Reset then replay the same wrapped command on the restored SM: dedup must
        // recognise it from the snapshot and skip re-applying.
        restored.apply(LogIndex.of(2), CommandEncoder.encodeDelete("k"));
        Object retry = restored.applyWithResult(LogIndex.of(3), wrapped);
        assertThat(retry).isEqualTo(Boolean.TRUE);
        assertThat(restored.get("k")).isNull(); // CAS was NOT re-applied
    }

    @Test
    void legacySnapshotWithoutSessionsStillRestores() throws Exception {
        // A pre-item-4 snapshot: [int kv-count][UTF key][int len][value]... with no
        // version magic and no session section. It must still restore cleanly.
        java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream();
        java.io.DataOutputStream dos = new java.io.DataOutputStream(baos);
        dos.writeInt(1);
        dos.writeUTF("legacy");
        byte[] v = bytes("value");
        dos.writeInt(v.length);
        dos.write(v);
        dos.flush();

        KvStateMachine restored = new KvStateMachine();
        restored.installSnapshot(baos.toByteArray());
        assertThat(restored.get("legacy")).isEqualTo(bytes("value"));
        assertThat(restored.sessionCount()).isEqualTo(0);
    }

    // -----------------------------------------------------------------------
    // Pagination cursor (item 146)
    // -----------------------------------------------------------------------

    @Test
    void keysResumeStrictlyAfterCursor() {
        for (String k : new String[]{"a", "b", "c", "d", "e"}) {
            apply(1, CommandEncoder.encodePut(k, bytes("v")));
        }
        // First page of 2, no cursor.
        assertThat(sm.keys("", null, 2)).containsExactly("a", "b");
        // Resume after "b" — must not re-emit "b".
        assertThat(sm.keys("", "b", 2)).containsExactly("c", "d");
        // Resume after "d" — final partial page.
        assertThat(sm.keys("", "d", 2)).containsExactly("e");
    }

    @Test
    void keysCursorRespectsPrefix() {
        for (String k : new String[]{"app/1", "app/2", "app/3", "other"}) {
            apply(1, CommandEncoder.encodePut(k, bytes("v")));
        }
        assertThat(sm.keys("app/", "app/1", 10)).containsExactly("app/2", "app/3");
        // A cursor below the prefix falls back to scanning from the prefix.
        assertThat(sm.keys("app/", "aaa", 10)).containsExactly("app/1", "app/2", "app/3");
    }

    // -----------------------------------------------------------------------
    // Item 133 — large-value chunking
    // -----------------------------------------------------------------------

    @Test
    void chunkDataAndManifestAssembleValue() {
        byte[] part0 = bytes("hello ");
        byte[] part1 = bytes("world");
        apply(1, CommandEncoder.encodeChunkData("mykey", 0, part0));
        apply(2, CommandEncoder.encodeChunkData("mykey", 1, part1));
        apply(3, CommandEncoder.encodeChunkManifest("mykey", 2, part0.length + part1.length));

        byte[] result = sm.get("mykey");
        assertThat(result).isEqualTo(bytes("hello world"));
    }

    @Test
    void chunkKeysAreNotExposedInKeyListing() {
        apply(1, CommandEncoder.encodeChunkData("mykey", 0, bytes("chunk")));
        // Before manifest: the internal __chunk__ key must not appear in keys()
        assertThat(sm.keys()).noneMatch(k -> k.startsWith("__chunk__"));
    }

    @Test
    void chunkManifestWithMissingChunkDropsSilently() {
        // Only store chunk 0, skip chunk 1, then send manifest expecting 2 chunks.
        apply(1, CommandEncoder.encodeChunkData("mykey", 0, bytes("data")));
        apply(2, CommandEncoder.encodeChunkManifest("mykey", 2, 8));
        // The key must not be written when a chunk is missing
        assertThat(sm.get("mykey")).isNull();
    }

    @Test
    void chunkManifestOverwritesExistingKey() {
        apply(1, CommandEncoder.encodePut("mykey", bytes("old")));
        apply(2, CommandEncoder.encodeChunkData("mykey", 0, bytes("new")));
        apply(3, CommandEncoder.encodeChunkManifest("mykey", 1, 3));
        assertThat(sm.get("mykey")).isEqualTo(bytes("new"));
    }

    @Test
    void chunkKeysAreRemovedAfterManifestAssembly() {
        apply(1, CommandEncoder.encodeChunkData("mykey", 0, bytes("A")));
        apply(2, CommandEncoder.encodeChunkData("mykey", 1, bytes("B")));
        apply(3, CommandEncoder.encodeChunkManifest("mykey", 2, 2));
        // After assembly the chunk staging keys should be gone
        assertThat(sm.keys()).containsExactly("mykey");
    }

    @Test
    void chunkKeysExcludedFromKeysPrefixListing() {
        apply(1, CommandEncoder.encodeChunkData("mykey", 0, bytes("chunk")));
        // The __chunk__ prefix must not appear in prefix scans either
        assertThat(sm.keys("__", null, 100)).isEmpty();
    }

    @Test
    void chunkWatchFiresOnManifestAssembly() throws Exception {
        var f = sm.watch("mykey", 0);
        apply(1, CommandEncoder.encodeChunkData("mykey", 0, bytes("hello")));
        assertThat(f).as("watch must not fire before manifest").isNotDone();
        apply(2, CommandEncoder.encodeChunkManifest("mykey", 1, 5));
        KvStateMachine.WatchEvent ev = f.get(1, java.util.concurrent.TimeUnit.SECONDS);
        assertThat(ev.key()).isEqualTo("mykey");
        assertThat(ev.value()).isEqualTo(bytes("hello"));
        assertThat(ev.deleted()).isFalse();
    }

    @Test
    void largeChunkedValueRoundTrip() {
        // Simulate a value larger than CHUNK_THRESHOLD (8 MiB) split into 2 chunks
        byte[] chunk0 = new byte[8 * 1024 * 1024];
        byte[] chunk1 = new byte[1024];
        java.util.Arrays.fill(chunk0, (byte) 0xAB);
        java.util.Arrays.fill(chunk1, (byte) 0xCD);
        long totalSize = chunk0.length + chunk1.length;
        apply(1, CommandEncoder.encodeChunkData("bigkey", 0, chunk0));
        apply(2, CommandEncoder.encodeChunkData("bigkey", 1, chunk1));
        apply(3, CommandEncoder.encodeChunkManifest("bigkey", 2, totalSize));

        byte[] assembled = sm.get("bigkey");
        assertThat(assembled).hasSize((int) totalSize);
        assertThat(assembled[0]).isEqualTo((byte) 0xAB);
        assertThat(assembled[chunk0.length]).isEqualTo((byte) 0xCD);
    }

    // -----------------------------------------------------------------------

    private void apply(long idx, byte[] command) {
        sm.apply(LogIndex.of(idx), command);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
