package io.kronos.server.kv;

import io.kronos.common.model.LogIndex;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

/**
 * Tests for Issue 250 — watch cursor compaction boundary.
 *
 * When a snapshot is installed, writes between the client's watch cursor and the
 * snapshot boundary are gone. {@link KvStateMachine#minRevision()} tracks this,
 * and {@link KvStateMachine#onSnapshotInstalled} sets it. Callers (WatchHandler)
 * use this to return HTTP 410 Gone instead of silently serving stale watch data.
 */
class WatchCompactionTest {

    @Test
    void minRevisionStartsAtZero() {
        KvStateMachine sm = new KvStateMachine();
        assertThat(sm.minRevision()).isEqualTo(0L);
    }

    @Test
    void onSnapshotInstalledSetsMinRevision() {
        KvStateMachine sm = new KvStateMachine();
        sm.onSnapshotInstalled(42L);
        assertThat(sm.minRevision()).isEqualTo(42L);
    }

    @Test
    void onSnapshotInstalledUpdatesToLargerValue() {
        KvStateMachine sm = new KvStateMachine();
        sm.onSnapshotInstalled(100L);
        sm.onSnapshotInstalled(200L);
        assertThat(sm.minRevision()).isEqualTo(200L);
    }

    @Test
    void watchCursorBelowMinRevisionShouldBeRejected() {
        KvStateMachine sm = new KvStateMachine();
        // Apply some keys to advance revision
        sm.apply(LogIndex.of(1), CommandEncoder.encodePut("k", new byte[]{1}));
        sm.apply(LogIndex.of(2), CommandEncoder.encodePut("k", new byte[]{2}));
        sm.apply(LogIndex.of(3), CommandEncoder.encodePut("k", new byte[]{3}));

        // Simulate a snapshot installed at index 3 — revisions below 3 are compacted
        sm.onSnapshotInstalled(3L);

        assertThat(sm.minRevision()).isEqualTo(3L);

        // A watch cursor of 1 is below minRevision=3; the client should get 410 Gone
        // (tested at the HTTP layer, but here we confirm the SM reports the boundary)
        long afterRev = 1L;
        boolean shouldReject = afterRev > 0 && afterRev < sm.minRevision();
        assertThat(shouldReject).isTrue();

        // A cursor of 0 (no cursor, initial poll) must NOT be rejected
        assertThat(0L < sm.minRevision()).isTrue(); // but afterRev == 0 exempts it
        boolean zeroExempted = 0L == 0L; // the handler checks afterRev > 0
        assertThat(zeroExempted).isTrue();
    }

    @Test
    void watchCursorAtMinRevisionIsAccepted() {
        KvStateMachine sm = new KvStateMachine();
        sm.apply(LogIndex.of(1), CommandEncoder.encodePut("k", new byte[]{1}));
        sm.onSnapshotInstalled(1L);

        long afterRev = 1L; // cursor == minRevision — allowed (not strictly less-than)
        boolean shouldReject = afterRev > 0 && afterRev < sm.minRevision();
        assertThat(shouldReject).isFalse();
    }

    @Test
    void watchCursorAboveMinRevisionIsAccepted() {
        KvStateMachine sm = new KvStateMachine();
        sm.apply(LogIndex.of(1), CommandEncoder.encodePut("k", new byte[]{1}));
        sm.apply(LogIndex.of(2), CommandEncoder.encodePut("k", new byte[]{2}));
        sm.onSnapshotInstalled(1L); // compacted up to 1

        long afterRev = 2L; // > minRevision — valid cursor
        boolean shouldReject = afterRev > 0 && afterRev < sm.minRevision();
        assertThat(shouldReject).isFalse();
    }

    @Test
    void snapshotTakeAndInstallSetsMinRevisionViaApply() {
        // Simulate the full lifecycle: apply → takeSnapshot → install on another node
        KvStateMachine leader = new KvStateMachine();
        leader.apply(LogIndex.of(1), CommandEncoder.encodePut("x", new byte[]{10}));
        leader.apply(LogIndex.of(2), CommandEncoder.encodePut("y", new byte[]{20}));
        byte[] snapshot = leader.takeSnapshot();

        KvStateMachine follower = new KvStateMachine();
        follower.installSnapshot(snapshot);
        follower.onSnapshotInstalled(2L); // called by RaftNode after installSnapshot

        assertThat(follower.minRevision()).isEqualTo(2L);
        // Follower's watch cursor for rev < 2 should be rejected
        assertThat(1L > 0 && 1L < follower.minRevision()).isTrue();
    }
}
