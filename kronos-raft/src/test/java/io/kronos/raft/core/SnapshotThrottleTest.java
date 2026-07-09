package io.kronos.raft.core;

import io.kronos.common.model.NodeId;
import io.kronos.network.rpc.RpcDispatcher;
import io.kronos.raft.log.InMemoryRaftLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for snapshot streaming throttle pacing (improvement.md item 108).
 */
class SnapshotThrottleTest {

    @TempDir
    Path tmpDir;

    private ScheduledExecutorService raftThread;
    private RaftNode node;

    @BeforeEach
    void setUp() {
        raftThread = Executors.newSingleThreadScheduledExecutor();
        node = new RaftNode(NodeId.of("n1"), List.of(), Map.of(),
            new RpcDispatcher(raftThread), new InMemoryRaftLog(),
            tmpDir, 60_000, 120_000, 50, raftThread);
    }

    @AfterEach
    void tearDown() {
        node.stop();
    }

    @Test
    void unlimitedByDefaultMeansNoDelay() {
        // No throttle configured (default) — chunks are never paced.
        assertThat(node.snapshotChunkPacingDelayMs(System.nanoTime())).isZero();
    }

    @Test
    void pacesNextChunkWhenSentTooRecently() {
        // 256 KiB chunks at 256 KiB/s ⇒ ~1000 ms required interval between chunks.
        node.setSnapshotThrottleBytesPerSec(256 * 1024);
        long justNow = System.nanoTime();
        long delay = node.snapshotChunkPacingDelayMs(justNow);
        // The previous chunk was sent essentially now, so we must wait close to a full second.
        assertThat(delay).isBetween(800L, 1000L);
    }

    @Test
    void noDelayWhenEnoughTimeAlreadyElapsed() {
        node.setSnapshotThrottleBytesPerSec(256 * 1024);
        // Pretend the previous chunk was sent 5 seconds ago — well past the required interval.
        long longAgo = System.nanoTime() - 5_000_000_000L;
        assertThat(node.snapshotChunkPacingDelayMs(longAgo)).isZero();
    }

    @Test
    void higherRateMeansShorterDelay() {
        // 1 MiB/s ⇒ a 256 KiB chunk needs ~250 ms spacing.
        node.setSnapshotThrottleBytesPerSec(1024 * 1024);
        long delay = node.snapshotChunkPacingDelayMs(System.nanoTime());
        assertThat(delay).isBetween(180L, 260L);
    }

    @Test
    void negativeThrottleIsTreatedAsUnlimited() {
        node.setSnapshotThrottleBytesPerSec(-100);
        assertThat(node.snapshotChunkPacingDelayMs(System.nanoTime())).isZero();
    }
}
