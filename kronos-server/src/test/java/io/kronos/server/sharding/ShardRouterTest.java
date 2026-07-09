package io.kronos.server.sharding;

import io.kronos.common.model.NodeId;
import io.kronos.network.channel.NioServer;
import io.kronos.network.rpc.RpcDispatcher;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.raft.log.InMemoryRaftLog;
import io.kronos.server.kv.KvStateMachine;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link ShardRouter} and {@link MultiRaftCoordinator} — the
 * routing primitives that {@code ShardedKeysHandler} relies on. Prior to this
 * test class the sharding package had zero coverage.
 */
class ShardRouterTest {

    @TempDir
    Path tmpDir;

    private ScheduledExecutorService raftThread;
    private NioServer nioServer;
    private RaftNode raftNode;

    @AfterEach
    void tearDown() {
        if (raftNode != null) {
            try { raftNode.stop(); } catch (Exception ignored) { /* best effort */ }
        }
        if (nioServer != null) {
            try { nioServer.close(); } catch (Exception ignored) { /* best effort */ }
        }
        if (raftThread != null) {
            raftThread.shutdownNow();
        }
    }

    /** Single-node Raft group (no peers) so it becomes leader immediately. Only
     *  used to give {@link MultiRaftCoordinator#registerShard} a real, non-null
     *  {@link RaftNode} — {@code ConcurrentHashMap} rejects null values. */
    private RaftNode newSingleNodeRaft(String nodeId, KvStateMachine sm) throws Exception {
        NodeId id = NodeId.of(nodeId);
        raftThread = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "raft-" + nodeId);
            t.setDaemon(true);
            return t;
        });
        RpcDispatcher dispatcher = new RpcDispatcher(raftThread);
        nioServer = new NioServer("127.0.0.1", 0, dispatcher::dispatch);
        dispatcher.setWriter(nioServer::enqueueWrite);
        Thread nioThread = new Thread(nioServer, "nio-" + nodeId);
        nioThread.setDaemon(true);

        raftNode = new RaftNode(id, List.of(), Map.of(), dispatcher,
            new InMemoryRaftLog(), tmpDir, 150, 300, 50, raftThread, sm);
        raftNode.start();
        nioThread.start();

        long deadline = System.currentTimeMillis() + 3000;
        while (raftNode.role() != RaftRole.LEADER && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        assertThat(raftNode.role()).isEqualTo(RaftRole.LEADER);
        return raftNode;
    }

    @Test
    void hashShardingIsDeterministicAndInRange() {
        ShardRouter router = new ShardRouter();
        router.configureHashSharding(8);

        for (String key : List.of("a", "b", "user:1", "user:2", "order:9999", "")) {
            int shard = router.shardFor(key);
            assertThat(shard).isBetween(0, 7);
            // Same key must always hash to the same shard — routing must be stable
            // across calls, nodes, and restarts (the router is not stateful per-key).
            assertThat(router.shardFor(key)).isEqualTo(shard);
        }
    }

    @Test
    void hashShardingDistributesKeysAcrossAllShards() {
        // Not a statistical rigor test — just confirms the hash isn't degenerate
        // (e.g. always returning 0), which would silently defeat sharding entirely.
        ShardRouter router = new ShardRouter();
        router.configureHashSharding(4);

        Set<Integer> seen = new java.util.HashSet<>();
        for (int i = 0; i < 500; i++) {
            seen.add(router.shardFor("key-" + i));
        }
        assertThat(seen).containsExactlyInAnyOrder(0, 1, 2, 3);
    }

    @Test
    void rangeShardingRoutesByFloorBoundary() {
        ShardRouter router = new ShardRouter();
        router.configureRangeSharding(List.of(
            new ShardRouter.RangeBoundary(0, "a", "m"),
            new ShardRouter.RangeBoundary(1, "m", null)));

        assertThat(router.shardFor("apple")).isEqualTo(0);
        assertThat(router.shardFor("aardvark")).isEqualTo(0);
        assertThat(router.shardFor("melon")).isEqualTo(1);
        assertThat(router.shardFor("zebra")).isEqualTo(1);
    }

    @Test
    void rangeShardingWithNoBoundariesRoutesEverythingToShardZero() {
        ShardRouter router = new ShardRouter();
        assertThat(router.getMode()).isEqualTo(ShardRouter.ShardingMode.HASH);
        router.configureRangeSharding(List.of());
        assertThat(router.getMode()).isEqualTo(ShardRouter.ShardingMode.RANGE);
        assertThat(router.shardFor("anything")).isEqualTo(0);
    }

    @Test
    void splitShardIntroducesNewBoundary() {
        ShardRouter router = new ShardRouter();
        router.configureRangeSharding(List.of(new ShardRouter.RangeBoundary(0, "a", null)));
        assertThat(router.shardFor("n")).isEqualTo(0);

        router.splitShard(0, "m", 1);

        assertThat(router.shardFor("apple")).isEqualTo(0);
        assertThat(router.shardFor("zebra")).isEqualTo(1);
        assertThat(router.getShardCount()).isEqualTo(2);
    }

    @Test
    void mergeShardsRemovesTheAbsorbedBoundary() {
        ShardRouter router = new ShardRouter();
        router.configureRangeSharding(List.of(
            new ShardRouter.RangeBoundary(0, "a", "m"),
            new ShardRouter.RangeBoundary(1, "m", null)));

        router.mergeShards(0, 1);

        // shard 1's boundary is gone — everything now floors to shard 0
        assertThat(router.shardFor("zebra")).isEqualTo(0);
        assertThat(router.descriptorFor(1)).isNull();
    }

    @Test
    void isOverLeadingFlagsNodesLeadingMoreThanFairShare() {
        ShardRouter router = new ShardRouter();
        // isOverLeading's fair-share denominator is the configured shardCount field,
        // not the number of registered descriptors — establish it explicitly.
        router.configureHashSharding(4);
        NodeId me = NodeId.of("n1");
        NodeId other = NodeId.of("n2");
        router.updateShard(new ShardRouter.ShardDescriptor(0, List.of(me, other), me));
        router.updateShard(new ShardRouter.ShardDescriptor(1, List.of(me, other), me));
        router.updateShard(new ShardRouter.ShardDescriptor(2, List.of(me, other), other));

        // 2 of 4 total shards led by "me", cluster size 2 -> fair share = 4/2 = 2.0, ceil = 2.
        // ledByMe (2) is not > 2, so not over-leading yet.
        assertThat(router.isOverLeading(me, 2)).isFalse();

        router.updateShard(new ShardRouter.ShardDescriptor(3, List.of(me, other), me));
        // now leading 3 of 4 shards -> exceeds the fair share of 2
        assertThat(router.isOverLeading(me, 2)).isTrue();
        assertThat(router.electionBiasMs(150, me, 2)).isEqualTo(300L);
    }

    // -------------------------------------------------------------------
    // MultiRaftCoordinator — registration + routing (Item 45, now wired)
    // -------------------------------------------------------------------

    @Test
    void coordinatorRoutesToRegisteredLocalShardOnly() throws Exception {
        ShardRouter router = new ShardRouter();
        router.configureHashSharding(2);
        MultiRaftCoordinator coordinator = new MultiRaftCoordinator(NodeId.of("n1"), router);

        // No shard registered yet — nothing is local.
        assertThat(coordinator.raftForShard(0)).isNull();
        assertThat(coordinator.raftForShard(1)).isNull();
        assertThat(coordinator.localShardIds()).isEmpty();

        // registerShard is exactly what NodeBootstrap now calls with the process's
        // own single-shard RaftNode/KvStateMachine — exercise it with a real
        // (single-node, self-elected) RaftNode rather than a mock.
        KvStateMachine sm = new KvStateMachine();
        RaftNode raft = newSingleNodeRaft("n1", sm);
        coordinator.registerShard(0, raft, sm);

        assertThat(coordinator.localShardIds()).containsExactly(0);
        assertThat(coordinator.raftForShard(0)).isSameAs(raft);
        assertThat(coordinator.raftForShard(1)).isNull();
        assertThat(coordinator.smForShard(0)).isSameAs(sm);
        assertThat(coordinator.smForShard(1)).isNull();

        coordinator.deregisterShard(0);
        assertThat(coordinator.localShardIds()).isEmpty();
    }

    @Test
    void coordinatorShardIdForMatchesRouter() {
        ShardRouter router = new ShardRouter();
        router.configureHashSharding(16);
        MultiRaftCoordinator coordinator = new MultiRaftCoordinator(NodeId.of("n1"), router);

        for (String key : List.of("foo", "bar", "user:42")) {
            assertThat(coordinator.shardIdFor(key)).isEqualTo(router.shardFor(key));
        }
    }
}
