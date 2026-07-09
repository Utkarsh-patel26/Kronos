package io.kronos.server.sharding;

import io.kronos.common.log.KronosLogger;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.kv.KvStateMachine;

import java.util.*;
import java.util.concurrent.*;

/**
 * Multi-raft coordinator managing multiple Raft groups (shards) — Item 45.
 *
 * <p>Each shard is an independent Raft group with its own {@link RaftNode} and
 * {@link KvStateMachine}. All shard RaftNodes share the same NioServer and raft-thread pool,
 * multiplexed via the group-id field in the frame protocol. Shard 0 is the "system shard"
 * that stores the shard routing table itself, ensuring all nodes agree on partitioning.</p>
 *
 * <h3>Routing</h3>
 * The HTTP routing layer consults the {@link ShardRouter} to determine which shard a key
 * belongs to, then delegates the operation to the appropriate {@link RaftNode}. If the local
 * node is not the leader for that shard, the request is redirected (307) to the leader.
 *
 * <h3>Live migration (Item 120)</h3>
 * Migration proceeds in three phases:
 * <ol>
 *   <li><b>Add learners</b>: the new shard's nodes join as learners and catch up.</li>
 *   <li><b>Transfer leadership</b>: the old leader steps down after learners are in sync.</li>
 *   <li><b>Retire old nodes</b>: the old nodes leave the group via joint consensus.</li>
 * </ol>
 * The {@link ShardMigrationManager} handles the orchestration.
 */
public final class MultiRaftCoordinator {

    private static final KronosLogger log = KronosLogger.forClass(MultiRaftCoordinator.class);

    /** The "system shard" ID — always shard 0. Stores shard routing metadata. */
    public static final int SYSTEM_SHARD_ID = 0;

    /** shardId → RaftNode for that shard. */
    private final ConcurrentMap<Integer, RaftNode> raftNodes = new ConcurrentHashMap<>();

    /** shardId → KvStateMachine for that shard. */
    private final ConcurrentMap<Integer, KvStateMachine> stateMachines = new ConcurrentHashMap<>();

    /** The shard routing logic. */
    private final ShardRouter router;

    /** Migration coordinator. */
    private final ShardMigrationManager migrationManager;

    private final NodeId myNodeId;

    public MultiRaftCoordinator(NodeId myNodeId, ShardRouter router) {
        this.myNodeId = myNodeId;
        this.router = router;
        this.migrationManager = new ShardMigrationManager(this, router);
    }

    /**
     * Registers a shard's Raft node and state machine.
     * Called during bootstrap for each shard this node participates in.
     */
    public void registerShard(int shardId, RaftNode raftNode, KvStateMachine sm) {
        raftNodes.put(shardId, raftNode);
        stateMachines.put(shardId, sm);
        log.info("registered shard %d on node %s", shardId, myNodeId);
    }

    /**
     * Removes a shard registration (when a shard is decommissioned or migrated away).
     */
    public void deregisterShard(int shardId) {
        raftNodes.remove(shardId);
        stateMachines.remove(shardId);
        log.info("deregistered shard %d on node %s", shardId, myNodeId);
    }

    /**
     * Routes a key to the correct RaftNode for write operations.
     *
     * @param key the KV key to write
     * @return the RaftNode for the key's shard, or null if this node does not hold that shard
     */
    public RaftNode raftForKey(String key) {
        int shardId = router.shardFor(key);
        return raftNodes.get(shardId);
    }

    /**
     * Routes a key to the correct KvStateMachine for read operations.
     *
     * @param key the KV key to read
     * @return the state machine for the key's shard, or null if this node does not hold that shard
     */
    public KvStateMachine smForKey(String key) {
        int shardId = router.shardFor(key);
        return stateMachines.get(shardId);
    }

    /**
     * Returns the RaftNode for the system shard (shard 0).
     */
    public RaftNode systemShardRaft() {
        return raftNodes.get(SYSTEM_SHARD_ID);
    }

    /**
     * Returns the state machine for the system shard (shard 0).
     */
    public KvStateMachine systemShardSm() {
        return stateMachines.get(SYSTEM_SHARD_ID);
    }

    /**
     * Returns the RaftNode for a specific shard ID.
     */
    public RaftNode raftForShard(int shardId) {
        return raftNodes.get(shardId);
    }

    /**
     * Returns the KvStateMachine for a specific shard ID.
     */
    public KvStateMachine smForShard(int shardId) {
        return stateMachines.get(shardId);
    }

    /**
     * Returns all shard IDs this node participates in.
     */
    public Set<Integer> localShardIds() {
        return Collections.unmodifiableSet(raftNodes.keySet());
    }

    /**
     * Returns the shard ID for a given key.
     */
    public int shardIdFor(String key) {
        return router.shardFor(key);
    }

    /**
     * Returns the router.
     */
    public ShardRouter getRouter() {
        return router;
    }

    /**
     * Returns the migration manager.
     */
    public ShardMigrationManager getMigrationManager() {
        return migrationManager;
    }

    /**
     * Returns the node ID.
     */
    public NodeId getNodeId() {
        return myNodeId;
    }

    /**
     * Checks whether the election timeout bias for leader balancing should be applied
     * to any locally-leading shard. Returns the bias in ms, or 0 if no bias needed.
     */
    public long computeElectionBias(long defaultMinMs) {
        int clusterSize = 0;
        RaftNode systemRaft = systemShardRaft();
        if (systemRaft != null) {
            // approximate cluster size from system shard peer list
            clusterSize = systemRaft.peers().size() + 1; // +1 for self
        }
        return router.electionBiasMs(defaultMinMs, myNodeId, clusterSize);
    }
}
