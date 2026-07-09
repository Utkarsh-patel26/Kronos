package io.kronos.server.sharding;

import io.kronos.common.log.KronosLogger;
import io.kronos.common.model.NodeId;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * Shard routing for multi-raft (Items 45, 118, 119).
 *
 * <p>Supports two sharding modes:</p>
 * <ul>
 *   <li><b>Hash sharding</b> (Item 45): the keyspace is partitioned into N virtual buckets
 *       by hashing the key. Simple but kills range scans.</li>
 *   <li><b>Range sharding</b> (Item 119): the keyspace is divided by key ranges; each shard
 *       owns {@code [startKey, endKey)}. Enables range scans within a shard.</li>
 * </ul>
 *
 * <p>Shard metadata is replicated through the system shard (shard 0), ensuring all nodes
 * agree on the keyspace partition map.</p>
 *
 * <h3>Leader balancing (Item 118)</h3>
 * When a node has been leader of more than its fair share of shards (more than
 * {@code totalShards / clusterSize}), it signals liveness to bias future elections
 * away from itself by setting its election timeout to a shorter value so peers win first.
 */
public final class ShardRouter {

    private static final KronosLogger log = KronosLogger.forClass(ShardRouter.class);

    /** Total number of shards in hash mode. */
    public static final int DEFAULT_SHARD_COUNT =
        Integer.parseInt(System.getProperty("kronos.shard.count", "16"));

    // -----------------------------------------------------------------------
    // State (replicated via shard-0 state machine)
    // -----------------------------------------------------------------------

    private volatile ShardingMode mode = ShardingMode.HASH;
    private volatile int shardCount = DEFAULT_SHARD_COUNT;

    /** Range-mode boundaries: startKey → shard ID. Sorted so we can do floor lookup. */
    private final ConcurrentNavigableMap<String, Integer> rangeBoundaries = new ConcurrentSkipListMap<>();

    /** shardId → shard descriptor (current group membership + leader). */
    private final ConcurrentMap<Integer, ShardDescriptor> shardDescriptors = new ConcurrentHashMap<>();

    /**
     * Maps a key to its shard ID.
     * Thread-safe — reads volatile {@link #mode} and {@link #shardCount}.
     */
    public int shardFor(String key) {
        return switch (mode) {
            case HASH -> hashShard(key);
            case RANGE -> rangeShard(key);
        };
    }

    /** Returns the current sharding mode. */
    public ShardingMode getMode() { return mode; }

    /** Returns the total number of shards. */
    public int getShardCount() { return shardCount; }

    /**
     * Returns the shard descriptor for a given shard ID, or null if unknown.
     * Thread-safe.
     */
    public ShardDescriptor descriptorFor(int shardId) {
        return shardDescriptors.get(shardId);
    }

    /**
     * Returns all registered shard descriptors.
     * Thread-safe.
     */
    public Collection<ShardDescriptor> allShards() {
        return Collections.unmodifiableCollection(shardDescriptors.values());
    }

    // -----------------------------------------------------------------------
    // Mutators — called on the Raft apply thread for shard-0 commands
    // -----------------------------------------------------------------------

    /** Switches to hash sharding with the given shard count. */
    public void configureHashSharding(int count) {
        this.shardCount = count;
        this.mode = ShardingMode.HASH;
        rangeBoundaries.clear();
        log.info("configured hash sharding with %d shards", count);
    }

    /** Switches to range sharding, importing the given boundaries. */
    public void configureRangeSharding(List<RangeBoundary> boundaries) {
        this.mode = ShardingMode.RANGE;
        rangeBoundaries.clear();
        for (RangeBoundary b : boundaries) {
            rangeBoundaries.put(b.startKey(), b.shardId());
        }
        this.shardCount = boundaries.size();
        log.info("configured range sharding with %d shards", boundaries.size());
    }

    /** Updates or creates a shard descriptor. */
    public void updateShard(ShardDescriptor descriptor) {
        shardDescriptors.put(descriptor.shardId(), descriptor);
        log.info("shard %d updated: members=%s leader=%s",
            descriptor.shardId(), descriptor.members(), descriptor.leaderId());
    }

    /** Removes a shard descriptor (shard decommissioned). */
    public void removeShard(int shardId) {
        shardDescriptors.remove(shardId);
    }

    /**
     * Splits a range shard at {@code splitKey}: the shard owning [start, end) becomes
     * [start, splitKey) (same shard ID) and [splitKey, end) is assigned to {@code newShardId}.
     */
    public void splitShard(int existingShardId, String splitKey, int newShardId) {
        // Find the existing range entry
        Map.Entry<String, Integer> entry = null;
        for (Map.Entry<String, Integer> e : rangeBoundaries.entrySet()) {
            if (e.getValue() == existingShardId) { entry = e; break; }
        }
        if (entry == null) {
            log.warn("split request for unknown shard %d", existingShardId);
            return;
        }
        // Insert boundary for new shard at splitKey
        rangeBoundaries.put(splitKey, newShardId);
        shardCount++;
        log.info("split shard %d at '%s' → new shard %d", existingShardId, splitKey, newShardId);
    }

    /**
     * Merges two adjacent range shards: {@code shardToMerge} is absorbed into
     * {@code survivingShardId}. Removes the surviving shard's upper boundary (now
     * extended to cover shardToMerge's range).
     */
    public void mergeShards(int survivingShardId, int shardToMerge) {
        // Remove the start-key boundary of the shard being merged
        rangeBoundaries.entrySet().removeIf(e -> e.getValue() == shardToMerge);
        shardDescriptors.remove(shardToMerge);
        shardCount = Math.max(1, shardCount - 1);
        log.info("merged shard %d into %d", shardToMerge, survivingShardId);
    }

    // -----------------------------------------------------------------------
    // Leader balancing (Item 118)
    // -----------------------------------------------------------------------

    /**
     * Computes whether this node is over-leading (leading more than its fair share of shards).
     *
     * @param myNodeId      this node's ID
     * @param clusterSize   total number of nodes in the cluster
     * @return true if this node should yield leadership of some shards
     */
    public boolean isOverLeading(NodeId myNodeId, int clusterSize) {
        if (clusterSize <= 0) {
            return false;
        }
        long ledByMe = shardDescriptors.values().stream()
            .filter(d -> myNodeId.equals(d.leaderId()))
            .count();
        double fairShare = (double) shardCount / clusterSize;
        boolean over = ledByMe > Math.ceil(fairShare);
        if (over) {
            log.debug("node %s leads %d/%d shards (fair=%.1f) — over-leading",
                myNodeId, ledByMe, shardCount, fairShare);
        }
        return over;
    }

    /**
     * Returns the suggested election timeout bias for this node.
     * If over-leading, returns a longer timeout (so peers win elections first).
     * Otherwise returns 0 (use default timeout).
     *
     * @param defaultMin  default minimum election timeout in ms
     * @param myNodeId    this node's ID
     * @param clusterSize total cluster size
     */
    public long electionBiasMs(long defaultMin, NodeId myNodeId, int clusterSize) {
        if (isOverLeading(myNodeId, clusterSize)) {
            return defaultMin + 150; // add 150 ms to bias toward others winning
        }
        return 0;
    }

    // -----------------------------------------------------------------------
    // Private helpers
    // -----------------------------------------------------------------------

    private int hashShard(String key) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(key.getBytes(StandardCharsets.UTF_8));
            // Use first 4 bytes as a positive int, mod shard count
            int h = ((hash[0] & 0xFF) << 24) | ((hash[1] & 0xFF) << 16) |
                    ((hash[2] & 0xFF) << 8)  |  (hash[3] & 0xFF);
            return Math.abs(h) % shardCount;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }

    private int rangeShard(String key) {
        if (rangeBoundaries.isEmpty()) {
            return 0;
        }
        // Floor entry: the shard whose startKey is ≤ this key
        Map.Entry<String, Integer> entry = rangeBoundaries.floorEntry(key);
        return entry != null ? entry.getValue() : 0;
    }

    /** Sharding mode. */
    public enum ShardingMode {
        /** Keyspace partitioned by SHA-256 hash of key modulo shard count. */
        HASH,
        /** Keyspace partitioned by explicit key range boundaries. */
        RANGE
    }

    /** Describes a shard with an ID and the set of nodes in its Raft group. */
    public record ShardDescriptor(int shardId, List<NodeId> members, NodeId leaderId) {}

    /** A range shard boundary: the shard owns [startKey, endKey). */
    public record RangeBoundary(int shardId, String startKey, String endKey) {}
}
