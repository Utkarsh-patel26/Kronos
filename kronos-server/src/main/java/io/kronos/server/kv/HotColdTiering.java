package io.kronos.server.kv;

import io.kronos.common.log.KronosLogger;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Hot/cold tiering for the KV state machine (Item 128).
 *
 * <p>Hot keys are kept on-heap in the main {@link KvStateMachine} store (the ConcurrentSkipListMap).
 * Cold keys have their values evicted from the on-heap store and stored in the
 * {@link io.kronos.storage.values.DiskBackedValueStore}-compatible interface. This class
 * manages which keys are "hot" based on a configurable LFU/LRU access tracking mechanism.</p>
 *
 * <p>This class is NOT thread-safe internally — all mutation methods must be called
 * from the Raft apply thread. {@link #isHot} and {@link #getAccessCount} may be called
 * from any thread.</p>
 *
 * <h3>Tiering semantics</h3>
 * <ul>
 *   <li>A key starts hot when first written.</li>
 *   <li>Every access (read or write) bumps its access count.</li>
 *   <li>When the hot-key count exceeds {@code maxHotKeys}, the coldest keys
 *       (lowest access count) are demoted to the cold tier — their values are stored
 *       on disk and their on-heap entry is replaced with a {@link #COLD_SENTINEL}.</li>
 *   <li>When a cold key is accessed, its value is promoted back to hot.</li>
 * </ul>
 */
public final class HotColdTiering {

    private static final KronosLogger log = KronosLogger.forClass(HotColdTiering.class);

    /**
     * Sentinel stored in the on-heap map when a key has been demoted to the cold tier.
     * The actual value lives in the disk-backed value store. Identity-compared only.
     */
    public static final byte[] COLD_SENTINEL = new byte[0];

    /** Default maximum number of hot keys before promotion triggers. */
    private static final int DEFAULT_MAX_HOT_KEYS =
        Integer.parseInt(System.getProperty("kronos.tiering.max.hot.keys", "100000"));

    /** Default access count decay: halved every this many accesses globally. */
    private static final int DECAY_INTERVAL =
        Integer.parseInt(System.getProperty("kronos.tiering.decay.interval", "10000"));

    /**
     * Access counts for all tracked keys. Thread-safe for reads; writes only on apply thread.
     * Eviction/demotion events clear entries for demoted keys.
     */
    private final ConcurrentMap<String, Long> accessCounts = new ConcurrentHashMap<>();

    /**
     * Approximation of the "hot" set size (count of keys not holding COLD_SENTINEL).
     * Incremented when a key first becomes hot or promoted; decremented when demoted.
     */
    private final AtomicLong hotCount = new AtomicLong();

    /** Interface for demoting/promoting values to/from the cold tier (disk). */
    private final ColdStorage coldStorage;

    /** Maximum number of hot keys before demotion kicks in. */
    private final int maxHotKeys;

    /** Global access counter used for decay scheduling. */
    private long globalAccessCount = 0;

    public HotColdTiering(ColdStorage coldStorage) {
        this(coldStorage, DEFAULT_MAX_HOT_KEYS);
    }

    public HotColdTiering(ColdStorage coldStorage, int maxHotKeys) {
        this.coldStorage = coldStorage;
        this.maxHotKeys = maxHotKeys;
    }

    /**
     * Returns true if the key is currently in the hot tier (on-heap).
     * Reads accessCounts which is a ConcurrentHashMap — safe from any thread.
     */
    public boolean isHot(String key) {
        return accessCounts.containsKey(key);
    }

    /**
     * Returns the access count for a key, or 0 if unknown.
     * Safe to call from any thread.
     */
    public long getAccessCount(String key) {
        Long c = accessCounts.get(key);
        return c == null ? 0L : c;
    }

    /**
     * Records an access (read or write) for {@code key}. Thread-safe (synchronized).
     *
     * @return true if the key should be promoted (was cold, now accessed)
     */
    public synchronized boolean recordAccess(String key) {
        boolean[] promoted = {false};
        accessCounts.compute(key, (k, count) -> {
            if (count == null) {
                promoted[0] = true; // first time we see this key
                return 1L;
            }
            return count + 1;
        });
        globalAccessCount++;
        if (globalAccessCount % DECAY_INTERVAL == 0) {
            decay();
        }
        return promoted[0];
    }

    /**
     * Called when a new key is written for the first time or a key is promoted from cold.
     * Increments the hot count; if it exceeds maxHotKeys, triggers eviction of the coldest key.
     * Thread-safe (synchronized).
     *
     * @return the key demoted to cold tier, or null if no demotion was needed
     */
    public synchronized String onKeyAdded(String key) {
        long count = hotCount.incrementAndGet();
        if (count > maxHotKeys) {
            return evictColdest(key);
        }
        return null;
    }

    /**
     * Called when a key is removed from the store (DELETE, soft-delete, etc.).
     * Decrements the hot count and removes access tracking. Thread-safe (synchronized).
     */
    public synchronized void onKeyRemoved(String key) {
        Long prev = accessCounts.remove(key);
        if (prev != null) {
            hotCount.decrementAndGet();
        }
        coldStorage.remove(key);
    }

    /**
     * Promotes a cold key to hot: reads its value from disk, removes the cold-tier entry.
     * Returns the disk value so the caller can restore it in the store and call onKeyAdded.
     * Thread-safe (synchronized).
     *
     * @return the promoted value, or null if not found in cold storage
     */
    public synchronized byte[] promote(String key) {
        byte[] value = coldStorage.get(key);
        if (value != null) {
            coldStorage.remove(key);
            accessCounts.put(key, 1L);
            log.debug("promoted key '%s' from cold to hot tier", key);
        }
        return value;
    }

    /**
     * Demotes a key to the cold tier. Stores the value on disk and replaces the in-memory
     * value with {@link #COLD_SENTINEL}. Returns COLD_SENTINEL so the caller can update the store.
     * Thread-safe (synchronized).
     *
     * @param key   the key to demote
     * @param value its current on-heap value
     * @return COLD_SENTINEL (the placeholder to store in the on-heap map)
     */
    public synchronized byte[] demote(String key, byte[] value) {
        coldStorage.put(key, value);
        accessCounts.remove(key);
        hotCount.decrementAndGet();
        log.debug("demoted key '%s' to cold tier", key);
        return COLD_SENTINEL;
    }

    /**
     * Returns true if {@code value} is the cold sentinel (identity comparison).
     */
    public static boolean isColdSentinel(byte[] value) {

        return value == COLD_SENTINEL;
    }

    // -----------------------------------------------------------------------
    // Private helpers
    // -----------------------------------------------------------------------

    /** Finds and demotes the key with the lowest access count, excluding the newly-added key. */
    private String evictColdest(String excludeKey) {
        String coldest = null;
        long minCount = Long.MAX_VALUE;
        for (Map.Entry<String, Long> entry : accessCounts.entrySet()) {
            if (!entry.getKey().equals(excludeKey) && entry.getValue() < minCount) {
                minCount = entry.getValue();
                coldest = entry.getKey();
            }
        }
        return coldest; // caller is responsible for calling demote(key, value) on the store entry
    }

    /**
     * Halves all access counts to prevent runaway growth of long-lived keys.
     * Called every DECAY_INTERVAL global accesses. Apply-thread only.
     */
    private void decay() {
        for (Map.Entry<String, Long> entry : accessCounts.entrySet()) {
            entry.setValue(entry.getValue() >>> 1); // arithmetic right shift = halve
        }
    }

    /** Callback interface for persisting/retrieving cold-tier values. */
    public interface ColdStorage {
        /** Persist {@code value} for {@code key} to the cold tier. */
        void put(String key, byte[] value);
        /** Retrieve the value for {@code key} from the cold tier. Null if absent. */
        byte[] get(String key);
        /** Remove the cold-tier entry for {@code key}. */
        void remove(String key);
    }
}
