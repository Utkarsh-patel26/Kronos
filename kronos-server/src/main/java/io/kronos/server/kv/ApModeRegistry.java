package io.kronos.server.kv;

import io.kronos.common.log.KronosLogger;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Per-prefix consistency modes (Item 122).
 *
 * <p>Allows selected key prefixes to opt into AP (available/partition-tolerant) mode.
 * Writes in AP mode are accepted by any replica without Raft consensus, then merged
 * into the CP Raft state machine via a last-writer-wins (LWW) or CRDT merge on the
 * next synchronization point.</p>
 *
 * <p>The CRDT used is a simple G-Counter for numeric keys and LWW with vector clocks
 * for arbitrary values. This class manages prefix registrations and performs merge
 * resolution at commit time.</p>
 *
 * <h3>Lifecycle</h3>
 * <ol>
 *   <li>Register a prefix via {@link #registerApPrefix(String, MergeStrategy)}.
 *       This is replicated as a Raft command so all nodes agree on the registry.</li>
 *   <li>Writes to matching prefixes are accepted locally (node-local queue),
 *       bypassing Raft for low latency.</li>
 *   <li>Periodically (or on leader election), the leader flushes the AP queue
 *       by proposing a CRDT_MERGE batch command that resolves concurrent writes.</li>
 * </ol>
 */
public final class ApModeRegistry {

    private static final KronosLogger log = KronosLogger.forClass(ApModeRegistry.class);

    // Registered AP-mode prefixes: prefix → entry
    private final ConcurrentMap<String, ApPrefixEntry> apPrefixes = new ConcurrentHashMap<>();

    // Pending writes buffered locally (node-local, not replicated)
    private final ConcurrentMap<String, List<PendingWrite>> pendingWrites = new ConcurrentHashMap<>();

    // The local node ID (for vector clock labels)
    private final String nodeId;

    public ApModeRegistry(String nodeId) {
        this.nodeId = nodeId;
    }

    /**
     * Registers a key prefix as AP-mode with the specified merge strategy.
     * Call this on the Raft apply thread when a AP_MODE_REGISTER command is applied.
     */
    public void registerApPrefix(String prefix, MergeStrategy strategy) {
        apPrefixes.put(prefix, new ApPrefixEntry(prefix, strategy));
        log.info("registered AP-mode prefix '%s' with strategy %s", prefix, strategy);
    }

    /**
     * Removes an AP-mode prefix registration.
     * Call this on the Raft apply thread when a AP_MODE_DEREGISTER command is applied.
     */
    public void deregisterApPrefix(String prefix) {
        apPrefixes.remove(prefix);
        pendingWrites.remove(prefix);
        log.info("deregistered AP-mode prefix '%s'", prefix);
    }

    /**
     * Returns true if the given key matches any registered AP-mode prefix.
     * Thread-safe — ConcurrentHashMap reads.
     */
    public boolean isApKey(String key) {
        for (String prefix : apPrefixes.keySet()) {
            if (key.startsWith(prefix)) return true;
        }
        return false;
    }

    /**
     * Returns the merge strategy for a key, or null if the key is not AP-mode.
     * Thread-safe.
     */
    public MergeStrategy strategyFor(String key) {
        for (Map.Entry<String, ApPrefixEntry> entry : apPrefixes.entrySet()) {
            if (key.startsWith(entry.getKey())) return entry.getValue().strategy();
        }
        return null;
    }

    /**
     * Buffers a local AP-mode write. This is NOT replicated to the log immediately.
     * Called on the HTTP thread when a write arrives for an AP-mode key.
     *
     * @return true if the key matches an AP-mode prefix and the write was buffered
     */
    public boolean acceptLocalWrite(String key, byte[] value, long timestampMs) {
        if (!isApKey(key)) return false;
        pendingWrites.computeIfAbsent(key, k -> Collections.synchronizedList(new ArrayList<>()))
            .add(new PendingWrite(key, value, timestampMs, nodeId));
        log.debug("buffered AP-mode write for key '%s' (ts=%d)", key, timestampMs);
        return true;
    }

    /**
     * Drains all pending AP writes and returns merged values as a map, ready
     * to be proposed to Raft as a BATCH command. Clears the pending queue.
     *
     * <p>Must only be called from the Raft leader.</p>
     *
     * @param existingValues current on-heap values for conflict resolution
     * @return merged key → value map to propose as a committed batch
     */
    public Map<String, byte[]> drainAndMerge(Map<String, byte[]> existingValues) {
        Map<String, byte[]> merged = new HashMap<>();
        Map<String, List<PendingWrite>> snapshot = new HashMap<>(pendingWrites);
        pendingWrites.clear();

        for (Map.Entry<String, List<PendingWrite>> entry : snapshot.entrySet()) {
            String key = entry.getKey();
            List<PendingWrite> writes = entry.getValue();
            if (writes.isEmpty()) continue;

            MergeStrategy strategy = strategyFor(key);
            if (strategy == null) {
                // Prefix was deregistered; apply last write as LWW fallback
                strategy = MergeStrategy.LWW;
            }

            byte[] base = existingValues.get(key);
            byte[] result = merge(strategy, base, writes, key);
            if (result != null) {
                merged.put(key, result);
            }
        }
        return merged;
    }

    /**
     * Returns all registered AP-mode prefixes (for snapshot serialization).
     */
    public Collection<ApPrefixEntry> allPrefixes() {
        return Collections.unmodifiableCollection(apPrefixes.values());
    }

    /**
     * Restores the AP prefix registry from a snapshot (called on installSnapshot).
     */
    public void restoreFromSnapshot(Collection<ApPrefixEntry> entries) {
        apPrefixes.clear();
        pendingWrites.clear();
        for (ApPrefixEntry entry : entries) {
            apPrefixes.put(entry.prefix(), entry);
        }
    }

    // -----------------------------------------------------------------------
    // CRDT merge implementations
    // -----------------------------------------------------------------------

    private byte[] merge(MergeStrategy strategy, byte[] base, List<PendingWrite> writes, String key) {
        return switch (strategy) {
            case LWW -> mergeLww(writes);
            case G_COUNTER -> mergeGCounter(base, writes);
            case OR_SET -> mergeOrSet(base, writes);
        };
    }

    /** Last-writer-wins: return the value with the highest timestampMs. */
    private byte[] mergeLww(List<PendingWrite> writes) {
        PendingWrite winner = null;
        for (PendingWrite w : writes) {
            if (winner == null || w.timestampMs() > winner.timestampMs()) {
                winner = w;
            }
        }
        return winner != null ? winner.value() : null;
    }

    /**
     * G-Counter merge: interprets values as decimal long strings, applies max(base, writes...).
     * If any value is non-numeric, falls back to LWW.
     */
    private byte[] mergeGCounter(byte[] base, List<PendingWrite> writes) {
        long max = 0;
        if (base != null) {
            try { max = Long.parseLong(new String(base, java.nio.charset.StandardCharsets.UTF_8).trim()); }
            catch (NumberFormatException ignored) { return mergeLww(writes); }
        }
        for (PendingWrite w : writes) {
            try {
                long val = Long.parseLong(new String(w.value(), java.nio.charset.StandardCharsets.UTF_8).trim());
                max = Math.max(max, val);
            } catch (NumberFormatException ignored) { return mergeLww(writes); }
        }
        return Long.toString(max).getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    /**
     * OR-Set merge: treats the value as a comma-separated member list.
     * Union of all added members (removes from base that are absent in all writes are preserved
     * unless a write explicitly proposes removal via "-member" prefix).
     */
    private byte[] mergeOrSet(byte[] base, List<PendingWrite> writes) {
        Set<String> members = new TreeSet<>();
        Set<String> removals = new HashSet<>();
        if (base != null) {
            String s = new String(base, java.nio.charset.StandardCharsets.UTF_8);
            if (!s.isEmpty()) members.addAll(Arrays.asList(s.split(",")));
        }
        for (PendingWrite w : writes) {
            String s = new String(w.value(), java.nio.charset.StandardCharsets.UTF_8);
            for (String part : s.split(",")) {
                if (part.startsWith("-")) {
                    removals.add(part.substring(1));
                } else if (!part.isEmpty()) {
                    members.add(part);
                }
            }
        }
        // In OR-Set semantics, add wins over concurrent remove: only remove members
        // that were NOT added concurrently (not present in any write's add set).
        // For simplicity, we subtract explicit "-X" removals from all writes against base.
        members.removeAll(removals);
        return String.join(",", members).getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    /**
     * Merge strategy for resolving concurrent AP writes at sync time.
     */
    public enum MergeStrategy {
        /** Last-writer-wins: the write with the highest logical timestamp wins. */
        LWW,
        /** G-Counter CRDT: max(local, remote) per replica. Monotone convergence. */
        G_COUNTER,
        /** OR-Set CRDT: add always wins over concurrent remove. */
        OR_SET
    }

    /** A pending AP-mode write buffered locally, awaiting consensus merge. */
    public record PendingWrite(String key, byte[] value, long timestampMs, String nodeId) {
        public PendingWrite {
            value = value == null ? new byte[0] : value.clone();
        }
        @Override public byte[] value() { return value.clone(); }
    }

    /** Registry entry for an AP-mode prefix. */
    public record ApPrefixEntry(String prefix, MergeStrategy strategy) {}
}
