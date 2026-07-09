package io.kronos.server.kv;

import io.kronos.common.log.KronosLogger;
import io.kronos.common.model.LogIndex;
import io.kronos.raft.core.SnapshotableStateMachine;
import io.kronos.server.json.JsonPatch;
import io.kronos.server.json.JsonPatchException;

import java.io.*;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * Key-value state machine applied to each committed Raft log entry.
 *
 * The store is a {@link ConcurrentHashMap} so HTTP-thread reads (GET) are safe
 * without holding the Raft lock.  Writes happen only from the Raft thread via
 * {@link #apply}.
 *
 * <p>Every effective mutation bumps a node-local <em>revision</em> counter and
 * records the new revision against the mutated key, which powers the long-poll
 * {@link #watch} API. Revisions are not replicated — they are a per-node
 * monotonic sequence, valid only against the node that issued them.
 */
public final class KvStateMachine implements SnapshotableStateMachine {

    private static final KronosLogger log = KronosLogger.forClass(KvStateMachine.class);

    /** Upper bound on ops in one batch command — a corrupt count cannot drive a huge loop. */
    private static final int MAX_BATCH_OPS = 10_000;

    /**
     * Counts committed entries that could not be decoded. A non-zero value indicates
     * state-machine divergence risk: the same entry applied on another node may have
     * succeeded, leaving replicas with different state at the same log index.
     * Exposed via /metrics as {@code kv_malformed_commands_total}.
     */
    private final AtomicLong malformedCommandCount = new AtomicLong();

    // Volatile so installSnapshot can publish a fully-built replacement map in one
    // atomic reference swap: HTTP-thread readers always see either the complete old
    // or complete new store, never a half-installed one. A skip-list map keeps keys
    // sorted so prefix listings are range scans instead of full copy-and-sort.
    private volatile ConcurrentNavigableMap<String, byte[]> store = new ConcurrentSkipListMap<>();

    /**
     * Per-key expiry times in epoch-milliseconds (item 34 — TTL_PUT). Mutated only
     * on the Raft apply thread; read from any thread for lazy expiry in {@link #get}.
     * A ConcurrentSkipListMap lets us scan for the earliest-expiring keys efficiently.
     */
    private volatile ConcurrentNavigableMap<String, Long> keyExpiry = new ConcurrentSkipListMap<>();

    // -----------------------------------------------------------------------
    // Item 65 — per-key metadata
    // -----------------------------------------------------------------------

    /**
     * Applied log index when the key was first written. Cleared on DELETE.
     * Mutated only on the raft apply thread; read from HTTP threads via volatile store.
     */
    private final ConcurrentMap<String, Long> keyCreatedAt = new ConcurrentHashMap<>();

    /**
     * Monotonic write counter per key (starts at 1, incremented on each write,
     * cleared on DELETE). Mutated only on the raft apply thread.
     */
    private final ConcurrentMap<String, Long> keyVersion = new ConcurrentHashMap<>();

    // -----------------------------------------------------------------------
    // Item 151 — write-once keys
    // -----------------------------------------------------------------------

    /** Keys that were written via WRITE_ONCE_PUT and can never be overwritten or deleted. */
    private final Set<String> writeOnceKeys = ConcurrentHashMap.newKeySet();

    // -----------------------------------------------------------------------
    // Item 139 — JSON-typed keys
    // -----------------------------------------------------------------------

    /**
     * Keys that hold a JSON document (written via JSON_PUT). Added when JSON_PUT is
     * applied, removed on DELETE. Included in V6 snapshot section. Concurrent reads
     * from the HTTP thread via {@link #isJsonKey} are safe (ConcurrentHashMap backing).
     */
    private final Set<String> jsonKeys = ConcurrentHashMap.newKeySet();

    // -----------------------------------------------------------------------
    // Item 150 — key aliases
    // -----------------------------------------------------------------------

    /** alias → target; reading the alias returns the target's value if no direct value. */
    private final ConcurrentMap<String, String> aliases = new ConcurrentHashMap<>();

    // -----------------------------------------------------------------------
    // Item 56 — transparent value compression
    // -----------------------------------------------------------------------

    private static final boolean COMPRESSION_ENABLED =
        Boolean.parseBoolean(System.getProperty("kronos.compression.enabled", "false"));
    private static final int COMPRESS_THRESHOLD_BYTES =
        Integer.parseInt(System.getProperty("kronos.compression.threshold", "4096"));
    /** Magic first byte marking a gzip-compressed stored value. */
    private static final byte COMPRESS_MAGIC = (byte) 0xC0;

    // -----------------------------------------------------------------------
    // Item 53 — incremental snapshot dirty tracking
    // -----------------------------------------------------------------------

    /** Keys modified since the last full snapshot. Cleared after each snapshot. */
    private final Set<String> dirtyKeys = ConcurrentHashMap.newKeySet();
    private volatile boolean lastSnapshotWasDelta;

    // -----------------------------------------------------------------------
    // Item 143 — ephemeral keys (session bindings)
    // -----------------------------------------------------------------------

    /** sessionId → set of keys bound to that session. */
    private final ConcurrentMap<String, Set<String>> sessionKeys = new ConcurrentHashMap<>();

    // -----------------------------------------------------------------------
    // Item 154 — global change listeners for CDC export
    // -----------------------------------------------------------------------

    /**
     * Global listeners notified on every KV mutation, in addition to per-key and
     * prefix watchers. Called on the Raft apply thread — listeners must be
     * non-blocking (e.g. offer to a {@link java.util.concurrent.BlockingQueue}).
     */
    private final CopyOnWriteArrayList<Consumer<WatchEvent>> globalListeners =
        new CopyOnWriteArrayList<>();

    /** Registers a global change listener. Thread-safe; may be called from any thread. */
    public void addGlobalListener(Consumer<WatchEvent> listener) {
        globalListeners.add(listener);
    }

    /** Removes a previously registered global change listener. Thread-safe. */
    public void removeGlobalListener(Consumer<WatchEvent> listener) {
        globalListeners.remove(listener);
    }

    // -----------------------------------------------------------------------
    // Item 144 — first-class client sessions
    // -----------------------------------------------------------------------

    /**
     * sessionId → ClientSession. Separate from the dedup {@link #sessions} table.
     * Written only on the raft apply thread; exposed via read-only accessors.
     * ConcurrentHashMap so HTTP-thread reads ({@link #getSession}, {@link #listSessions})
     * are safe without locking.
     */
    private final ConcurrentMap<String, ClientSession> clientSessions = new ConcurrentHashMap<>();

    // Watch support — node-local registration state. Revisions, however, are the
    // APPLIED RAFT LOG INDEX, identical on every replica, so a watch `rev` token
    // obtained from one node remains meaningful after failing over to another.
    private final AtomicLong revision = new AtomicLong();
    // Issue 250: the lowest revision clients can safely poll from. After a snapshot
    // install at index N, any watcher with afterRev < N may have missed intermediate
    // writes that were applied then compacted into the snapshot. We return 410 Gone
    // to those clients so they know to do a fresh read and restart their cursor.
    private volatile long minRevision = 0L;
    private final ConcurrentMap<String, Long> keyRevs = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Set<CompletableFuture<WatchEvent>>> watchers =
        new ConcurrentHashMap<>();
    // Counts currently-registered watcher futures across all keys. Capped so an
    // unauthenticated attacker cannot exhaust heap by registering watchers on
    // unlimited unique keys.
    private final java.util.concurrent.atomic.AtomicInteger watcherCount = new java.util.concurrent.atomic.AtomicInteger();
    /** Maximum simultaneous watcher registrations. */
    private static final int MAX_WATCHERS = 10_000;

    /**
     * Client request-dedup table (item 4): clientId → last applied seq + cached result.
     * Mutated only on the single raft apply thread (in {@link #applyDedup}), in log
     * order, so it is byte-identical on every replica and is included in snapshots.
     * Bounded by {@value #MAX_SESSIONS} with deterministic insertion-order eviction —
     * the eldest-recorded client is dropped first, identically on all replicas. Proper
     * session lifecycle/expiry is item 144; this bound keeps the table from growing
     * unbounded under one-shot Idempotency-Key usage.
     */
    private static final int MAX_SESSIONS = 100_000;
    private final LinkedHashMap<String, Session> sessions =
        new LinkedHashMap<>(16, 0.75f, false) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Session> eldest) {
                return size() > MAX_SESSIONS;
            }
        };

    /** Number of tracked client dedup sessions (testing/metrics). */
    public int sessionCount() { return sessions.size(); }

    // -----------------------------------------------------------------------
    // Item 153 — lightweight pub/sub topics
    // -----------------------------------------------------------------------

    private final ConcurrentMap<String, CopyOnWriteArrayList<BlockingQueue<PublishEvent>>>
        topicSubscribers = new ConcurrentHashMap<>();

    public void addTopicSubscriber(String topicName, BlockingQueue<PublishEvent> queue) {
        topicSubscribers.computeIfAbsent(topicName, k -> new CopyOnWriteArrayList<>()).add(queue);
    }

    public void removeTopicSubscriber(String topicName, BlockingQueue<PublishEvent> queue) {
        CopyOnWriteArrayList<BlockingQueue<PublishEvent>> subs = topicSubscribers.get(topicName);
        if (subs != null) subs.remove(queue);
    }

    // -----------------------------------------------------------------------
    // Item 138 — secondary indexes
    // -----------------------------------------------------------------------

    private final ConcurrentMap<String, IndexDefinition> indexDefs = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, ConcurrentMap<String, Set<String>>> indexData =
        new ConcurrentHashMap<>();
    private final ConcurrentMap<String, ConcurrentMap<String, String>> indexedKeyFields =
        new ConcurrentHashMap<>();

    // -----------------------------------------------------------------------
    // Item 131 — content-addressable blob dedup
    // -----------------------------------------------------------------------

    /**
     * Sentinel prefix marking a stored value that is a reference into the blob store
     * rather than a literal value. The bytes after the sentinel are the SHA-256 hex
     * digest used as the key in {@link #blobs}.
     */
    static final String BLOB_SENTINEL = "__blob__:";
    private static final byte[] BLOB_SENTINEL_BYTES =
        BLOB_SENTINEL.getBytes(java.nio.charset.StandardCharsets.UTF_8);

    /**
     * Values at or above this byte count are deduplicated via the blob store.
     * Below-threshold values are stored directly (no sentinel prefix).
     * Configurable via system property {@code kronos.blob.threshold} (default 256).
     */
    private static final int BLOB_THRESHOLD =
        Integer.parseInt(System.getProperty("kronos.blob.threshold", "256"));

    /**
     * hash-hex → blob bytes. The hash is the SHA-256 hex digest of the original value.
     * Written only on the raft apply thread; read-safely from HTTP threads via
     * {@link ConcurrentHashMap}'s concurrent read guarantees.
     */
    private final ConcurrentMap<String, byte[]>  blobs    = new ConcurrentHashMap<>();

    /**
     * hash-hex → reference count. Tracks how many store keys currently reference each
     * blob. Written only on the raft apply thread. When the count reaches zero the
     * blob is evicted from both {@link #blobs} and this map.
     */
    private final ConcurrentMap<String, Integer> blobRefs = new ConcurrentHashMap<>();

    // -----------------------------------------------------------------------
    // Item 50 — per-key mutation history
    // -----------------------------------------------------------------------

    private static final int MAX_HISTORY_PER_KEY = 100;

    /**
     * Per-key ring of the last {@value #MAX_HISTORY_PER_KEY} mutations.
     * Written on the raft apply thread (copy-on-write), read from HTTP threads.
     * Cleared on snapshot restore — history is best-effort.
     */
    private final ConcurrentHashMap<String, List<HistoryEntry>> keyHistory =
        new ConcurrentHashMap<>();

    // -----------------------------------------------------------------------
    // Item 48 — MVCC per-key version history
    // -----------------------------------------------------------------------

    /**
     * Per-key MVCC version history: logIndex → value bytes (null = tombstone/deletion).
     * NavigableMap allows floor-entry lookup so "value at revision N" finds the latest
     * mutation at or before N. Written on the raft apply thread; read from HTTP threads
     * via ConcurrentHashMap's visibility guarantees (inner ConcurrentSkipListMap is
     * fully thread-safe for concurrent reads and the single-writer apply thread).
     *
     * Bounded per key by {@link #MAX_MVCC_VERSIONS}: oldest entries are evicted when the
     * limit is exceeded so a high-churn key cannot consume unbounded memory.
     */
    private final ConcurrentHashMap<String, ConcurrentSkipListMap<Long, byte[]>> mvccHistory =
        new ConcurrentHashMap<>();

    /**
     * The minimum log index that MVCC history can answer. After a snapshot install this
     * is set to the snapshot's applied index; queries with {@code logIndex < mvccMinRevision}
     * return 410 Gone (history compacted). Zero means "all history since process start".
     */
    private volatile long mvccMinRevision = 0L;

    /**
     * Max stored versions per key (oldest evicted). Configurable via system property
     * {@code kronos.mvcc.max.versions} (default 50).
     */
    private static final int MAX_MVCC_VERSIONS =
        Integer.parseInt(System.getProperty("kronos.mvcc.max.versions", "50"));

    /**
     * Tombstone sentinel stored in {@link #mvccHistory} to represent a deletion.
     * ConcurrentSkipListMap prohibits null values, so we use this zero-length marker.
     * Distinguished from an actual empty value at the API boundary via identity comparison.
     */
    private static final byte[] MVCC_TOMBSTONE = new byte[0];

    // -----------------------------------------------------------------------
    // Item 122 — per-prefix AP-mode consistency
    // -----------------------------------------------------------------------

    /**
     * Registry of AP-mode prefixes. Written only on the Raft apply thread (via
     * {@link CommandEncoder#AP_MODE_REGISTER} / {@link CommandEncoder#AP_MODE_DEREGISTER}
     * commands); reads are thread-safe via the ConcurrentHashMap backing.
     */
    private final ApModeRegistry apModeRegistry = new ApModeRegistry("unknown");

    /** Node ID for the AP-mode registry (node-local, used for CRDT vector clock labels). */
    private volatile String apModeNodeId = "unknown";

    /**
     * Initialises the AP-mode registry with this node's ID. Called at startup by
     * {@link io.kronos.server.NodeBootstrap}.
     */
    public void setApModeNodeId(String nodeId) {
        this.apModeNodeId = nodeId;
    }

    /**
     * Returns the AP-mode registry for read-only inspection (e.g. metrics, HTTP handler).
     */
    public ApModeRegistry getApModeRegistry() { return apModeRegistry; }

    // -----------------------------------------------------------------------
    // Item 128 — hot/cold tiering
    // -----------------------------------------------------------------------

    /**
     * Hot/cold tiering manager. When enabled (non-null), keys whose access count
     * falls below a threshold are demoted from the on-heap store to an in-process
     * disk-backed store, and promoted back on the next access.
     *
     * <p>Set via {@link #enableHotColdTiering(HotColdTiering)} at startup.
     * When null (default), all keys remain on-heap (existing behaviour).</p>
     */
    private volatile HotColdTiering tiering = null;

    /**
     * Enables hot/cold tiering. Call from {@link io.kronos.server.NodeBootstrap}
     * after constructing the state machine.
     */
    public void enableHotColdTiering(HotColdTiering tiering) {
        this.tiering = tiering;
    }

    /**
     * Returns the hot/cold tiering manager, or null if tiering is disabled.
     */
    public HotColdTiering getTiering() { return tiering; }

    /**
     * Resolves a stored value through the tiering layer: if the stored byte[] is the
     * {@link HotColdTiering#COLD_SENTINEL}, the actual value is fetched from cold storage
     * and promoted back to hot. Otherwise the value is returned as-is.
     *
     * <p>Thread-safe: the sentinel identity check is atomic; cold storage reads are safe
     * from any thread (the cold store is a thread-safe map/file).</p>
     *
     * @param key    the key (used to promote from cold)
     * @param stored the stored byte[] (may be COLD_SENTINEL)
     * @return the actual value, or null if not found
     */
    private byte[] resolveTiering(String key, byte[] stored) {
        HotColdTiering t = tiering;
        if (t == null || stored == null) return stored;
        if (!HotColdTiering.isColdSentinel(stored)) {
            t.recordAccess(key);
            return stored;
        }
        // Cold hit — promote
        byte[] value = t.promote(key);
        if (value != null) {
            store.put(key, value); // restore in-memory entry
            String evicted = t.onKeyAdded(key);
            if (evicted != null) {
                byte[] evictedVal = store.get(evicted);
                if (evictedVal != null && !HotColdTiering.isColdSentinel(evictedVal)) {
                    byte[] sentinel = t.demote(evicted, evictedVal);
                    store.put(evicted, sentinel);
                }
            }
        }
        return value;
    }

    private void recordHistory(String key, long rev, String op, byte[] value) {

        keyHistory.compute(key, (k, existing) -> {
            List<HistoryEntry> prev = existing != null ? existing : Collections.emptyList();
            int keep = Math.min(prev.size(), MAX_HISTORY_PER_KEY - 1);
            List<HistoryEntry> next = new ArrayList<>(keep + 1);
            if (keep > 0) {
                next.addAll(prev.subList(prev.size() - keep, prev.size()));
            }
            next.add(new HistoryEntry(rev, op, value));
            return Collections.unmodifiableList(next);
        });
    }

    /** Returns the last {@code limit} history entries for {@code key}, oldest first. */
    public List<HistoryEntry> getHistory(String key, int limit) {
        List<HistoryEntry> all = keyHistory.getOrDefault(key, Collections.emptyList());
        if (all.isEmpty() || limit <= 0) {
            return Collections.emptyList();
        }
        int from = Math.max(0, all.size() - limit);
        return all.subList(from, all.size());
    }

    /**
     * Records an MVCC version entry for {@code key} at {@code logIndex}.
     * {@code value} is null for a deletion (tombstone). Evicts the oldest entry when
     * the per-key cap is exceeded. Must be called only on the raft apply thread.
     */
    private void recordMvcc(String key, long logIndex, byte[] value) {
        mvccHistory.compute(key, (k, map) -> {
            ConcurrentSkipListMap<Long, byte[]> m = (map != null) ? map : new ConcurrentSkipListMap<>();
            m.put(logIndex, value == null ? MVCC_TOMBSTONE : value);
            while (m.size() > MAX_MVCC_VERSIONS) {
                m.pollFirstEntry(); // evict oldest
            }
            return m;
        });
    }

    /**
     * Records an MVCC version entry and fires watch/CDC notifications for an effective
     * key mutation. All mutation sites call this instead of {@link #notifyChange} directly;
     * {@link #notifyChangedWatchedKeys} continues to call {@link #notifyChange} so
     * snapshot-install notifications do not create spurious MVCC entries.
     */
    private void mutate(String key, byte[] value, boolean deleted, long rev) {
        recordMvcc(key, rev, deleted ? null : value);
        handleTieringWrite(key, deleted);
        notifyChange(key, value, deleted, rev);
    }

    private void handleTieringWrite(String key, boolean deleted) {
        HotColdTiering t = tiering;
        if (t == null) return;
        if (deleted) {
            t.onKeyRemoved(key);
        } else {
            if (t.isHot(key)) {
                t.recordAccess(key);
            } else {
                t.onKeyRemoved(key); // clean up cold storage if any
                String evicted = t.onKeyAdded(key);
                if (evicted != null) {
                    byte[] evictedVal = store.get(evicted);
                    if (evictedVal != null && !HotColdTiering.isColdSentinel(evictedVal)) {
                        byte[] sentinel = t.demote(evicted, evictedVal);
                        store.put(evicted, sentinel);
                    }
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Item 48 — MVCC public accessors
    // -----------------------------------------------------------------------

    /**
     * Returns the value of {@code key} at the given Raft log index, using a floor
     * lookup on the per-key MVCC history. Returns an empty {@link java.util.Optional}
     * when the key was absent or deleted at that revision. Falls back to the current
     * store value when no MVCC history exists for the key (snapshot-baseline semantics:
     * the key hasn't been mutated since the last snapshot install).
     */
    public java.util.Optional<byte[]> getAtRevision(String key, long logIndex) {
        ConcurrentSkipListMap<Long, byte[]> hist = mvccHistory.get(key);
        if (hist == null) {
            if (logIndex >= mvccMinRevision) {
                byte[] cur = get(key);
                return java.util.Optional.ofNullable(cur);
            }
            return java.util.Optional.empty();
        }
        Map.Entry<Long, byte[]> floor = hist.floorEntry(logIndex);
        if (floor == null) {
            if (logIndex >= mvccMinRevision) {
                byte[] cur = get(key);
                return java.util.Optional.ofNullable(cur);
            }
            return java.util.Optional.empty();
        }
        byte[] v = floor.getValue();
        if (v == MVCC_TOMBSTONE) return java.util.Optional.empty();
        return java.util.Optional.of(v);
    }

    /**
     * Returns true if the key has an explicit tombstone at or before {@code logIndex}
     * (meaning the key was deleted at that revision). Distinct from "key never existed".
     */
    public boolean isTombstoneAtRevision(String key, long logIndex) {
        ConcurrentSkipListMap<Long, byte[]> hist = mvccHistory.get(key);
        if (hist == null) {
            return false;
        }
        Map.Entry<Long, byte[]> floor = hist.floorEntry(logIndex);
        return floor != null && floor.getValue() == MVCC_TOMBSTONE;
    }

    /** Returns the minimum log index that MVCC history can answer queries for. */
    public long getMvccMinRevision() { return mvccMinRevision; }

    /**
     * Lists keys that existed (non-deleted) at the given log index, in sorted order.
     * Applies optional prefix filter and pagination.
     */
    public List<String> keysAtRevision(String prefix, String startAfter, int limit, long logIndex) {
        List<String> result = new ArrayList<>();
        ConcurrentNavigableMap<String, byte[]> view = store;
        if (prefix != null && !prefix.isEmpty()) {
            String end = prefix.substring(0, prefix.length() - 1)
                + (char)(prefix.charAt(prefix.length() - 1) + 1);
            view = store.subMap(prefix, true, end, false);
        }
        for (String key : view.keySet()) {
            if (key.startsWith(CHUNK_KEY_PREFIX)) {
                continue;
            }
            if (startAfter != null && !startAfter.isEmpty() && key.compareTo(startAfter) <= 0) {
                continue;
            }
            boolean exists;
            ConcurrentSkipListMap<Long, byte[]> hist = mvccHistory.get(key);
            if (hist == null) {
                exists = store.containsKey(key);
            } else {
                Map.Entry<Long, byte[]> floor = hist.floorEntry(logIndex);
                if (floor == null) {
                    exists = store.containsKey(key);
                } else {
                    exists = (floor.getValue() != MVCC_TOMBSTONE);
                }
            }
            if (exists) {
                result.add(key);
                if (result.size() >= limit) {
                    break;
                }
            }
        }
        return result;
    }

    @Override
    public void apply(LogIndex index, byte[] command) {
        applyWithResult(index, command);
    }

    /**
     * Applies the command and returns its result: {@link Boolean} for CAS (whether
     * the swap matched) and DELETE (whether the key existed), null otherwise.
     */
    @Override
    public Object applyWithResult(LogIndex index, byte[] command) {
        if (command == null || command.length == 0) {
            return null;
        }
        // Watch revisions track the applied log index (replica-consistent). This
        // advances even for a deduplicated (skipped) retry — the index was consumed.
        revision.updateAndGet(r -> Math.max(r, index.value()));
        long rev = index.value();
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(command));
            byte first = in.readByte();
            // Versioned command (Issue 242): [0xFF][version][actual type byte][...]
            // Only version 1 is defined; reject unknown future versions loudly rather
            // than silently no-op so the operator knows the node needs an upgrade.
            if (first == CommandEncoder.VERSIONED_HEADER) {
                byte version = in.readByte();
                if (version != CommandEncoder.CURRENT_VERSION) {
                    log.warn("unsupported command version %d at index %d — "
                        + "node may need upgrade; skipping entry to avoid divergence",
                        version & 0xFF, index.value());
                    malformedCommandCount.incrementAndGet();
                    return null;
                }
                first = in.readByte(); // the actual type byte follows the version
            }
            if (first == CommandEncoder.DEDUP) {
                return applyDedup(index, in, rev);
            }
            return dispatch(first, in, rev);
        } catch (IOException | RuntimeException e) {
            malformedCommandCount.incrementAndGet();
            log.warn("malformed command at index %d ignored: %s — replica state may diverge",
                index.value(), e.getMessage());
        }
        return null;
    }

    /**
     * Handles an idempotency-wrapped command (item 4). If {@code (clientId, seq)} was
     * already applied — a client retry after an HTTP timeout — the inner mutation is
     * <em>not</em> re-applied and the cached result is returned, so retrying a CAS or
     * batch is safe. Otherwise the inner command applies and its result is recorded.
     *
     * <p>Determinism: the dedup table is mutated only here, on the single raft apply
     * thread, in log order, so every replica's table is byte-identical at each index.
     */
    private Object applyDedup(LogIndex index, DataInputStream in, long rev) throws IOException {
        String clientId = in.readUTF();
        long   seq      = in.readLong();
        Session prior   = sessions.get(clientId);
        if (prior != null && seq <= prior.lastSeq()) {
            // Duplicate (retry) — return the cached result without re-applying.
            return prior.lastResult();
        }
        byte innerType = in.readByte();
        Object result  = dispatch(innerType, in, rev);
        // Record only a representable result (CAS/DELETE Boolean, else null) so the
        // entry can be serialized into snapshots deterministically.
        sessions.put(clientId, new Session(seq, result instanceof Boolean ? result : null));
        return result;
    }

    /** Decodes and applies one (already type-byte-read) KV command, returning its result. */
    private Object dispatch(byte type, DataInputStream in, long rev) throws IOException {
        switch (type) {
            case CommandEncoder.PUT -> {
                String key   = in.readUTF();
                byte[] value = readBlob(in);
                if (writeOnceKeys.contains(key)) {
                    return null; // write-once keys are immutable
                }
                aliases.remove(key); // direct PUT clears any alias
                boolean isNew = !store.containsKey(key);
                byte[] oldValue = store.get(key);
                store.put(key, value);
                maintainIndexes(key, oldValue, value);
                updateMetadata(key, rev, isNew, false);
                mutate(key, value, false, rev);
                recordHistory(key, rev, "put", value);
                return null;
            }
            case CommandEncoder.DELETE -> {
                String key  = in.readUTF();
                if (writeOnceKeys.contains(key)) {
                    return Boolean.FALSE; // write-once keys cannot be deleted
                }
                aliases.remove(key); // DELETE also removes any alias for this key
                removeFromIndexes(key);
                byte[] prev = store.remove(key);
                keyExpiry.remove(key); // clean up any TTL entry
                jsonKeys.remove(key); // item 139: JSON-typed status cleared on delete
                if (prev != null) {
                    clearMetadata(key);
                    mutate(key, null, true, rev);
                    // After notifying any watchers the key is gone. Remove its keyRevs
                    // entry so the map doesn't grow unbounded for churning key sets.
                    // A subsequent watch(key,0) starts fresh rather than getting a
                    // stale "deleted at rev N" — which is the right level-triggered
                    // semantics: the key simply doesn't exist.
                    keyRevs.remove(key);
                    recordHistory(key, rev, "delete", null);
                } else {
                    // Key never existed or was already deleted — prune stale keyRevs
                    // entry so the map doesn't grow unbounded for short-lived keys.
                    keyRevs.remove(key);
                }
                return prev != null;
            }
            case CommandEncoder.CAS -> {
                String key      = in.readUTF();
                byte[] expected = readBlob(in);
                byte[] newVal   = readBlob(in);
                if (writeOnceKeys.contains(key)) {
                    return Boolean.FALSE; // write-once keys cannot be CAS'd
                }
                boolean[] swapped = new boolean[1];
                boolean[] wasNew  = new boolean[1];
                store.compute(key, (k, current) -> {
                    // An EMPTY expected value means "key must be absent" — the only
                    // way to express create-if-absent through CAS. (A CAS against a
                    // present-but-empty value is therefore not expressible; values
                    // are normally non-empty.)
                    boolean match = expected.length == 0
                        ? current == null
                        : Arrays.equals(current, expected);
                    if (match) {
                        swapped[0] = true;
                        wasNew[0]  = current == null;
                        return newVal;
                    }
                    return current;
                });
                if (swapped[0]) {
                    updateMetadata(key, rev, wasNew[0], false);
                    mutate(key, newVal, false, rev);
                    recordHistory(key, rev, "cas", newVal);
                }
                return swapped[0];
            }
            case CommandEncoder.BATCH -> {
                applyBatch(in, rev);
                return null;
            }
            case CommandEncoder.INCR -> {
                return applyIncr(in, rev);
            }
            case CommandEncoder.TXN -> {
                return applyTxn(in, rev);
            }
            case CommandEncoder.TTL_PUT -> {
                applyTtlPut(in, rev);
                return null;
            }
            case CommandEncoder.GET_SET -> {
                return applyGetSet(in, rev);
            }
            case CommandEncoder.GET_DEL -> {
                return applyGetDel(in, rev);
            }
            case CommandEncoder.WRITE_ONCE_PUT -> {
                return applyWriteOncePut(in, rev);
            }
            case CommandEncoder.ALIAS -> {
                applyAlias(in, rev);
                return null;
            }
            case CommandEncoder.LIST_PUSH -> {
                return applyListPush(in, rev);
            }
            case CommandEncoder.LIST_POP -> {
                return applyListPop(in, rev);
            }
            case CommandEncoder.SOFT_DELETE -> {
                applySoftDelete(in, rev);
                return null;
            }
            case CommandEncoder.APPEND -> {
                return applyAppend(in, rev);
            }
            case CommandEncoder.EPHEMERAL_PUT -> {
                applyEphemeralPut(in, rev);
                return null;
            }
            case CommandEncoder.TXN2 -> {
                return applyTxn2(in, rev);
            }
            case CommandEncoder.CHUNK_DATA -> {
                applyChunkData(in);
                return null;
            }
            case CommandEncoder.CHUNK_MANIFEST -> {
                applyChunkManifest(in, rev);
                return null;
            }
            case CommandEncoder.SESSION_CREATE -> { return applySessionCreate(in, rev); }
            case CommandEncoder.SESSION_HEARTBEAT -> { return applySessionHeartbeat(in); }
            case CommandEncoder.SESSION_EXPIRE -> { return applySessionExpire(in); }
            case CommandEncoder.TOPIC_PUBLISH -> { applyTopicPublish(in, rev); return null; }
            case CommandEncoder.INDEX_CREATE -> { applyIndexCreate(in); return null; }
            case CommandEncoder.INDEX_DROP -> { applyIndexDrop(in); return null; }
            case CommandEncoder.JSON_PUT -> { return applyJsonPut(in, rev); }
            case CommandEncoder.JSON_PATCH -> { return applyJsonPatch(in, rev); }
            case CommandEncoder.BLOB_PUT -> {
                applyBlobPut(in, rev);
                return null;
            }
            case CommandEncoder.BLOB_DELETE -> {
                applyBlobDelete(in, rev);
                return null;
            }
            case CommandEncoder.SCRIPT_RUN -> {
                applyScriptRun(in, rev);
                return null;
            }
            case CommandEncoder.AP_MODE_REGISTER -> {
                applyApModeRegister(in);
                return null;
            }
            case CommandEncoder.AP_MODE_DEREGISTER -> {
                applyApModeDeregister(in);
                return null;
            }
            case CommandEncoder.CRDT_MERGE -> {
                applyCrdtMerge(in, rev);
                return null;
            }
            default -> { /* unknown type — ignore */ }

        }
        return null;
    }

    /**
     * Item 153 — applies a TOPIC_PUBLISH command. Reads the topic name and message
     * bytes from the command stream, builds a {@link PublishEvent}, and offers it to
     * every currently-registered subscriber queue for the topic. Queues that are full
     * are silently skipped so a slow subscriber cannot delay consensus. The message is
     * never written to the KV store — it is ephemeral, delivered once on apply.
     */
    private void applyTopicPublish(DataInputStream in, long rev) throws IOException {
        String topicName = in.readUTF();
        int    msgLen    = in.readInt();
        if (msgLen < 0 || msgLen > MAX_BLOB_LEN) {
            throw new IOException("invalid topic message length: " + msgLen);
        }
        byte[] message = new byte[msgLen];
        in.readFully(message);

        CopyOnWriteArrayList<BlockingQueue<PublishEvent>> subs =
            topicSubscribers.get(topicName);
        if (subs == null || subs.isEmpty()) {
            return; // no active subscribers — message is simply discarded
        }
        PublishEvent event = new PublishEvent(topicName, message, rev);
        for (BlockingQueue<PublishEvent> q : subs) {
            q.offer(event); // non-blocking; full queues are skipped
        }
    }

    // -----------------------------------------------------------------------
    // Item 131 — blob put/delete apply methods
    // -----------------------------------------------------------------------

    /**
     * Resolves a stored value that may be a blob reference. If {@code stored} starts
     * with {@link #BLOB_SENTINEL_BYTES}, the hash is extracted and the actual bytes are
     * looked up in {@link #blobs}. Otherwise the stored bytes are returned as-is
     * (literal value or legacy entry written before this feature was enabled).
     *
     * <p>Called on HTTP-reader threads; {@link #blobs} is a {@link ConcurrentHashMap}
     * so concurrent reads are safe without locking.
     */
    private byte[] resolveValue(byte[] stored) {
        if (stored == null || stored.length <= BLOB_SENTINEL_BYTES.length) {
            return stored;
        }
        for (int i = 0; i < BLOB_SENTINEL_BYTES.length; i++) {
            if (stored[i] != BLOB_SENTINEL_BYTES[i]) {
                return stored; // not a blob reference
            }
        }
        String hashHex = new String(stored, BLOB_SENTINEL_BYTES.length,
            stored.length - BLOB_SENTINEL_BYTES.length,
            java.nio.charset.StandardCharsets.UTF_8);
        return blobs.get(hashHex); // null when blob is unexpectedly missing
    }

    /**
     * Decrements the reference count for any blob referenced by {@code stored}.
     * If the count falls to zero, removes the blob from both {@link #blobs} and
     * {@link #blobRefs}. No-op for literal (non-sentinel) values.
     *
     * <p>Must be called only on the raft apply thread.
     */
    private void decrementBlobRef(byte[] stored) {
        if (stored == null || stored.length <= BLOB_SENTINEL_BYTES.length) {
            return;
        }
        for (int i = 0; i < BLOB_SENTINEL_BYTES.length; i++) {
            if (stored[i] != BLOB_SENTINEL_BYTES[i]) {
                return;
            }
        }
        String hashHex = new String(stored, BLOB_SENTINEL_BYTES.length,
            stored.length - BLOB_SENTINEL_BYTES.length,
            java.nio.charset.StandardCharsets.UTF_8);
        blobRefs.computeIfPresent(hashHex, (h, count) -> {
            int next = count - 1;
            if (next <= 0) {
                blobs.remove(h);
                return null; // removes from blobRefs
            }
            return next;
        });
    }

    /**
     * Item 131 — applies a BLOB_PUT command. Reads key, hash, and value from the
     * stream. Values at or above {@link #BLOB_THRESHOLD} bytes are stored in the blob
     * map and a sentinel reference is written to the key store; smaller values are
     * stored directly. The previous sentinel (if any) is dereferenced first so refcounts
     * stay accurate when a key is overwritten.
     */
    private void applyBlobPut(DataInputStream in, long rev) throws IOException {
        String key = in.readUTF();
        int hashLen = in.readInt();
        if (hashLen < 0 || hashLen > 200) {
            throw new IOException("invalid blob hash length: " + hashLen);
        }
        byte[] hashBytes = new byte[hashLen];
        in.readFully(hashBytes);
        String hashHex = new String(hashBytes, java.nio.charset.StandardCharsets.UTF_8);
        byte[] value = readBlob(in);

        // Decrement refcount for any prior blob reference held by this key
        byte[] oldStored = store.get(key);
        if (oldStored != null) {
            decrementBlobRef(oldStored);
        }

        byte[] toStore;
        if (value.length >= BLOB_THRESHOLD) {
            // Store in blob map (putIfAbsent preserves existing bytes on hash collision)
            blobs.putIfAbsent(hashHex, value);
            blobRefs.merge(hashHex, 1, Integer::sum);
            toStore = (BLOB_SENTINEL + hashHex)
                .getBytes(java.nio.charset.StandardCharsets.UTF_8);
        } else {
            // Below threshold — store the value directly, no blob map entry
            toStore = value;
        }

        boolean isNew = oldStored == null;
        aliases.remove(key);
        store.put(key, toStore);
        updateMetadata(key, rev, isNew, false);
        mutate(key, value, false, rev);
        recordHistory(key, rev, "blob-put", value);
    }

    /**
     * Item 131 — applies a BLOB_DELETE command. Removes the key from the store and
     * decrements the blob's reference count (removing the blob when it reaches zero).
     */
    private void applyBlobDelete(DataInputStream in, long rev) throws IOException {
        String key = in.readUTF();
        byte[] oldStored = store.remove(key);
        keyExpiry.remove(key);
        if (oldStored != null) {
            decrementBlobRef(oldStored);
            clearMetadata(key);
            mutate(key, null, true, rev);
            keyRevs.remove(key);
            recordHistory(key, rev, "blob-delete", null);
        } else {
            keyRevs.remove(key);
        }
    }

    /**
     * Prefix for internal chunk entries. These keys are never exposed to clients via
     * {@link #keys()} or included in snapshots — the manifest always assembles them
     * into the real key before a snapshot boundary in normal operation, and we
     * defensively exclude them when iterating the store for snapshot/listing.
     */
    private static final String CHUNK_KEY_PREFIX = "__chunk__/";

    /**
     * Item 133 — stores one data chunk under an internal key.
     * Key format: {@code "__chunk__/<manifestKey>/<chunkIndex>"}.
     */
    private void applyChunkData(DataInputStream in) throws IOException {
        String manifestKey = in.readUTF();
        int    chunkIndex  = in.readInt();
        int    dataLen     = in.readInt();
        if (dataLen < 0 || dataLen > MAX_BLOB_LEN) {
            throw new IOException("invalid chunk data length: " + dataLen);
        }
        byte[] data = new byte[dataLen];
        in.readFully(data);
        String chunkKey = CHUNK_KEY_PREFIX + manifestKey + "/" + chunkIndex;
        store.put(chunkKey, Arrays.copyOf(data, data.length));
    }

    /**
     * Item 133 — assembles all previously stored chunks into the target key value,
     * then removes the chunk entries. If any chunk is missing the whole manifest is
     * dropped with a warning (state-machine divergence is still avoided because the
     * same chunk was missing on every replica due to a prior failed commit).
     */
    private void applyChunkManifest(DataInputStream in, long rev) throws IOException {
        String key         = in.readUTF();
        int    totalChunks = in.readInt();
        long   totalSize   = in.readLong();
        if (totalChunks <= 0 || totalSize < 0 || totalSize > (long) MAX_BLOB_LEN * totalChunks) {
            throw new IOException("invalid chunk manifest: chunks=" + totalChunks
                + " totalSize=" + totalSize);
        }
        byte[] assembled = new byte[(int) totalSize];
        int offset = 0;
        for (int i = 0; i < totalChunks; i++) {
            String chunkKey = CHUNK_KEY_PREFIX + key + "/" + i;
            byte[] chunk = store.remove(chunkKey);
            if (chunk == null) {
                log.warn("missing chunk %d for key %s — dropping manifest", i, key);
                return;
            }
            System.arraycopy(chunk, 0, assembled, offset, chunk.length);
            offset += chunk.length;
        }
        boolean isNew = !store.containsKey(key);
        store.put(key, assembled);
        updateMetadata(key, rev, isNew, false);
        mutate(key, assembled, false, rev);
    }

    // -----------------------------------------------------------------------
    // Item 144 — session apply methods
    // -----------------------------------------------------------------------

    /** SESSION_CREATE: record a new session with a TTL; returns the sessionId string. */
    private Object applySessionCreate(DataInputStream in, long rev) throws IOException {
        String sessionId = in.readUTF();
        long   ttlMs     = in.readLong();
        ClientSession entry = new ClientSession(sessionId, ttlMs, rev,
                                                System.currentTimeMillis());
        clientSessions.put(sessionId, entry);
        return sessionId;
    }

    /**
     * SESSION_HEARTBEAT: update the session's last-heartbeat wall time.
     * Returns {@link Boolean#TRUE} when the session existed, {@link Boolean#FALSE} if not.
     */
    private Object applySessionHeartbeat(DataInputStream in) throws IOException {
        String sessionId = in.readUTF();
        ClientSession existing = clientSessions.get(sessionId);
        if (existing == null) {
            return Boolean.FALSE;
        }
        ClientSession updated = new ClientSession(existing.sessionId(), existing.ttlMs(),
                                                  existing.createdAtIndex(),
                                                  System.currentTimeMillis());
        clientSessions.put(sessionId, updated);
        return Boolean.TRUE;
    }

    /**
     * SESSION_EXPIRE: remove the session and any ephemeral keys bound to it.
     * Returns {@link Boolean#TRUE} if the session existed.
     */
    private Object applySessionExpire(DataInputStream in) throws IOException {
        String sessionId = in.readUTF();
        // Remove ephemeral keys bound to this session (item 143 integration)
        Set<String> bound = sessionKeys.remove(sessionId);
        if (bound != null) {
            for (String k : bound) {
                store.remove(k);
                keyExpiry.remove(k);
                clearMetadata(k);
                keyRevs.remove(k);
            }
        }
        return clientSessions.remove(sessionId) != null;
    }

    // -----------------------------------------------------------------------
    // Item 144 — session public accessors (safe from HTTP threads)
    // -----------------------------------------------------------------------

    /**
     * Returns the session entry for {@code sessionId}, or {@code null} if the session
     * does not exist or has already been expired.
     */
    public ClientSession getSession(String sessionId) {
        return clientSessions.get(sessionId);
    }

    /**
     * Returns a snapshot of all live session entries. Called on any thread; the
     * underlying map is ConcurrentHashMap so the iteration is weakly consistent.
     */
    public List<ClientSession> listSessions() {
        return new ArrayList<>(clientSessions.values());
    }

    /**
     * Returns {@code true} when the session exists AND its heartbeat deadline has
     * not elapsed (i.e. {@code currentTimeMs - lastHeartbeatMs <= ttlMs}).
     */
    public boolean isSessionAlive(String sessionId) {
        ClientSession s = clientSessions.get(sessionId);
        if (s == null) {
            return false;
        }
        return System.currentTimeMillis() - s.lastHeartbeatMs() <= s.ttlMs();
    }

    /**
     * Returns session IDs whose heartbeat deadline has lapsed before {@code nowMs}.
     * Called only by the leader to propose SESSION_EXPIRE commands; followers learn
     * expiry via replication. Never returns sessions that are already absent.
     */
    public List<String> expiredSessions(long nowMs) {
        List<String> expired = new ArrayList<>();
        for (Map.Entry<String, ClientSession> e : clientSessions.entrySet()) {
            ClientSession s = e.getValue();
            if (nowMs - s.lastHeartbeatMs() > s.ttlMs()) {
                expired.add(e.getKey());
            }
        }
        return expired;
    }

    // -----------------------------------------------------------------------
    // Item 138 — secondary index apply methods
    // -----------------------------------------------------------------------

    private void applyIndexCreate(DataInputStream in) throws IOException {
        String indexName = in.readUTF();
        String keyPrefix = in.readUTF();
        String fieldName = in.readUTF();
        IndexDefinition def = new IndexDefinition(indexName, keyPrefix, fieldName);
        indexDefs.put(indexName, def);
        ConcurrentMap<String, Set<String>> fieldMap = new ConcurrentHashMap<>();
        indexData.put(indexName, fieldMap);
        for (Map.Entry<String, byte[]> e : store.entrySet()) {
            String key   = e.getKey();
            byte[] value = e.getValue();
            if (!key.startsWith(keyPrefix)) continue;
            String fieldValue = extractField(value, fieldName);
            if (fieldValue == null) continue;
            fieldMap.computeIfAbsent(fieldValue, fv -> ConcurrentHashMap.newKeySet()).add(key);
            indexedKeyFields.computeIfAbsent(key, k -> new ConcurrentHashMap<>()).put(indexName, fieldValue);
        }
    }

    private void applyIndexDrop(DataInputStream in) throws IOException {
        String indexName = in.readUTF();
        indexDefs.remove(indexName);
        ConcurrentMap<String, Set<String>> fieldMap = indexData.remove(indexName);
        if (fieldMap != null) {
            for (Set<String> keys : fieldMap.values()) {
                for (String key : keys) {
                    ConcurrentMap<String, String> rev = indexedKeyFields.get(key);
                    if (rev != null) { rev.remove(indexName); if (rev.isEmpty()) indexedKeyFields.remove(key, rev); }
                }
            }
        }
    }

    private void maintainIndexes(String key, byte[] oldValue, byte[] newValue) {
        if (indexDefs.isEmpty()) return;
        for (IndexDefinition def : indexDefs.values()) {
            if (!key.startsWith(def.keyPrefix())) continue;
            ConcurrentMap<String, Set<String>> fieldMap = indexData.computeIfAbsent(def.name(), n -> new ConcurrentHashMap<>());
            ConcurrentMap<String, String> reverseMap = indexedKeyFields.get(key);
            if (reverseMap != null) {
                String oldFieldValue = reverseMap.remove(def.name());
                if (oldFieldValue != null) {
                    Set<String> bucket = fieldMap.get(oldFieldValue);
                    if (bucket != null) { bucket.remove(key); if (bucket.isEmpty()) fieldMap.remove(oldFieldValue, bucket); }
                }
                if (reverseMap.isEmpty()) indexedKeyFields.remove(key, reverseMap);
            }
            String newFieldValue = extractField(newValue, def.fieldName());
            if (newFieldValue != null) {
                fieldMap.computeIfAbsent(newFieldValue, fv -> ConcurrentHashMap.newKeySet()).add(key);
                indexedKeyFields.computeIfAbsent(key, k -> new ConcurrentHashMap<>()).put(def.name(), newFieldValue);
            }
        }
    }

    private void removeFromIndexes(String key) {
        if (indexDefs.isEmpty()) return;
        ConcurrentMap<String, String> reverseMap = indexedKeyFields.remove(key);
        if (reverseMap == null) return;
        for (Map.Entry<String, String> e : reverseMap.entrySet()) {
            ConcurrentMap<String, Set<String>> fieldMap = indexData.get(e.getKey());
            if (fieldMap != null) {
                Set<String> bucket = fieldMap.get(e.getValue());
                if (bucket != null) { bucket.remove(key); if (bucket.isEmpty()) fieldMap.remove(e.getValue(), bucket); }
            }
        }
    }

    private static String extractField(byte[] value, String fieldName) {
        if (value == null || value.length == 0) return null;
        try {
            java.util.Properties props = new java.util.Properties();
            props.load(new java.io.StringReader(new String(value, java.nio.charset.StandardCharsets.UTF_8)));
            return props.getProperty(fieldName);
        } catch (IOException e) {
            return null;
        }
    }

    public List<String> queryIndex(String indexName, String fieldValue) {
        ConcurrentMap<String, Set<String>> fieldMap = indexData.get(indexName);
        if (fieldMap == null) return Collections.emptyList();
        Set<String> keys = fieldMap.get(fieldValue);
        if (keys == null || keys.isEmpty()) return Collections.emptyList();
        List<String> result = new ArrayList<>(keys);
        Collections.sort(result);
        return result;
    }

    public List<IndexDefinition> listIndexes() {
        List<IndexDefinition> result = new ArrayList<>(indexDefs.values());
        result.sort(java.util.Comparator.comparing(IndexDefinition::name));
        return result;
    }

    // -----------------------------------------------------------------------
    // Item 139 — JSON document mode apply methods
    // -----------------------------------------------------------------------

    /**
     * JSON_PUT: stores the already-validated JSON bytes and marks the key as JSON-typed.
     * Identical to a regular PUT except the key is registered in {@link #jsonKeys}.
     */
    private Object applyJsonPut(DataInputStream in, long rev) throws IOException {
        String key     = in.readUTF();
        int    jsonLen = in.readInt();
        if (jsonLen < 0 || jsonLen > MAX_BLOB_LEN) {
            throw new IOException("invalid JSON_PUT length: " + jsonLen);
        }
        byte[] jsonBytes = new byte[jsonLen];
        in.readFully(jsonBytes);
        boolean isNew = !store.containsKey(key);
        aliases.remove(key); // JSON PUT clears any alias, same as regular PUT
        store.put(key, jsonBytes);
        jsonKeys.add(key);
        updateMetadata(key, rev, isNew, false);
        mutate(key, jsonBytes, false, rev);
        recordHistory(key, rev, "json-put", jsonBytes);
        return null;
    }

    /**
     * JSON_PATCH: applies an RFC-6902 patch to the stored JSON document atomically.
     * Returns {@link Boolean#TRUE} on success, {@link Boolean#FALSE} when the key is
     * absent, not in {@link #jsonKeys}, or the patch fails — without mutating the store.
     */
    private Object applyJsonPatch(DataInputStream in, long rev) throws IOException {
        String key      = in.readUTF();
        int    patchLen = in.readInt();
        if (patchLen < 0 || patchLen > MAX_BLOB_LEN) {
            throw new IOException("invalid JSON_PATCH length: " + patchLen);
        }
        byte[] patchBytes = new byte[patchLen];
        in.readFully(patchBytes);
        byte[] current = store.get(key);
        if (current == null || !jsonKeys.contains(key)) {
            return Boolean.FALSE; // absent or not a JSON key
        }
        String docJson   = new String(current,    java.nio.charset.StandardCharsets.UTF_8);
        String patchJson = new String(patchBytes, java.nio.charset.StandardCharsets.UTF_8);
        String patchedJson;
        try {
            patchedJson = JsonPatch.apply(docJson, patchJson);
        } catch (JsonPatchException e) {
            log.warn("json patch failed for key %s at rev %d: %s", key, rev, e.getMessage());
            return Boolean.FALSE; // idempotent: no mutation on failure
        }
        byte[] patched = patchedJson.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        store.put(key, patched);
        mutate(key, patched, false, rev);
        recordHistory(key, rev, "json-patch", patched);
        return Boolean.TRUE;
    }

    /**
     * Returns {@code true} when the key was last written via JSON_PUT and holds a
     * JSON document. Safe to call from any thread.
     */
    public boolean isJsonKey(String key) {
        return jsonKeys.contains(key);
    }

    /** Item 141 — GET_SET: atomically replace value, returning the prior value. */
    private Object applyGetSet(DataInputStream in, long rev) throws IOException {
        String key   = in.readUTF();
        byte[] value = readBlob(in);
        if (writeOnceKeys.contains(key)) {
            return null; // write-once keys cannot be overwritten
        }
        aliases.remove(key);
        boolean isNew = !store.containsKey(key);
        byte[] old = store.put(key, value);
        updateMetadata(key, rev, isNew, false);
        mutate(key, value, false, rev);
        return old; // prior value (may be null)
    }

    /** Item 141 — GET_DEL: atomically remove key, returning its prior value. */
    private Object applyGetDel(DataInputStream in, long rev) throws IOException {
        String key = in.readUTF();
        if (writeOnceKeys.contains(key)) {
            return null; // write-once keys cannot be deleted
        }
        aliases.remove(key);
        byte[] old = store.remove(key);
        keyExpiry.remove(key);
        if (old != null) {
            clearMetadata(key);
            mutate(key, null, true, rev);
            keyRevs.remove(key);
        } else {
            keyRevs.remove(key);
        }
        return old;
    }

    /** Item 151 — WRITE_ONCE_PUT: write only if absent, then mark immutable. */
    private Object applyWriteOncePut(DataInputStream in, long rev) throws IOException {
        String key   = in.readUTF();
        byte[] value = readBlob(in);
        if (writeOnceKeys.contains(key) || store.containsKey(key)) {
            return Boolean.FALSE;
        }
        aliases.remove(key);
        store.put(key, value);
        writeOnceKeys.add(key);
        updateMetadata(key, rev, true, false);
        mutate(key, value, false, rev);
        return Boolean.TRUE;
    }

    /** Item 150 — ALIAS: register or remove an alias. */
    private void applyAlias(DataInputStream in, long rev) throws IOException {
        String aliasKey  = in.readUTF();
        String targetKey = in.readUTF();
        if (targetKey.isEmpty()) {
            aliases.remove(aliasKey);
        } else {
            aliases.put(aliasKey, targetKey);
        }
    }

    /**
     * Updates per-key metadata after a write. Called on the raft apply thread.
     * {@code isNew} means the key was absent before this write.
     */
    private void updateMetadata(String key, long rev, boolean isNew, boolean isTtl) {
        if (isNew) {
            keyCreatedAt.put(key, rev);
            keyVersion.put(key, 1L);
        } else {
            keyVersion.merge(key, 1L, Long::sum);
        }
    }

    /** Clears per-key metadata when a key is deleted. */
    private void clearMetadata(String key) {
        keyCreatedAt.remove(key);
        keyVersion.remove(key);
    }

    /**
     * Applies a guarded transaction (item 35). All compares are evaluated first;
     * if every compare passes, the ops are applied atomically. Returns
     * {@link Boolean#TRUE} if ops were applied, {@link Boolean#FALSE} if the
     * compare guard rejected the transaction.
     */
    private Object applyTxn(DataInputStream in, long rev) throws IOException {
        int compareCount = in.readInt();
        if (compareCount < 0 || compareCount > in.available() / 2) {
            throw new IOException("invalid txn compare count: " + compareCount);
        }

        // Decode all compares first
        String[] cmpKeys      = new String[compareCount];
        byte[][] cmpExpected  = new byte[compareCount][];
        boolean[] cmpAbsent   = new boolean[compareCount];
        for (int i = 0; i < compareCount; i++) {
            cmpKeys[i]     = in.readUTF();
            int expLen     = in.readInt();
            if (expLen == -1) {
                // sentinel: key must be absent
                cmpAbsent[i]   = true;
                cmpExpected[i] = null;
            } else {
                if (expLen < 0 || expLen > in.available()) {
                    throw new IOException("invalid compare expected length: " + expLen);
                }
                cmpAbsent[i]   = false;
                cmpExpected[i] = new byte[expLen];
                in.readFully(cmpExpected[i]);
            }
        }

        int opCount = in.readInt();
        if (opCount <= 0 || opCount > MAX_BATCH_OPS || opCount > in.available() / 3 + 1) {
            throw new IOException("invalid txn op count: " + opCount);
        }

        // Decode ops before evaluating compares (validates the full entry)
        List<CommandEncoder.BatchOp> ops = new ArrayList<>(opCount);
        for (int i = 0; i < opCount; i++) {
            byte op    = in.readByte();
            String key = in.readUTF();
            if (op == CommandEncoder.PUT) {
                ops.add(new CommandEncoder.BatchOp(op, key, readBlob(in)));
            } else if (op == CommandEncoder.DELETE) {
                ops.add(new CommandEncoder.BatchOp(op, key, null));
            } else {
                throw new IOException("unknown txn op type: " + op);
            }
        }

        // Evaluate compares
        for (int i = 0; i < compareCount; i++) {
            byte[] current = store.get(cmpKeys[i]);
            boolean pass;
            if (cmpAbsent[i]) {
                pass = current == null;
            } else {
                pass = Arrays.equals(current, cmpExpected[i]);
            }
            if (!pass) {
                return Boolean.FALSE;
            }
        }

        // All compares passed — apply ops (same atomicity as batch)
        ConcurrentNavigableMap<String, byte[]> before = store;
        ConcurrentNavigableMap<String, byte[]> next   = new ConcurrentSkipListMap<>(before);
        for (CommandEncoder.BatchOp op : ops) {
            if (op.type() == CommandEncoder.PUT) {
                next.put(op.key(), op.value());
            } else {
                next.remove(op.key());
            }
        }
        store = next;
        for (CommandEncoder.BatchOp op : ops) {
            if (op.type() == CommandEncoder.PUT) {
                mutate(op.key(), op.value(), false, rev);
            } else if (before.containsKey(op.key())) {
                mutate(op.key(), null, true, rev);
            } else {
                keyRevs.remove(op.key());
            }
        }
        return Boolean.TRUE;
    }

    /**
     * Applies a TTL-bearing put (item 34). Stores value and records expiry time.
     * Expired keys are invisible to {@link #get} via lazy expiry check.
     */
    private void applyTtlPut(DataInputStream in, long rev) throws IOException {
        String key         = in.readUTF();
        byte[] value       = readBlob(in);
        long   expiryMs    = in.readLong();
        if (writeOnceKeys.contains(key)) {
            return; // write-once keys are immutable
        }
        boolean isNew = !store.containsKey(key);
        aliases.remove(key);
        store.put(key, value);
        keyExpiry.put(key, expiryMs);
        updateMetadata(key, rev, isNew, true);
        mutate(key, value, false, rev);
    }

    /**
     * Applies an atomic counter increment (item 60): reads the key's current decimal
     * value (absent = 0), adds the signed delta, and stores the result as a decimal
     * string. Returns the new value as a {@link Long}. A value that is not a valid
     * decimal long is rejected (the key is left unchanged and null is returned), so a
     * counter op can never silently corrupt a non-numeric key — and every replica makes
     * the identical decision because the bytes are identical.
     */
    private Object applyIncr(DataInputStream in, long rev) throws IOException {
        String key   = in.readUTF();
        long   delta = in.readLong();
        byte[] current = store.get(key);
        long base;
        if (current == null) {
            base = 0L;
        } else {
            try {
                base = Long.parseLong(new String(current, java.nio.charset.StandardCharsets.UTF_8));
            } catch (NumberFormatException e) {
                malformedCommandCount.incrementAndGet();
                log.warn("INCR on non-numeric key at rev %d ignored", rev);
                return null;
            }
        }
        // Reject overflow deterministically rather than wrapping — a wrap would be a
        // silent data error every replica would nonetheless agree on.
        long next;
        try {
            next = Math.addExact(base, delta);
        } catch (ArithmeticException e) {
            malformedCommandCount.incrementAndGet();
            log.warn("INCR overflow on key at rev %d ignored", rev);
            return null;
        }
        byte[] value = Long.toString(next).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        boolean isNew = current == null;
        store.put(key, value);
        updateMetadata(key, rev, isNew, false);
        mutate(key, value, false, rev);
        return next;
    }

    // -----------------------------------------------------------------------
    // Item 56 — list operations
    // -----------------------------------------------------------------------

    private Object applyListPush(DataInputStream in, long rev) throws IOException {
        String key   = in.readUTF();
        byte[] value = readBlob(in);
        byte[] current = store.get(key);
        java.util.List<byte[]> list = deserializeList(current);
        list.add(value);
        store.put(key, serializeList(list));
        dirtyKeys.add(key);
        updateMetadata(key, rev, current == null, false);
        mutate(key, store.get(key), false, rev);
        return list.size();
    }

    private Object applyListPop(DataInputStream in, long rev) throws IOException {
        String key = in.readUTF();
        byte[] current = store.get(key);
        if (current == null) {
            return null;
        }
        java.util.List<byte[]> list = deserializeList(current);
        if (list.isEmpty()) {
            return null;
        }
        byte[] head = list.remove(0);
        dirtyKeys.add(key);
        if (list.isEmpty()) {
            store.remove(key);
            clearMetadata(key);
            mutate(key, null, true, rev);
            keyRevs.remove(key);
        } else {
            store.put(key, serializeList(list));
            updateMetadata(key, rev, false, false);
            mutate(key, store.get(key), false, rev);
        }
        return head;
    }

    // -----------------------------------------------------------------------
    // Item 56 — soft delete (move to trash)
    // -----------------------------------------------------------------------

    private void applySoftDelete(DataInputStream in, long rev) throws IOException {
        String key         = in.readUTF();
        long   retentionMs = in.readLong();
        byte[] current     = store.get(key);
        if (current != null) {
            String trashKey = "/trash/" + key;
            store.put(trashKey, current);
            keyExpiry.put(trashKey, System.currentTimeMillis() + retentionMs);
            updateMetadata(trashKey, rev, true, true);
            store.remove(key);
            keyExpiry.remove(key);
            clearMetadata(key);
            dirtyKeys.add(key);
            dirtyKeys.add(trashKey);
            mutate(key, null, true, rev);
            mutate(trashKey, current, false, rev);
            keyRevs.remove(key);
        }
    }

    // -----------------------------------------------------------------------
    // Item 56 — byte-level append
    // -----------------------------------------------------------------------

    private Object applyAppend(DataInputStream in, long rev) throws IOException {
        String key    = in.readUTF();
        byte[] suffix = readBlob(in);
        byte[] cur    = store.get(key);
        byte[] base   = decompressIfNeeded(cur);
        if (base == null) {
            base = new byte[0];
        }
        byte[] merged = Arrays.copyOf(base, base.length + suffix.length);
        System.arraycopy(suffix, 0, merged, base.length, suffix.length);
        byte[] stored = compressIfNeeded(merged);
        boolean isNew = cur == null;
        store.put(key, stored);
        dirtyKeys.add(key);
        updateMetadata(key, rev, isNew, false);
        mutate(key, merged, false, rev);
        return merged.length;
    }

    // -----------------------------------------------------------------------
    // Item 143 — ephemeral put (session-bound key)
    // -----------------------------------------------------------------------

    private void applyEphemeralPut(DataInputStream in, long rev) throws IOException {
        String key       = in.readUTF();
        byte[] value     = readBlob(in);
        String sessionId = in.readUTF();
        byte[] compressed = compressIfNeeded(value);
        boolean isNew = !store.containsKey(key);
        store.put(key, compressed);
        sessionKeys.computeIfAbsent(sessionId, k -> ConcurrentHashMap.newKeySet()).add(key);
        dirtyKeys.add(key);
        updateMetadata(key, rev, isNew, false);
        mutate(key, value, false, rev);
    }

    // -----------------------------------------------------------------------
    // TXN2 — extended guarded transaction
    // -----------------------------------------------------------------------

    private Object applyTxn2(DataInputStream in, long rev) throws IOException {
        int guardCount = in.readInt();
        if (guardCount < 0 || guardCount > MAX_BATCH_OPS) {
            throw new IOException("invalid txn2 guard count: " + guardCount);
        }
        byte[]   guardTypes    = new byte[guardCount];
        String[] guardKeys     = new String[guardCount];
        byte[][] guardPayloads = new byte[guardCount][];
        for (int i = 0; i < guardCount; i++) {
            guardTypes[i]    = in.readByte();
            guardKeys[i]     = in.readUTF();
            byte gt = guardTypes[i];
            if (gt == CommandEncoder.TxnGuard2.GUARD_EXACT) {
                int len = in.readInt();
                if (len == -1) {
                    guardPayloads[i] = null;
                } else if (len < 0 || len > MAX_BLOB_LEN) {
                    throw new IOException("invalid txn2 guard payload length: " + len);
                } else {
                    guardPayloads[i] = new byte[len];
                    in.readFully(guardPayloads[i]);
                }
            } else if (gt == CommandEncoder.TxnGuard2.GUARD_LEN_GT
                    || gt == CommandEncoder.TxnGuard2.GUARD_LEN_LT) {
                byte[] nb = new byte[4];
                in.readFully(nb);
                guardPayloads[i] = nb;
            } else if (gt == CommandEncoder.TxnGuard2.GUARD_REV_EQ) {
                byte[] rb = new byte[8];
                in.readFully(rb);
                guardPayloads[i] = rb;
            } else {
                guardPayloads[i] = new byte[0]; // GUARD_EXISTS / GUARD_ABSENT
            }
        }
        int opCount = in.readInt();
        if (opCount <= 0 || opCount > MAX_BATCH_OPS) {
            throw new IOException("invalid txn2 op count: " + opCount);
        }
        java.util.List<CommandEncoder.BatchOp> ops = new ArrayList<>(opCount);
        for (int i = 0; i < opCount; i++) {
            byte   op  = in.readByte();
            String key = in.readUTF();
            if (op == CommandEncoder.PUT) {
                ops.add(new CommandEncoder.BatchOp(op, key, readBlob(in)));
            } else if (op == CommandEncoder.DELETE) {
                ops.add(new CommandEncoder.BatchOp(op, key, null));
            } else {
                throw new IOException("unknown txn2 op: " + op);
            }
        }
        // Evaluate guards
        for (int i = 0; i < guardCount; i++) {
            byte[] current = store.get(guardKeys[i]);
            if (!evaluateGuard2(guardTypes[i], current, guardPayloads[i], guardKeys[i])) {
                return Boolean.FALSE;
            }
        }
        // Apply ops atomically
        ConcurrentNavigableMap<String, byte[]> before = store;
        ConcurrentNavigableMap<String, byte[]> next   = new ConcurrentSkipListMap<>(before);
        for (CommandEncoder.BatchOp op : ops) {
            if (op.type() == CommandEncoder.PUT) {
                next.put(op.key(), compressIfNeeded(op.value()));
            } else {
                next.remove(op.key());
            }
        }
        store = next;
        for (CommandEncoder.BatchOp op : ops) {
            dirtyKeys.add(op.key());
            if (op.type() == CommandEncoder.PUT) {
                mutate(op.key(), op.value(), false, rev);
            } else if (before.containsKey(op.key())) {
                mutate(op.key(), null, true, rev);
            } else {
                keyRevs.remove(op.key());
            }
        }
        return Boolean.TRUE;
    }

    private boolean evaluateGuard2(byte guardType, byte[] current, byte[] payload, String key) {
        return switch (guardType) {
            case CommandEncoder.TxnGuard2.GUARD_EXACT   -> Arrays.equals(current, payload);
            case CommandEncoder.TxnGuard2.GUARD_EXISTS  -> current != null;
            case CommandEncoder.TxnGuard2.GUARD_ABSENT  -> current == null;
            case CommandEncoder.TxnGuard2.GUARD_LEN_GT  -> {
                if (current == null || payload == null || payload.length < 4) yield false;
                int n = java.nio.ByteBuffer.wrap(payload).getInt();
                yield current.length > n;
            }
            case CommandEncoder.TxnGuard2.GUARD_LEN_LT  -> {
                if (current == null || payload == null || payload.length < 4) yield false;
                int n = java.nio.ByteBuffer.wrap(payload).getInt();
                yield current.length < n;
            }
            case CommandEncoder.TxnGuard2.GUARD_REV_EQ  -> {
                if (payload == null || payload.length < 8) yield false;
                long r = java.nio.ByteBuffer.wrap(payload).getLong();
                yield keyRevs.getOrDefault(key, 0L) == r;
            }
            default -> false;
        };
    }

    /**
     * Applies one batch command. The ops are fully decoded and validated <em>before</em>
     * any of them touches the store, so a corrupt batch is rejected whole — never
     * half-applied.
     */
    private void applyBatch(DataInputStream in, long rev) throws IOException {
        int count = in.readInt();
        // Each op is at least op-byte(1) + UTF length(2), so a count beyond
        // available/3 (or the hard cap) cannot be real.
        if (count <= 0 || count > MAX_BATCH_OPS || count > in.available() / 3 + 1) {
            throw new IOException("invalid batch op count: " + count);
        }

        List<CommandEncoder.BatchOp> ops = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            byte op    = in.readByte();
            String key = in.readUTF();
            if (op == CommandEncoder.PUT) {
                ops.add(new CommandEncoder.BatchOp(op, key, readBlob(in)));
            } else if (op == CommandEncoder.DELETE) {
                ops.add(new CommandEncoder.BatchOp(op, key, null));
            } else {
                throw new IOException("unknown batch op type: " + op);
            }
        }

        // Snapshot which keys exist before the batch so we can decide whether a
        // DELETE op actually removed something (for watch semantics).
        ConcurrentNavigableMap<String, byte[]> before = store;

        // Apply the batch into a fresh copy and publish via a single volatile swap.
        // Mutating the live map in place would expose concurrent stale-read / key-list
        // threads to a window where some ops are done and others aren't.
        ConcurrentNavigableMap<String, byte[]> next = new ConcurrentSkipListMap<>(before);
        for (CommandEncoder.BatchOp op : ops) {
            if (op.type() == CommandEncoder.PUT) {
                next.put(op.key(), op.value());
            } else {
                next.remove(op.key());
            }
        }
        store = next;

        // Notify watchers after the swap so they observe the fully-applied state.
        for (CommandEncoder.BatchOp op : ops) {
            if (op.type() == CommandEncoder.PUT) {
                mutate(op.key(), op.value(), false, rev);
            } else {
                if (before.containsKey(op.key())) {
                    mutate(op.key(), null, true, rev);
                } else {
                    keyRevs.remove(op.key()); // prune stale entry for never-existent key
                }
            }
        }
    }

    /**
     * Reads a 4-byte length-prefixed blob, rejecting obviously corrupt lengths.
     *
     * <p>We only reject negative lengths and lengths beyond a safe cap (64 MiB, matching
     * the RPC frame limit). We do not use {@link java.io.InputStream#available()} as an
     * upper bound because {@link java.util.zip.GZIPInputStream#available()} returns 0 or 1
     * regardless of buffered data, causing false rejections for any blob read from a
     * compressed snapshot.
     */
    private static final int MAX_BLOB_LEN = 64 * 1024 * 1024; // 64 MiB (matches RPC frame)

    private static byte[] readBlob(DataInputStream in) throws IOException {
        int len = in.readInt();
        if (len < 0 || len > MAX_BLOB_LEN) {
            throw new IOException("invalid blob length: " + len);
        }
        byte[] blob = new byte[len];
        in.readFully(blob);
        return blob;
    }

    // -----------------------------------------------------------------------
    // Item 56 — transparent compression helpers
    // -----------------------------------------------------------------------

    private static byte[] compressIfNeeded(byte[] value) {
        if (!COMPRESSION_ENABLED || value.length <= COMPRESS_THRESHOLD_BYTES) {
            return value;
        }
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(value.length / 2);
            baos.write(COMPRESS_MAGIC & 0xFF);
            try (GZIPOutputStream gz = new GZIPOutputStream(baos)) {
                gz.write(value);
            }
            byte[] compressed = baos.toByteArray();
            return compressed.length < value.length ? compressed : value;
        } catch (IOException e) {
            return value; // fall back to uncompressed
        }
    }

    private static byte[] decompressIfNeeded(byte[] stored) {
        if (stored == null || stored.length == 0 || (stored[0] & 0xFF) != (COMPRESS_MAGIC & 0xFF)) {
            return stored;
        }
        try {
            ByteArrayInputStream bais = new ByteArrayInputStream(stored, 1, stored.length - 1);
            try (GZIPInputStream gz = new GZIPInputStream(bais)) {
                return gz.readAllBytes();
            }
        } catch (IOException e) {
            return stored; // return raw if decompress fails
        }
    }

    // -----------------------------------------------------------------------
    // Item 56 — list serialization helpers
    // -----------------------------------------------------------------------

    private static byte[] serializeList(java.util.List<byte[]> items) {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            dos.writeInt(items.size());
            for (byte[] item : items) {
                dos.writeInt(item.length);
                dos.write(item);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return baos.toByteArray();
    }

    private static java.util.List<byte[]> deserializeList(byte[] raw) {
        if (raw == null || raw.length == 0) {
            return new ArrayList<>();
        }
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(raw));
            int count = in.readInt();
            if (count < 0 || count > MAX_BATCH_OPS) {
                return new ArrayList<>();
            }
            java.util.List<byte[]> items = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                items.add(readBlob(in));
            }
            return items;
        } catch (IOException e) {
            return new ArrayList<>();
        }
    }

    /**
     * Thread-safe read from the HTTP API thread. Returns a copy: handing out the
     * live internal array would let any caller mutation silently corrupt replicated
     * state. Returns null for TTL-expired keys (item 34 — lazy expiry).
     * Resolves alias keys (item 150) and blob references (item 131) transparently.
     */
    public byte[] get(String key) {
        return get(key, true);
    }

    /**
     * Thread-safe read with optional alias resolution (item 150).
     * When {@code followAlias} is false, a key with an alias and no direct value
     * returns null instead of the alias target's value.
     * Blob references (item 131) are always resolved regardless of this flag.
     */
    public byte[] get(String key, boolean followAlias) {
        byte[] v = resolveTiering(key, store.get(key));
        if (v == null && followAlias) {
            // Resolve alias (one level only — no chaining to avoid cycles)
            String target = aliases.get(key);
            if (target != null && !target.isEmpty()) {
                v = resolveTiering(target, store.get(target));
                if (v != null) {
                    Long expiry = keyExpiry.get(target);
                    if (expiry != null && System.currentTimeMillis() > expiry) {
                        return null;
                    }
                    // Item 131 — resolve blob reference if the alias target holds one
                    byte[] resolved = resolveValue(v);
                    return resolved == null ? null : resolved.clone();
                }
                return null;
            }
            return null;
        }
        if (v == null) {
            return null;
        }
        Long expiry = keyExpiry.get(key);
        if (expiry != null && System.currentTimeMillis() > expiry) {
            return null; // lazy TTL expiry — key invisible to readers
        }
        // Item 131 — resolve blob reference transparently
        byte[] resolved = resolveValue(v);
        return resolved == null ? null : resolved.clone();
    }

    // -----------------------------------------------------------------------
    // Item 131 — blob store public accessors (safe from HTTP threads)
    // -----------------------------------------------------------------------

    /** Returns the number of unique blobs in the content-addressable store. */
    public int blobCount() { return blobs.size(); }

    /** Returns the total bytes currently held in the blob store. */
    public long blobTotalBytes() {
        long total = 0L;
        for (byte[] b : blobs.values()) {
            total += b.length;
        }
        return total;
    }

    /** Returns the sum of all blob reference counts (equal to the number of blob-valued keys). */
    public long blobTotalRefs() {
        long total = 0L;
        for (int rc : blobRefs.values()) {
            total += rc;
        }
        return total;
    }

    /**
     * Returns {@code true} when the blob store already contains an entry for
     * {@code hashHex}. Called from {@link io.kronos.server.http.BlobHandler} to
     * populate the {@code deduped} field in the PUT response. Result is
     * best-effort: a concurrent BLOB_DELETE could remove the entry before the
     * command commits.
     */
    public boolean blobExists(String hashHex) {
        return blobs.containsKey(hashHex);
    }

    /** Returns the applied-index when this key was first written, or 0 if unknown. */
    public long keyCreatedAt(String key) {
        return keyCreatedAt.getOrDefault(key, 0L);
    }

    /** Returns the monotonic write count for this key, or 0 if never written. */
    public long keyVersion(String key) {
        return keyVersion.getOrDefault(key, 0L);
    }

    /** Returns true when the key was written via WRITE_ONCE_PUT and cannot be modified. */
    public boolean isWriteOnce(String key) {
        return writeOnceKeys.contains(key);
    }

    /** Returns the alias target for {@code key}, or null if {@code key} is not an alias. */
    public String getAlias(String key) {
        return aliases.get(key);
    }

    /**
     * Returns keys whose TTL has expired before {@code nowMs}. Called only on the
     * Raft thread (typically by a leader background task) to propose DELETEs so
     * expired entries are eventually removed from all replicas. The leader calls
     * this; followers learn the DELETE via replication.
     */
    public List<String> expiredKeys(long nowMs) {
        List<String> expired = new ArrayList<>();
        for (Map.Entry<String, Long> e : keyExpiry.entrySet()) {
            if (e.getValue() <= nowMs && store.containsKey(e.getKey())) {
                expired.add(e.getKey());
            }
        }
        return expired;
    }

    public int size() { return store.size(); }

    /**
     * Approximate total value bytes in the store (sum of all value array lengths).
     * Called from the HTTP/metrics thread — the snapshot may not include keys being
     * concurrently applied, but the estimate is always within one apply of correct.
     * Relevant for Issue 269: a store approaching 2 GiB will overflow the single-byte[]
     * snapshot path; operators should scale out or increase snapshot frequency well before.
     */
    public long storeSizeBytes() {
        long total = 0L;
        for (byte[] v : store.values()) {
            total += v.length;
        }
        return total;
    }

    public long malformedCommandCount() { return malformedCommandCount.get(); }

    /** Item 53 — number of keys modified since the last snapshot. */
    public long dirtyKeyCount() { return dirtyKeys.size(); }

    /** Item 53 — true if the last snapshot taken was a delta (incremental) snapshot. */
    public boolean isLastSnapshotDelta() { return lastSnapshotWasDelta; }

    /** Item 143 — returns the set of keys bound to a session, or null if no such session. */
    public Set<String> getSessionKeys(String sessionId) {
        return sessionKeys.get(sessionId);
    }

    /** Item 143 — removes a session entry (call after bulk-deleting its keys). */
    public void removeSession(String sessionId) {
        sessionKeys.remove(sessionId);
    }

    /** Item 73 — number of keys in the keyExpiry map. */
    public int expiryEntryCount() { return keyExpiry.size(); }

    /** Item 73 — number of alias entries. */
    public int aliasCount() { return aliases.size(); }

    /**
     * Item 73 — compact: remove stale keyExpiry entries whose key is no longer in the
     * store and alias entries whose target is missing. Returns the number of pruned expiry
     * entries.
     */
    public int compact() {
        int pruned = 0;
        java.util.Iterator<Map.Entry<String, Long>> it = keyExpiry.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<String, Long> e = it.next();
            if (!store.containsKey(e.getKey())) {
                it.remove();
                pruned++;
            }
        }
        aliases.entrySet().removeIf(e -> !e.getValue().isEmpty() && !store.containsKey(e.getValue()));
        return pruned;
    }

    /** A point-in-time, sorted snapshot of all keys. Safe to call from the HTTP thread. */
    public List<String> keys() {
        List<String> result = new ArrayList<>();
        for (String k : store.keySet()) {
            if (!k.startsWith(CHUNK_KEY_PREFIX)) {
                result.add(k);
            }
        }
        return result;
    }

    /**
     * Up to {@code limit} sorted keys starting with {@code prefix} — a range scan on
     * the skip-list, not a full key copy. Safe to call from the HTTP thread.
     */
    public List<String> keys(String prefix, int limit) {
        return keys(prefix, null, limit);
    }

    /**
     * Up to {@code limit} sorted keys starting with {@code prefix}, beginning strictly
     * after {@code startAfter} (the pagination cursor, item 146). When {@code startAfter}
     * is null/empty the scan starts at the prefix; otherwise it resumes from the key after
     * the cursor, so a client can page through a large keyspace by passing back the
     * {@code next} cursor from the previous response. A range scan, not a full copy.
     */
    public List<String> keys(String prefix, String startAfter, int limit) {
        ConcurrentNavigableMap<String, byte[]> s = store;
        String p = prefix == null ? "" : prefix;
        Iterable<String> range;
        if (startAfter != null && !startAfter.isEmpty() && startAfter.compareTo(p) >= 0) {
            // Resume strictly after the cursor (exclusive) — never re-emit the last key.
            range = s.tailMap(startAfter, false).keySet();
        } else {
            range = p.isEmpty() ? s.keySet() : s.tailMap(p, true).keySet();
        }
        List<String> out = new ArrayList<>();
        for (String k : range) {
            if (!p.isEmpty() && !k.startsWith(p)) {
                break; // sorted order — past the prefix range
            }
            if (out.size() >= limit) {
                break;
            }
            // Exclude internal chunk-staging keys from client-visible listings (item 133)
            if (!k.startsWith(CHUNK_KEY_PREFIX)) {
                out.add(k);
            }
        }
        return out;
    }

    /** True if more keys exist with {@code prefix} after the {@code limit}-th. */
    public boolean hasMoreKeys(String prefix, int limit) {
        return keys(prefix, limit + 1).size() > limit;
    }

    // -----------------------------------------------------------------------
    // Watch — long-poll for the next change to a key
    // -----------------------------------------------------------------------

    /** The current global revision (= highest applied log index). */
    public long currentRevision() {
        return revision.get();
    }

    /**
     * Issue 250: the minimum revision clients may use as a watch cursor. Watch
     * requests with {@code rev < minRevision()} will receive HTTP 410 Gone
     * because intermediate writes between that cursor and the snapshot boundary
     * have been compacted and can no longer be replayed.
     */
    public long minRevision() {
        return minRevision;
    }

    @Override
    public void onSnapshotInstalled(long lastIncludedIndex) {
        this.minRevision = lastIncludedIndex;
    }

    /** The node-local revision of the most recent change to {@code key}; 0 if never changed. */
    public long keyRevision(String key) {
        return keyRevs.getOrDefault(key, 0L);
    }

    /** Current number of registered (pending, not yet completed) watch futures. */
    public int watcherCount() { return watcherCount.get(); }

    /**
     * Returns a future that completes with the next change to {@code key} whose
     * revision is greater than {@code afterRev}. If such a change has already
     * happened, the future completes immediately with the key's current state.
     *
     * <p>Returns null when the watcher cap ({@value #MAX_WATCHERS}) is reached — the
     * caller should respond 429/503 and not call {@link #unwatch}.
     *
     * <p>Callers that stop waiting (e.g. a long-poll timeout) must call
     * {@link #unwatch} so abandoned futures don't accumulate.
     */
    public CompletableFuture<WatchEvent> watch(String key, long afterRev) {
        CompletableFuture<WatchEvent> f = new CompletableFuture<>();
        if (completeIfChanged(key, afterRev, f)) {
            return f; // completes immediately, no slot consumed
        }
        if (watcherCount.get() >= MAX_WATCHERS) {
            return null; // signal: cap exceeded
        }
        watcherCount.incrementAndGet();
        watchers.computeIfAbsent(key, k -> ConcurrentHashMap.newKeySet()).add(f);
        // Re-check after registering: a change may have slipped between the first
        // check and the add, and its notify pass would not have seen this future.
        if (completeIfChanged(key, afterRev, f)) {
            unwatch(key, f);
        }
        return f;
    }

    /** Deregisters a watch future obtained from {@link #watch}. Safe to call twice. */
    public void unwatch(String key, CompletableFuture<WatchEvent> f) {
        // Drop the map entry when its set drains — otherwise every ever-watched key
        // leaves an empty Set registered forever.
        boolean[] removed = {false};
        watchers.computeIfPresent(key, (k, ws) -> {
            removed[0] = ws.remove(f);
            return ws.isEmpty() ? null : ws;
        });
        if (removed[0]) {
            watcherCount.decrementAndGet();
        }
    }

    // -----------------------------------------------------------------------
    // Prefix watch support (item 68)
    // -----------------------------------------------------------------------

    /** Prefix watcher registrations: prefix → set of pending futures. */
    private final ConcurrentMap<String, Set<CompletableFuture<WatchEvent>>> prefixWatchers =
        new ConcurrentHashMap<>();

    /**
     * Returns a future that completes when ANY key under {@code prefix} changes with
     * a revision greater than {@code afterRev}. If such a change already exists, the
     * future completes immediately. Returns null if the watcher cap is reached.
     */
    public CompletableFuture<WatchEvent> watchPrefix(String prefix, long afterRev) {
        CompletableFuture<WatchEvent> f = new CompletableFuture<>();
        // Immediate check: any key under prefix already changed past afterRev?
        if (completeIfPrefixChanged(prefix, afterRev, f)) {
            return f;
        }
        if (watcherCount.get() >= MAX_WATCHERS) {
            return null;
        }
        watcherCount.incrementAndGet();
        prefixWatchers.computeIfAbsent(prefix, k -> ConcurrentHashMap.newKeySet()).add(f);
        // Re-check after registration to close the TOCTOU gap
        if (completeIfPrefixChanged(prefix, afterRev, f)) {
            unwatchPrefix(prefix, f);
        }
        return f;
    }

    /** Deregisters a prefix watch future. Safe to call twice. */
    public void unwatchPrefix(String prefix, CompletableFuture<WatchEvent> f) {
        boolean[] removed = {false};
        prefixWatchers.computeIfPresent(prefix, (k, ws) -> {
            removed[0] = ws.remove(f);
            return ws.isEmpty() ? null : ws;
        });
        if (removed[0]) {
            watcherCount.decrementAndGet();
        }
    }

    public WatchEvent earliestPrefixEventAfter(String prefix, long afterRev) {
        String earliestKey = null;
        long earliestRev = Long.MAX_VALUE;
        byte[] earliestVal = null;
        boolean earliestDeleted = false;

        for (Map.Entry<String, ConcurrentSkipListMap<Long, byte[]>> entry : mvccHistory.entrySet()) {
            String key = entry.getKey();
            if (key.startsWith(prefix)) {
                ConcurrentSkipListMap<Long, byte[]> hist = entry.getValue();
                Map.Entry<Long, byte[]> nextEntry = hist.higherEntry(afterRev);
                if (nextEntry != null) {
                    long rev = nextEntry.getKey();
                    if (rev < earliestRev) {
                        earliestRev = rev;
                        earliestKey = key;
                        byte[] v = nextEntry.getValue();
                        earliestDeleted = (v == MVCC_TOMBSTONE);
                        earliestVal = earliestDeleted ? null : v;
                    }
                }
            }
        }

        for (Map.Entry<String, Long> entry : keyRevs.entrySet()) {
            String key = entry.getKey();
            if (key.startsWith(prefix)) {
                long rev = entry.getValue();
                if (rev > afterRev && rev < earliestRev) {
                    if (!mvccHistory.containsKey(key)) {
                        earliestRev = rev;
                        earliestKey = key;
                        byte[] v = store.get(key);
                        earliestDeleted = (v == null);
                        earliestVal = v;
                    }
                }
            }
        }

        if (earliestKey != null) {
            return new WatchEvent(earliestKey, earliestVal, earliestRev, earliestDeleted);
        }
        return null;
    }

    private boolean completeIfPrefixChanged(String prefix, long afterRev,
                                            CompletableFuture<WatchEvent> f) {
        WatchEvent ev = earliestPrefixEventAfter(prefix, afterRev);
        if (ev != null) {
            f.complete(ev);
            return true;
        }
        return false;
    }

    private boolean completeIfChanged(String key, long afterRev, CompletableFuture<WatchEvent> f) {
        ConcurrentSkipListMap<Long, byte[]> hist = mvccHistory.get(key);
        if (hist != null) {
            Map.Entry<Long, byte[]> nextEntry = hist.higherEntry(afterRev);
            if (nextEntry != null) {
                long rev = nextEntry.getKey();
                byte[] v = nextEntry.getValue();
                boolean deleted = (v == MVCC_TOMBSTONE);
                f.complete(new WatchEvent(key, deleted ? null : v, rev, deleted));
                return true;
            }
        } else {
            long cur = keyRevs.getOrDefault(key, 0L);
            if (cur > afterRev) {
                byte[] v = store.get(key);
                f.complete(new WatchEvent(key, v, cur, v == null));
                return true;
            }
        }
        return false;
    }

    /** Records a mutation at revision {@code rev} and wakes any watchers of the key. */
    private void notifyChange(String key, byte[] value, boolean deleted, long rev) {
        keyRevs.put(key, rev);
        WatchEvent ev = null;

        // Exact-key watchers
        Set<CompletableFuture<WatchEvent>> ws = watchers.remove(key);
        if (ws != null && !ws.isEmpty()) {
            ev = new WatchEvent(key, value, rev, deleted);
            WatchEvent finalEv = ev;
            for (CompletableFuture<WatchEvent> f : ws) {
                watcherCount.decrementAndGet();
                // Complete async so dependent stages (e.g. HTTP response writes) run on
                // the HTTP thread pool, not on the raft thread that called notifyChange.
                // With thousands of watchers on a hot key, synchronous completion would
                // turn each apply into a fan-out storm blocking consensus operations.
                f.completeAsync(() -> finalEv);
            }
        }

        // Prefix watchers — check every registered prefix to see if it matches
        if (!prefixWatchers.isEmpty()) {
            if (ev == null) {
                ev = new WatchEvent(key, value, rev, deleted);
            }
            WatchEvent finalPrefixEv = ev;
            prefixWatchers.forEach((prefix, futures) -> {
                if (key.startsWith(prefix) && !futures.isEmpty()) {
                    Set<CompletableFuture<WatchEvent>> removed =
                        prefixWatchers.remove(prefix);
                    if (removed != null) {
                        for (CompletableFuture<WatchEvent> f : removed) {
                            watcherCount.decrementAndGet();
                            f.completeAsync(() -> finalPrefixEv);
                        }
                    }
                }
            });
        }

        // Item 154 — global CDC listeners: non-blocking fan-out to export streams.
        // Called on the Raft apply thread; listeners must not block.
        if (!globalListeners.isEmpty()) {
            if (ev == null) {
                ev = new WatchEvent(key, value, rev, deleted);
            }
            for (Consumer<WatchEvent> listener : globalListeners) {
                listener.accept(ev);
            }
        }
    }

    // -----------------------------------------------------------------------
    // Snapshot protocol
    // -----------------------------------------------------------------------

    /** Warn threshold: alert operators well before the 2 GiB byte-array ceiling. */
    private static final long STORE_SIZE_WARN_BYTES = 1_500_000_000L; // 1.5 GiB

    /**
     * First-int sentinel marking the versioned snapshot body (v2) that carries the
     * dedup-session table after the KV section. Negative, so it can never collide with
     * a legacy snapshot whose first int is the (non-negative) KV entry count — letting
     * {@link #installSnapshot} restore both old and new snapshots.
     */
    private static final int SNAPSHOT_V2_MAGIC = 0xF000_0002;

    /**
     * V3 snapshot magic (item 65/150/151). V3 appends after the v2 TTL section:
     * [magic_v3][createdAt count][k,v...][version count][k,v...][writeOnce count][k...]
     * [alias count][aliasKey,targetKey...].
     * Negative sentinel so it cannot collide with a non-negative entry count.
     */
    private static final int SNAPSHOT_V3_MAGIC = 0xF000_0003;

    /**
     * V4 snapshot magic (item 144 — client sessions). V4 appends after the V3 alias section:
     * [magic_v4][clientSession count][sessionId,ttlMs,createdAtIndex,lastHeartbeatMs...].
     * V3 snapshots restore with an empty clientSessions map.
     */
    private static final int SNAPSHOT_V4_MAGIC = 0xF000_0004;

    /**
     * V5 snapshot magic (item 138 — secondary indexes). V5 appends after the V4 session section:
     * [magic_v5][indexDefCount][per-def: name,prefix,field]
     * [indexDataCount][per-index: name, fieldCount, per-field: fieldValue, keyCount, per-key: key].
     * V4 and earlier snapshots restore with empty indexes.
     */
    private static final int SNAPSHOT_V5_MAGIC = 0xF000_0005;

    /**
     * V6 snapshot magic (item 139 — JSON document mode). V6 appends after the V5 index section:
     * [magic_v6][jsonKeyCount][key...].
     * V5 and earlier snapshots restore with an empty jsonKeys set.
     */
    private static final int SNAPSHOT_V6_MAGIC = 0xF000_0006;

    /**
     * V7 snapshot magic (item 131 — content-addressable blob store). V7 appends after V6:
     * [magic_v7][blobCount][per-blob: writeUTF(hash) + [4]len + bytes + [4]refcount].
     * V6 and earlier snapshots restore with empty blob/blobRefs maps; a store scan
     * rebuilds refcounts if any sentinel references are found.
     */
    private static final int SNAPSHOT_V7_MAGIC = 0xF000_0007;

    /**
     * V8 snapshot magic (item 48 — MVCC per-key version history). V8 appends after V7:
     * [magic_v8][snapshotAppliedIndex][keyCount][per-key: writeUTF(key) + entryCount +
     *  per-entry: [8]logIndex + [4]valueLen (-1=tombstone) + valueBytes].
     * V7 and earlier snapshots restore with empty mvccHistory and mvccMinRevision=0.
     */
    private static final int SNAPSHOT_V8_MAGIC = 0xF000_0008;

    /**
     * V9 snapshot magic (item 122 — per-prefix AP-mode registry). V9 appends after V8:
     * [magic_v9][apPrefixCount][per-entry: writeUTF(prefix) + [1]strategyOrdinal].
     * V8 and earlier snapshots restore with empty AP-mode registry.
     */
    private static final int SNAPSHOT_V9_MAGIC = 0xF000_0009;


    @Override
    public byte[] takeSnapshot() {
        long approxBytes = storeSizeBytes();
        if (approxBytes >= STORE_SIZE_WARN_BYTES) {
            log.warn("KV store size ~%d MiB is approaching the 2 GiB snapshot limit — "
                + "increase snapshot frequency or reduce store size to avoid snapshot failure",
                approxBytes / (1024 * 1024));
        }
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        // Item 31 — gzip the snapshot body. We wrap in GZIPOutputStream before the
        // DataOutputStream so the entire v2 frame is compressed. installSnapshot detects
        // the gzip magic bytes (0x1F 0x8B) and decompresses before parsing, making this
        // fully backward-compatible with old uncompressed snapshots.
        try (GZIPOutputStream gzip = new GZIPOutputStream(baos);
             DataOutputStream dos  = new DataOutputStream(gzip)) {
            Map<String, byte[]> snapshot = Map.copyOf(store);
            // v2: [magic][kv count][kv...][session count][session...][ttl count][ttl...]
            // Exclude internal chunk-staging keys from the snapshot (item 133): the
            // manifest always assembles chunks into the real key before the snapshot
            // boundary in normal operation. Defensive exclusion avoids persisting
            // orphaned chunk entries that could never be assembled after recovery.
            Map<String, byte[]> snapshotFiltered = new java.util.LinkedHashMap<>();
            for (Map.Entry<String, byte[]> e : snapshot.entrySet()) {
                if (!e.getKey().startsWith(CHUNK_KEY_PREFIX)) {
                    snapshotFiltered.put(e.getKey(), e.getValue());
                }
            }
            dos.writeInt(SNAPSHOT_V2_MAGIC);
            dos.writeInt(snapshotFiltered.size());
            for (Map.Entry<String, byte[]> e : snapshotFiltered.entrySet()) {
                dos.writeUTF(e.getKey());
                dos.writeInt(e.getValue().length);
                dos.write(e.getValue());
            }
            // Dedup sessions, written in insertion order so a restored replica keeps the
            // same eviction order. The result is null|Boolean, encoded as one tag byte.
            dos.writeInt(sessions.size());
            for (Map.Entry<String, Session> e : sessions.entrySet()) {
                dos.writeUTF(e.getKey());
                dos.writeLong(e.getValue().lastSeq());
                dos.writeByte(resultTag(e.getValue().lastResult()));
            }
            // TTL expiry entries (item 34)
            Map<String, Long> expSnapshot = Map.copyOf(keyExpiry);
            dos.writeInt(expSnapshot.size());
            for (Map.Entry<String, Long> e : expSnapshot.entrySet()) {
                dos.writeUTF(e.getKey());
                dos.writeLong(e.getValue());
            }
            // V3 section: key metadata, write-once set, aliases (items 65/150/151)
            dos.writeInt(SNAPSHOT_V3_MAGIC);
            // keyCreatedAt
            Map<String, Long> caSnap = Map.copyOf(keyCreatedAt);
            dos.writeInt(caSnap.size());
            for (Map.Entry<String, Long> e : caSnap.entrySet()) {
                dos.writeUTF(e.getKey());
                dos.writeLong(e.getValue());
            }
            // keyVersion
            Map<String, Long> kvSnap = Map.copyOf(keyVersion);
            dos.writeInt(kvSnap.size());
            for (Map.Entry<String, Long> e : kvSnap.entrySet()) {
                dos.writeUTF(e.getKey());
                dos.writeLong(e.getValue());
            }
            // writeOnceKeys
            String[] woKeys = writeOnceKeys.toArray(new String[0]);
            dos.writeInt(woKeys.length);
            for (String k : woKeys) {
                dos.writeUTF(k);
            }
            // aliases
            Map<String, String> aliasSnap = Map.copyOf(aliases);
            dos.writeInt(aliasSnap.size());
            for (Map.Entry<String, String> e : aliasSnap.entrySet()) {
                dos.writeUTF(e.getKey());
                dos.writeUTF(e.getValue());
            }
            // V4 section: first-class client sessions (item 144)
            dos.writeInt(SNAPSHOT_V4_MAGIC);
            List<ClientSession> sessSnap = new ArrayList<>(clientSessions.values());
            dos.writeInt(sessSnap.size());
            for (ClientSession s : sessSnap) {
                dos.writeUTF(s.sessionId());
                dos.writeLong(s.ttlMs());
                dos.writeLong(s.createdAtIndex());
                dos.writeLong(s.lastHeartbeatMs());
            }
            // V5 section: secondary index definitions and data (item 138)
            dos.writeInt(SNAPSHOT_V5_MAGIC);
            List<IndexDefinition> defSnap = new ArrayList<>(indexDefs.values());
            dos.writeInt(defSnap.size());
            for (IndexDefinition def : defSnap) {
                dos.writeUTF(def.name());
                dos.writeUTF(def.keyPrefix());
                dos.writeUTF(def.fieldName());
            }
            dos.writeInt(defSnap.size());
            for (IndexDefinition def : defSnap) {
                dos.writeUTF(def.name());
                ConcurrentMap<String, Set<String>> fieldMap = indexData.get(def.name());
                if (fieldMap == null || fieldMap.isEmpty()) { dos.writeInt(0); continue; }
                dos.writeInt(fieldMap.size());
                for (Map.Entry<String, Set<String>> fe : fieldMap.entrySet()) {
                    dos.writeUTF(fe.getKey());
                    Set<String> keys = fe.getValue();
                    dos.writeInt(keys.size());
                    for (String k : keys) dos.writeUTF(k);
                }
            }
            // V6 section: JSON-typed keys (item 139)
            dos.writeInt(SNAPSHOT_V6_MAGIC);
            String[] jkeys = jsonKeys.toArray(new String[0]);
            dos.writeInt(jkeys.length);
            for (String k : jkeys) {
                dos.writeUTF(k);
            }
            // V7 section: content-addressable blob store (item 131)
            dos.writeInt(SNAPSHOT_V7_MAGIC);
            Map<String, byte[]>  blobSnap    = Map.copyOf(blobs);
            Map<String, Integer> blobRefSnap = Map.copyOf(blobRefs);
            dos.writeInt(blobSnap.size());
            for (Map.Entry<String, byte[]> e : blobSnap.entrySet()) {
                dos.writeUTF(e.getKey());
                dos.writeInt(e.getValue().length);
                dos.write(e.getValue());
                dos.writeInt(blobRefSnap.getOrDefault(e.getKey(), 0));
            }
            // V8 section: MVCC per-key version history (item 48)
            dos.writeInt(SNAPSHOT_V8_MAGIC);
            dos.writeLong(revision.get()); // snapshot applied index → mvccMinRevision on restore
            Map<String, ConcurrentSkipListMap<Long, byte[]>> mvccSnap =
                new java.util.HashMap<>(mvccHistory);
            mvccSnap.keySet().removeIf(k -> k.startsWith(CHUNK_KEY_PREFIX));
            dos.writeInt(mvccSnap.size());
            for (Map.Entry<String, ConcurrentSkipListMap<Long, byte[]>> e : mvccSnap.entrySet()) {
                dos.writeUTF(e.getKey());
                ConcurrentSkipListMap<Long, byte[]> hist = e.getValue();
                dos.writeInt(hist.size());
                for (Map.Entry<Long, byte[]> ve : hist.entrySet()) {
                    dos.writeLong(ve.getKey());
                    byte[] val = ve.getValue();
                    if (val == MVCC_TOMBSTONE) {
                        dos.writeInt(-1); // tombstone sentinel
                    } else {
                        dos.writeInt(val.length);
                        dos.write(val);
                    }
                }
            }
            // V9 section: per-prefix AP-mode consistency configurations (item 122)
            dos.writeInt(SNAPSHOT_V9_MAGIC);
            java.util.Collection<ApModeRegistry.ApPrefixEntry> apPrefixes = apModeRegistry.allPrefixes();
            dos.writeInt(apPrefixes.size());
            for (ApModeRegistry.ApPrefixEntry entry : apPrefixes) {
                dos.writeUTF(entry.prefix());
                dos.writeByte(entry.strategy().ordinal());
            }
        } catch (IOException e) {
            throw new UncheckedIOException("snapshot serialization failed", e);
        }
        return baos.toByteArray();
    }

    /** Encodes a cached dedup result (null|Boolean) as a single tag byte. */
    private static int resultTag(Object result) {
        if (result == null) {
            return 0;
        }
        return ((Boolean) result) ? 2 : 1;
    }

    /** Decodes a dedup result tag byte back into null|Boolean. */
    private static Object resultFromTag(int tag) throws IOException {
        return switch (tag) {
            case 0 -> null;
            case 1 -> Boolean.FALSE;
            case 2 -> Boolean.TRUE;
            default -> throw new IOException("invalid dedup result tag: " + tag);
        };
    }

    @Override
    public void installSnapshot(byte[] snapshot) {
        if (snapshot == null || snapshot.length == 0) {
            ConcurrentNavigableMap<String, byte[]> previous = store;
            store    = new ConcurrentSkipListMap<>();
            keyExpiry = new ConcurrentSkipListMap<>();
            sessions.clear();
            keyCreatedAt.clear();
            keyVersion.clear();
            writeOnceKeys.clear();
            aliases.clear();
            keyHistory.clear();
            clientSessions.clear();
            indexDefs.clear();
            indexData.clear();
            indexedKeyFields.clear();
            jsonKeys.clear(); // item 139
            blobs.clear();
            blobRefs.clear();
            // Item 48 — MVCC cleared on empty snapshot; minRevision stays 0
            mvccHistory.clear();
            mvccMinRevision = 0L;
            notifyChangedWatchedKeys(previous);
            return;
        }
        // Decode into a fresh map first, then publish it with a single volatile
        // reference swap. Mutating the live store in place (clear + putAll) would
        // expose concurrent readers to a transient window where every key appears
        // absent — spurious 404s on stale/follower reads during install — and would
        // destroy current state if the snapshot turned out to be malformed partway.
        ConcurrentNavigableMap<String, byte[]> restored         = new ConcurrentSkipListMap<>();
        ConcurrentNavigableMap<String, Long>   restoredExpiry   = new ConcurrentSkipListMap<>();
        LinkedHashMap<String, Session>         restoredSessions  = new LinkedHashMap<>();
        Map<String, Long>                       restoredCreatedAt      = new java.util.HashMap<>();
        Map<String, Long>                       restoredVersion        = new java.util.HashMap<>();
        Set<String>                             restoredWriteOnce      = new java.util.HashSet<>();
        Map<String, String>                     restoredAliases        = new java.util.HashMap<>();
        Map<String, ClientSession>              restoredClientSessions = new java.util.HashMap<>();
        Map<String, IndexDefinition>            restoredIndexDefs      = new java.util.HashMap<>();
        Map<String, Map<String, Set<String>>>   restoredIndexData      = new java.util.HashMap<>();
        Set<String>                             restoredJsonKeys       = new java.util.HashSet<>();
        Map<String, byte[]>                                        restoredBlobs    = new java.util.HashMap<>();
        Map<String, Integer>                                       restoredBlobRefs = new java.util.HashMap<>();
        Map<String, ConcurrentSkipListMap<Long, byte[]>>          restoredMvcc     = new java.util.HashMap<>();
        long[]                                                     restoredMvccMin  = {0L};
        java.util.Collection<ApModeRegistry.ApPrefixEntry>         restoredApPrefixes = new java.util.ArrayList<>();
        try {
            // Item 31 — detect gzip magic (first 2 bytes 0x1F 0x8B) and decompress.
            // Uncompressed legacy snapshots start with the v2 magic int 0xF000_0002 or
            // a non-negative entry count; neither begins with 0x1F 0x8B.
            InputStream raw = new ByteArrayInputStream(snapshot);
            DataInputStream in;
            if (snapshot.length >= 2
                    && (snapshot[0] & 0xFF) == 0x1F && (snapshot[1] & 0xFF) == 0x8B) {
                in = new DataInputStream(new GZIPInputStream(raw));
            } else {
                in = new DataInputStream(raw);
            }
            int first = in.readInt();
            boolean v2 = first == SNAPSHOT_V2_MAGIC;
            // v2 carries the KV count in the next int; legacy snapshots put it first.
            int count = v2 ? in.readInt() : first;
            // Sanity-check the entry count. For uncompressed snapshots we can use
            // available() as a tight bound; for gzip streams available() returns 1
            // (not actual bytes), so we only reject clearly impossible values.
            if (count < 0 || count > 100_000_000) {
                throw new IOException("invalid snapshot entry count: " + count);
            }
            for (int i = 0; i < count; i++) {
                String key   = in.readUTF();
                byte[] value = readBlob(in);
                restored.put(key, value);
            }
            if (v2) {
                int sessionCount = in.readInt();
                if (sessionCount < 0 || sessionCount > MAX_SESSIONS + 1) {
                    throw new IOException("invalid session count: " + sessionCount);
                }
                for (int i = 0; i < sessionCount; i++) {
                    String clientId = in.readUTF();
                    long   lastSeq  = in.readLong();
                    Object result   = resultFromTag(in.readUnsignedByte());
                    restoredSessions.put(clientId, new Session(lastSeq, result));
                }
                // TTL expiry section (item 34) — may be absent in older v2 snapshots.
                // Use a try/EOFException pattern: if no bytes remain (EOF), silently skip.
                try {
                    int ttlCount = in.readInt();
                    if (ttlCount == SNAPSHOT_V3_MAGIC) {
                        // V3 section follows immediately (no TTL section in this snapshot)
                        restoreV3Section(in, restoredCreatedAt, restoredVersion,
                            restoredWriteOnce, restoredAliases);
                        try {
                            int v4Marker = in.readInt();
                            if (v4Marker == SNAPSHOT_V4_MAGIC) {
                                restoreV4Section(in, restoredClientSessions);
                                int v5Marker = in.readInt();
                                if (v5Marker == SNAPSHOT_V5_MAGIC) {
                                    restoreV5Section(in, restoredIndexDefs, restoredIndexData);
                                    try {
                                        int v6Marker = in.readInt();
                                        if (v6Marker == SNAPSHOT_V6_MAGIC) {
                                            restoreV6Section(in, restoredJsonKeys);
                                            try {
                                                int v7Marker = in.readInt();
                                                if (v7Marker == SNAPSHOT_V7_MAGIC) {
                                                    restoreV7Section(in, restoredBlobs, restoredBlobRefs);
                                                    try {
                                                        int v8Marker = in.readInt();
                                                        if (v8Marker == SNAPSHOT_V8_MAGIC) {
                                                            restoreV8Section(in, restoredMvcc, restoredMvccMin);
                                                            try {
                                                                int v9Marker = in.readInt();
                                                                if (v9Marker == SNAPSHOT_V9_MAGIC) {
                                                                    restoreV9Section(in, restoredApPrefixes);
                                                                }
                                                            } catch (EOFException ignored) { /* no V9 */ }
                                                        }
                                                    } catch (EOFException ignored) { /* no V8 section */ }
                                                }
                                            } catch (EOFException ignored) { /* no V7 section */ }
                                        }
                                    } catch (EOFException ignored) { /* no V6 section */ }
                                }
                            } else if (v4Marker == SNAPSHOT_V5_MAGIC) {
                                restoreV5Section(in, restoredIndexDefs, restoredIndexData);
                                try {
                                    int v6Marker = in.readInt();
                                    if (v6Marker == SNAPSHOT_V6_MAGIC) {
                                        restoreV6Section(in, restoredJsonKeys);
                                        try {
                                            int v7Marker = in.readInt();
                                            if (v7Marker == SNAPSHOT_V7_MAGIC) {
                                                restoreV7Section(in, restoredBlobs, restoredBlobRefs);
                                                try {
                                                    int v8Marker = in.readInt();
                                                    if (v8Marker == SNAPSHOT_V8_MAGIC) {
                                                        restoreV8Section(in, restoredMvcc, restoredMvccMin);
                                                        try {
                                                            int v9Marker = in.readInt();
                                                            if (v9Marker == SNAPSHOT_V9_MAGIC) {
                                                                restoreV9Section(in, restoredApPrefixes);
                                                            }
                                                        } catch (EOFException ignored) { /* no V9 */ }
                                                    }
                                                } catch (EOFException ignored) { /* no V8 section */ }
                                            }
                                        } catch (EOFException ignored) { /* no V7 section */ }
                                    }
                                } catch (EOFException ignored) { /* no V6 section */ }
                            }
                        } catch (EOFException ignored) { /* older snapshot */ }
                    } else {
                        if (ttlCount < 0 || ttlCount > count + 1) {
                            ttlCount = 0;
                        }
                        for (int i = 0; i < ttlCount; i++) {
                            String key    = in.readUTF();
                            long   expiry = in.readLong();
                            restoredExpiry.put(key, expiry);
                        }
                        // Check for V3 magic after TTL section
                        try {
                            int v3Marker = in.readInt();
                            if (v3Marker == SNAPSHOT_V3_MAGIC) {
                                restoreV3Section(in, restoredCreatedAt, restoredVersion,
                                    restoredWriteOnce, restoredAliases);
                                try {
                                    int v4Marker = in.readInt();
                                    if (v4Marker == SNAPSHOT_V4_MAGIC) {
                                        restoreV4Section(in, restoredClientSessions);
                                        int v5Marker = in.readInt();
                                        if (v5Marker == SNAPSHOT_V5_MAGIC) {
                                            restoreV5Section(in, restoredIndexDefs, restoredIndexData);
                                            try {
                                                int v6Marker = in.readInt();
                                                if (v6Marker == SNAPSHOT_V6_MAGIC) {
                                                    restoreV6Section(in, restoredJsonKeys);
                                                    try {
                                                        int v7Marker = in.readInt();
                                                        if (v7Marker == SNAPSHOT_V7_MAGIC) {
                                                            restoreV7Section(in, restoredBlobs, restoredBlobRefs);
                                                            try {
                                                                int v8Marker = in.readInt();
                                                                if (v8Marker == SNAPSHOT_V8_MAGIC) {
                                                                    restoreV8Section(in, restoredMvcc, restoredMvccMin);
                                                                    try {
                                                                        int v9Marker = in.readInt();
                                                                        if (v9Marker == SNAPSHOT_V9_MAGIC) {
                                                                            restoreV9Section(in, restoredApPrefixes);
                                                                        }
                                                                    } catch (EOFException ignored) { /* no V9 */ }
                                                                }
                                                            } catch (EOFException ignored) { /* no V8 */ }
                                                        }
                                                    } catch (EOFException ignored) { /* no V7 */ }
                                                }
                                            } catch (EOFException ignored) { /* no V6 */ }
                                        }
                                    } else if (v4Marker == SNAPSHOT_V5_MAGIC) {
                                        restoreV5Section(in, restoredIndexDefs, restoredIndexData);
                                        try {
                                            int v6Marker = in.readInt();
                                            if (v6Marker == SNAPSHOT_V6_MAGIC) {
                                                restoreV6Section(in, restoredJsonKeys);
                                                try {
                                                    int v7Marker = in.readInt();
                                                    if (v7Marker == SNAPSHOT_V7_MAGIC) {
                                                        restoreV7Section(in, restoredBlobs, restoredBlobRefs);
                                                        try {
                                                            int v8Marker = in.readInt();
                                                            if (v8Marker == SNAPSHOT_V8_MAGIC) {
                                                                restoreV8Section(in, restoredMvcc, restoredMvccMin);
                                                                try {
                                                                    int v9Marker = in.readInt();
                                                                    if (v9Marker == SNAPSHOT_V9_MAGIC) {
                                                                        restoreV9Section(in, restoredApPrefixes);
                                                                    }
                                                                } catch (EOFException ignored) { /* no V9 */ }
                                                            }
                                                        } catch (EOFException ignored) { /* no V8 */ }
                                                    }
                                                } catch (EOFException ignored) { /* no V7 */ }
                                            }
                                        } catch (EOFException ignored) { /* no V6 */ }
                                    }
                                } catch (EOFException ignored) { /* older snapshot */ }
                            }
                        } catch (EOFException ignored) {
                            // older snapshot without v3 section — normal
                        }
                    }
                } catch (EOFException ignored) {
                    // older v2 snapshot without TTL or v3 section — normal
                }
            }
            in.close();
        } catch (IOException e) {
            throw new UncheckedIOException("snapshot restore failed", e);
        }
        ConcurrentNavigableMap<String, byte[]> previous = store;
        store     = restored;
        keyExpiry = restoredExpiry;
        // Replace the dedup table wholesale: the snapshot is an authoritative point-in-
        // time view, so any locally-tracked sessions below it are subsumed by it.
        sessions.clear();
        sessions.putAll(restoredSessions);
        // Replace metadata maps
        keyCreatedAt.clear();
        keyCreatedAt.putAll(restoredCreatedAt);
        keyVersion.clear();
        keyVersion.putAll(restoredVersion);
        writeOnceKeys.clear();
        writeOnceKeys.addAll(restoredWriteOnce);
        aliases.clear();
        aliases.putAll(restoredAliases);
        clientSessions.clear();
        clientSessions.putAll(restoredClientSessions);
        // Item 138 — restore secondary indexes
        indexDefs.clear();
        indexDefs.putAll(restoredIndexDefs);
        indexData.clear();
        for (Map.Entry<String, Map<String, Set<String>>> e : restoredIndexData.entrySet()) {
            ConcurrentMap<String, Set<String>> fieldMap = new ConcurrentHashMap<>();
            for (Map.Entry<String, Set<String>> fe : e.getValue().entrySet()) {
                Set<String> keySet = ConcurrentHashMap.newKeySet();
                keySet.addAll(fe.getValue());
                fieldMap.put(fe.getKey(), keySet);
            }
            indexData.put(e.getKey(), fieldMap);
        }
        indexedKeyFields.clear();
        for (Map.Entry<String, ConcurrentMap<String, Set<String>>> ie : indexData.entrySet()) {
            String indexName = ie.getKey();
            for (Map.Entry<String, Set<String>> fe : ie.getValue().entrySet()) {
                for (String key : fe.getValue()) {
                    indexedKeyFields.computeIfAbsent(key, k -> new ConcurrentHashMap<>()).put(indexName, fe.getKey());
                }
            }
        }
        // Item 139 — restore JSON-typed key set
        jsonKeys.clear();
        jsonKeys.addAll(restoredJsonKeys);
        // Item 50 — history is best-effort and not snapshotted; clear on restore.
        keyHistory.clear();
        // Item 131 — restore blob store
        blobs.clear();
        blobs.putAll(restoredBlobs);
        blobRefs.clear();
        blobRefs.putAll(restoredBlobRefs);
        // Item 48 — MVCC history: clear and restore. minRevision = snapshot's applied index
        // so queries below that boundary return 410 Gone.
        mvccHistory.clear();
        mvccHistory.putAll(restoredMvcc);
        mvccMinRevision = restoredMvccMin[0];
        // Item 122 — restore AP prefix registry
        apModeRegistry.restoreFromSnapshot(restoredApPrefixes);
        // If no blobs were saved (pre-V6 snapshot format), scan the restored store for
        // sentinel references to rebuild refcounts. Blob bytes are unavailable in this
        // case — GETs on those keys return null until new BLOB_PUT commands are applied.
        if (restoredBlobs.isEmpty()) {
            for (byte[] v : store.values()) {
                if (v != null && v.length > BLOB_SENTINEL_BYTES.length) {
                    boolean isSentinel = true;
                    for (int i = 0; i < BLOB_SENTINEL_BYTES.length; i++) {
                        if (v[i] != BLOB_SENTINEL_BYTES[i]) { isSentinel = false; break; }
                    }
                    if (isSentinel) {
                        String hashHex = new String(v, BLOB_SENTINEL_BYTES.length,
                            v.length - BLOB_SENTINEL_BYTES.length,
                            java.nio.charset.StandardCharsets.UTF_8);
                        blobRefs.merge(hashHex, 1, Integer::sum);
                    }
                }
            }
        }
        notifyChangedWatchedKeys(previous);
    }

    private static void restoreV3Section(DataInputStream in,
                                          Map<String, Long> restoredCreatedAt,
                                          Map<String, Long> restoredVersion,
                                          Set<String>       restoredWriteOnce,
                                          Map<String, String> restoredAliases)
            throws IOException {
        int caCount = in.readInt();
        for (int i = 0; i < caCount; i++) {
            restoredCreatedAt.put(in.readUTF(), in.readLong());
        }
        int kvCount = in.readInt();
        for (int i = 0; i < kvCount; i++) {
            restoredVersion.put(in.readUTF(), in.readLong());
        }
        int woCount = in.readInt();
        for (int i = 0; i < woCount; i++) {
            restoredWriteOnce.add(in.readUTF());
        }
        int aliasCount = in.readInt();
        for (int i = 0; i < aliasCount; i++) {
            restoredAliases.put(in.readUTF(), in.readUTF());
        }
    }

    private static void restoreV4Section(DataInputStream in, Map<String, ClientSession> dest) throws IOException {
        int sessionCount = in.readInt();
        if (sessionCount < 0 || sessionCount > 10_000_000) throw new IOException("invalid v4 session count: " + sessionCount);
        for (int i = 0; i < sessionCount; i++) {
            String sessionId = in.readUTF();
            long ttlMs = in.readLong();
            long createdAtIndex = in.readLong();
            long lastHeartbeat = in.readLong();
            dest.put(sessionId, new ClientSession(sessionId, ttlMs, createdAtIndex, lastHeartbeat));
        }
    }

    private static void restoreV5Section(DataInputStream in,
                                          Map<String, IndexDefinition> restoredIndexDefs,
                                          Map<String, Map<String, Set<String>>> restoredIndexData)
            throws IOException {
        int defCount = in.readInt();
        if (defCount < 0 || defCount > 100_000) throw new IOException("invalid index def count: " + defCount);
        for (int i = 0; i < defCount; i++) {
            String name = in.readUTF();
            String keyPrefix = in.readUTF();
            String fieldName = in.readUTF();
            restoredIndexDefs.put(name, new IndexDefinition(name, keyPrefix, fieldName));
        }
        int dataCount = in.readInt();
        if (dataCount < 0 || dataCount > 100_000) throw new IOException("invalid index data count: " + dataCount);
        for (int i = 0; i < dataCount; i++) {
            String indexName = in.readUTF();
            int fieldCount = in.readInt();
            if (fieldCount < 0 || fieldCount > 10_000_000) throw new IOException("invalid field count: " + fieldCount);
            Map<String, Set<String>> fieldMap = new java.util.HashMap<>();
            for (int j = 0; j < fieldCount; j++) {
                String fieldValue = in.readUTF();
                int keyCount = in.readInt();
                if (keyCount < 0 || keyCount > 10_000_000) throw new IOException("invalid key count: " + keyCount);
                Set<String> keys = new java.util.HashSet<>();
                for (int k = 0; k < keyCount; k++) keys.add(in.readUTF());
                fieldMap.put(fieldValue, keys);
            }
            restoredIndexData.put(indexName, fieldMap);
        }
    }

    /** Restores the V6 section: the set of JSON-typed keys (item 139). */
    private static void restoreV6Section(DataInputStream in, Set<String> dest) throws IOException {
        int count = in.readInt();
        if (count < 0 || count > 10_000_000) {
            throw new IOException("invalid V6 json key count: " + count);
        }
        for (int i = 0; i < count; i++) {
            dest.add(in.readUTF());
        }
    }

    /** Restores the V7 section: content-addressable blob store (item 131). */
    private static void restoreV7Section(DataInputStream in,
                                          Map<String, byte[]>  restoredBlobs,
                                          Map<String, Integer> restoredBlobRefs) throws IOException {
        int blobCount = in.readInt();
        if (blobCount < 0 || blobCount > 100_000_000) {
            throw new IOException("invalid blob count: " + blobCount);
        }
        for (int i = 0; i < blobCount; i++) {
            String hashHex = in.readUTF();
            int len = in.readInt();
            if (len < 0 || len > MAX_BLOB_LEN) {
                throw new IOException("invalid blob byte length: " + len);
            }
            byte[] bytes = new byte[len];
            in.readFully(bytes);
            int refCount = in.readInt();
            restoredBlobs.put(hashHex, bytes);
            if (refCount > 0) {
                restoredBlobRefs.put(hashHex, refCount);
            }
        }
    }

    /** Restores the V8 section: MVCC per-key version history (item 48). */
    private static void restoreV8Section(DataInputStream in,
                                          Map<String, ConcurrentSkipListMap<Long, byte[]>> dest,
                                          long[] minRevision) throws IOException {
        minRevision[0] = in.readLong();
        int keyCount = in.readInt();
        if (keyCount < 0 || keyCount > 100_000_000) {
            throw new IOException("invalid V8 mvcc key count: " + keyCount);
        }
        for (int i = 0; i < keyCount; i++) {
            String key = in.readUTF();
            int entryCount = in.readInt();
            if (entryCount < 0 || entryCount > 100_000) {
                throw new IOException("invalid V8 mvcc entry count: " + entryCount);
            }
            ConcurrentSkipListMap<Long, byte[]> hist = new ConcurrentSkipListMap<>();
            for (int j = 0; j < entryCount; j++) {
                long idx = in.readLong();
                int len = in.readInt();
                byte[] val;
                if (len == -1) {
                    val = MVCC_TOMBSTONE;
                } else if (len < 0 || len > MAX_BLOB_LEN) {
                    throw new IOException("invalid V8 mvcc value length: " + len);
                } else {
                    val = new byte[len];
                    in.readFully(val);
                }
                hist.put(idx, val);
            }
            dest.put(key, hist);
        }
    }

    /** Restores the V9 section: per-prefix AP-mode consistency configurations (item 122). */
    private static void restoreV9Section(DataInputStream in,
                                         java.util.Collection<ApModeRegistry.ApPrefixEntry> dest) throws IOException {
        int count = in.readInt();
        if (count < 0 || count > 10_000_000) {
            throw new IOException("invalid V9 AP prefixes count: " + count);
        }
        for (int i = 0; i < count; i++) {
            String prefix = in.readUTF();
            byte strategyOrd = in.readByte();
            if (strategyOrd < 0 || strategyOrd >= ApModeRegistry.MergeStrategy.values().length) {
                throw new IOException("invalid AP strategy ordinal: " + strategyOrd);
            }
            ApModeRegistry.MergeStrategy strategy = ApModeRegistry.MergeStrategy.values()[strategyOrd];
            dest.add(new ApModeRegistry.ApPrefixEntry(prefix, strategy));
        }
    }

    /**
     * After a snapshot install, fire watch events only for keys whose value actually
     * changed. Completing a watcher with an identical value would be a phantom event:
     * the client sees a "change" but nothing changed, which breaks edge-triggered logic
     * and causes spurious deleted=true events for keys absent both before and after.
     */
    private void notifyChangedWatchedKeys(Map<String, byte[]> before) {
        long rev = revision.get();
        for (String key : List.copyOf(watchers.keySet())) {
            byte[] bv = before.get(key);
            byte[] av = store.get(key);
            if (!Arrays.equals(bv, av)) {
                notifyChange(key, av, av == null, rev);
            }
        }
    }

    private void applyScriptRun(DataInputStream in, long rev) throws IOException {
        String script = in.readUTF();
        java.util.Map<String, byte[]> scriptMap = new java.util.AbstractMap<>() {
            @Override
            public byte[] get(Object key) {
                return store.get(key);
            }

            @Override
            public byte[] put(String key, byte[] value) {
                byte[] old = store.get(key);
                boolean isNew = old == null;
                byte[] compressed = compressIfNeeded(value);
                store.put(key, compressed);
                dirtyKeys.add(key);
                updateMetadata(key, rev, isNew, false);
                mutate(key, value, false, rev);
                return old;
            }

            @Override
            public byte[] remove(Object key) {
                if (!(key instanceof String k)) return null;
                byte[] old = store.get(k);
                if (old != null) {
                    store.remove(k);
                    dirtyKeys.add(k);
                    updateMetadata(k, rev, false, true);
                    mutate(k, null, true, rev);
                }
                return old;
            }

            @Override
            public java.util.Set<Entry<String, byte[]>> entrySet() {
                return store.entrySet();
            }
        };

        io.kronos.server.script.ScriptEngine.execute(script, scriptMap);
    }

    // -----------------------------------------------------------------------
    // Item 122 — per-prefix AP-mode consistency apply methods
    // -----------------------------------------------------------------------

    /**
     * Registers a key prefix as AP-mode. Persisted through Raft (this method is called
     * on the apply thread). Strategy byte: 0=LWW, 1=G_COUNTER, 2=OR_SET.
     */
    private void applyApModeRegister(DataInputStream in) throws IOException {
        String prefix   = in.readUTF();
        byte   strategy = in.readByte();
        ApModeRegistry.MergeStrategy ms = switch (strategy) {
            case 0  -> ApModeRegistry.MergeStrategy.LWW;
            case 1  -> ApModeRegistry.MergeStrategy.G_COUNTER;
            case 2  -> ApModeRegistry.MergeStrategy.OR_SET;
            default -> ApModeRegistry.MergeStrategy.LWW;
        };
        apModeRegistry.registerApPrefix(prefix, ms);
    }

    /**
     * Deregisters a key prefix from AP-mode. Called on the apply thread.
     */
    private void applyApModeDeregister(DataInputStream in) throws IOException {
        String prefix = in.readUTF();
        apModeRegistry.deregisterApPrefix(prefix);
    }

    /**
     * Applies a CRDT merge batch — the leader's flush of AP-mode writes into the
     * Raft log. Semantically equivalent to a BATCH PUT but the values have already
     * been CRDT-merged by {@link ApModeRegistry#drainAndMerge}. Called on the apply thread.
     */
    private void applyCrdtMerge(DataInputStream in, long rev) throws IOException {
        int count = in.readInt();
        if (count < 0 || count > MAX_BATCH_OPS) {
            throw new IOException("invalid CRDT merge op count: " + count);
        }
        for (int i = 0; i < count; i++) {
            String key   = in.readUTF();
            int    len   = in.readInt();
            if (len < 0 || len > MAX_BLOB_LEN) {
                throw new IOException("invalid CRDT merge value length: " + len);
            }
            byte[] value = new byte[len];
            in.readFully(value);
            // Apply as a standard PUT (replicated, ordered, deterministic)
            boolean isNew = !store.containsKey(key);
            store.put(key, compressIfNeeded(value));
            dirtyKeys.add(key);
            updateMetadata(key, rev, isNew, false);
            mutate(key, value, false, rev);
            recordHistory(key, rev, "crdt_merge", value);
        }
    }

    /**
     * A first-class replicated client session. All fields are immutable; updated by
     * replacing the entry in {@link #clientSessions}. Mutated only on the raft apply
     * thread (in {@link #applySessionCreate} / {@link #applySessionHeartbeat} /
     * {@link #applySessionExpire}), so it is byte-identical on every replica.
     */
    public record ClientSession(String sessionId, long ttlMs, long createdAtIndex,
                                long lastHeartbeatMs) {}

    /** One client's dedup state: the highest seq applied and its cached result. */
    private record Session(long lastSeq, Object lastResult) { }

    public record PublishEvent(String topic, byte[] message, long rev) {
        public PublishEvent(String topic, byte[] message, long rev) {
            this.topic   = topic;
            this.message = message == null ? new byte[0] : message.clone();
            this.rev     = rev;
        }
        @Override public byte[] message() { return message.clone(); }
    }

    public record IndexDefinition(String name, String keyPrefix, String fieldName) { }

    /**
     * One entry in a key's best-effort mutation history. History is node-local and
     * not replicated — it is cleared on snapshot restore (compaction boundary).
     */
    public record HistoryEntry(long rev, String op, byte[] value) {
        public HistoryEntry {
            value = value == null ? null : value.clone();
        }
        /** Returns a defensive copy; null for delete entries. */
        @Override
        public byte[] value() { return value == null ? null : value.clone(); }
    }

    /** One observed change to a watched key. {@code value} is null when deleted. */
    public record WatchEvent(String key, byte[] value, long rev, boolean deleted) {

        public WatchEvent(String key, byte[] value, long rev, boolean deleted) {
            this.key     = key;
            this.value   = value == null ? null : value.clone();
            this.rev     = rev;
            this.deleted = deleted;
        }

        @Override
        public byte[] value() {
            return value == null ? null : value.clone();
        }
    }
}
