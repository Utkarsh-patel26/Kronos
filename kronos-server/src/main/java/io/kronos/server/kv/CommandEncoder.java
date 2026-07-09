package io.kronos.server.kv;

import java.io.*;
import java.util.List;
import java.util.Objects;

/**
 * Encodes client KV operations into the compact binary format stored in Raft log entries.
 *
 * <h3>Versioning (Issue 242)</h3>
 * Command type bytes are a permanent on-disk contract: WAL entries are re-decoded
 * during recovery and follower catch-up, so changing a type's byte-level meaning
 * silently corrupts replay on any node that has the old encoding in its WAL.
 *
 * <p>The {@link #VERSIONED_HEADER} byte ({@code 0xFF}) prefixes all new-format
 * commands, followed by a single {@link #CURRENT_VERSION} byte.  Legacy commands
 * (first byte 0x01–0xFE) carry an implicit encoding version of 1 and continue to
 * decode identically.  When a breaking semantic change to an existing type is
 * required, bump {@code CURRENT_VERSION}, add decoding logic for the old version,
 * and route the write path to the new version — old WAL entries remain decodable
 * under their recorded version.
 *
 * <p>Invariant: the meaning of any type byte below 0xFF within a given version MUST
 * NOT change.  Instead, introduce a new type or increment the version.
 *
 * <h3>Wire layout (legacy / version 1)</h3>
 * {@code [1 byte type] [key as writeUTF] [4-byte value length] [value bytes]}<br>
 * DELETE omits the value section; CAS writes expected then new value, each length-prefixed.
 * BATCH writes a 4-byte op count followed by that many PUT/DELETE sub-records; the whole
 * batch is one log entry, so the state machine applies it atomically.
 *
 * <h3>Wire layout (versioned / version 2+)</h3>
 * {@code [0xFF VERSIONED_HEADER] [1 byte version] [command bytes as above]}
 */
public final class CommandEncoder {

    /**
     * First byte of a versioned command. This value is outside the range of all
     * legacy type bytes (0x01–0x12) and is reserved forever as the version marker.
     * A command whose first byte equals this must be followed by a
     * {@link #CURRENT_VERSION} byte before the actual command bytes.
     */
    public static final byte VERSIONED_HEADER = (byte) 0xFF;

    /**
     * Current command encoding version. Increment when the byte-level semantics
     * of any existing type must change; add a decoder branch for the old version.
     * Version 1 represents the original unversioned encoding (legacy format); the
     * versioned header is emitted starting from version 2.
     */
    public static final byte CURRENT_VERSION = 0x01;

    static final byte PUT    = 0x01;
    static final byte DELETE = 0x02;
    static final byte CAS    = 0x03;
    static final byte BATCH  = 0x04;
    /**
     * Idempotency wrapper around an inner command (item 4 — client request dedup).
     * Layout: {@code [1 byte DEDUP][UTF clientId][8-byte seq][inner command bytes...]}.
     * This is an additive command type: historical un-wrapped entries (types 0x01–0x04)
     * still decode and apply exactly as before, so the on-disk WAL/snapshot contract is
     * preserved and no command's byte-level meaning changes (cf. item 242). A retried
     * write carrying a {@code (clientId, seq)} already applied is recognised at apply
     * time and returns the cached result instead of re-applying the inner mutation.
     */
    static final byte DEDUP  = 0x05;
    /**
     * Atomic counter increment (item 60). Layout: {@code [1 byte INCR][UTF key][8-byte delta]}.
     * The state machine reads the key's current decimal value (absent = 0), adds the signed
     * delta, and stores the result as a decimal string — a serial, race-free read-modify-write
     * that CAS retry loops previously had to emulate. Applying it returns the new value.
     */
    static final byte INCR    = 0x06;

    /**
     * Guarded transaction (item 35). Layout:
     * {@code [1 byte TXN][4 int compareCount][compares...][4 int opCount][ops...]}.
     * Each compare: {@code [1 byte sentinel][UTF key][4 int expectedLen][expected bytes]}.
     * A compare with {@code expectedLen == -1} means "key must be absent".
     * Ops use the same sub-record layout as {@link #BATCH}. If all compares pass,
     * the ops are applied atomically; otherwise the entry is a no-op. Applying
     * returns {@link Boolean#TRUE} when the ops ran, {@link Boolean#FALSE} if not.
     */
    static final byte TXN     = 0x07;

    /**
     * Key-value write with a TTL (item 34). Layout:
     * {@code [1 byte TTL_PUT][UTF key][4 int valueLen][value bytes][8 long expiryEpochMs]}.
     * Expired keys return null on read (lazy expiry); the key remains in storage until
     * a leader proposes a DELETE or a new write refreshes the TTL.
     */
    static final byte TTL_PUT = 0x08;

    /**
     * Atomically reads and replaces a key's value (item 141 — GetAndSet). Layout:
     * {@code [1 byte GET_SET][UTF key][4 int valueLen][value bytes]}.
     * The state machine stores the new value and returns the prior value (null if absent).
     */
    static final byte GET_SET = 0x09;

    /**
     * Atomically reads and removes a key (item 141 — GetAndDelete). Layout:
     * {@code [1 byte GET_DEL][UTF key]}.
     * The state machine removes the key and returns the prior value (null if absent).
     */
    static final byte GET_DEL = 0x0A;

    /**
     * Write-once put (item 151). Layout: {@code [1 byte WRITE_ONCE_PUT][UTF key][4 int valueLen][value bytes]}.
     * The key is written only if it is absent AND not already write-once protected.
     * Returns {@link Boolean#TRUE} on success, {@link Boolean#FALSE} if the key exists.
     */
    static final byte WRITE_ONCE_PUT = 0x0B;

    /**
     * Key alias (symlink-style, item 150). Layout:
     * {@code [1 byte ALIAS][UTF aliasKey][UTF targetKey]}.
     * An empty {@code targetKey} removes the alias. Reading the alias key returns
     * the target key's value when no direct value is stored under the alias.
     */
    static final byte ALIAS = 0x0C;

    /** Append to a list stored at key (item 56). Layout: {@code [1 byte LIST_PUSH][UTF key][4 int len][bytes]}. */
    static final byte LIST_PUSH = 0x0D;

    /** Pop the head of a list stored at key. Layout: {@code [1 byte LIST_POP][UTF key]}. */
    static final byte LIST_POP = 0x0E;

    /** Soft-delete: move value to /trash/{key} with a retention TTL. Layout: {@code [1 byte SOFT_DELETE][UTF key][8 long retentionMs]}. */
    static final byte SOFT_DELETE = 0x0F;

    /** Append bytes to an existing value. Layout: {@code [1 byte APPEND][UTF key][4 int len][suffix bytes]}. */
    static final byte APPEND = 0x10;

    /** Write with session binding — deleted when the session expires. Layout: {@code [1 byte EPHEMERAL_PUT][UTF key][4 int len][value][UTF sessionId]}. */
    static final byte EPHEMERAL_PUT = 0x11;

    /** Extended guarded transaction with richer guard types. Layout: {@code [1 byte TXN2][4 int guardCount][guards...][4 int opCount][ops...]}. */
    static final byte TXN2 = 0x12;

    /**
     * Chunk data for a large-value write (item 133). Layout:
     * {@code [1 byte CHUNK_DATA][UTF manifestKey][4 int chunkIndex][4 int dataLen][data bytes]}.
     * The state machine stores this chunk under internal key "__chunk__/&lt;manifestKey&gt;/&lt;chunkIndex&gt;".
     */
    static final byte CHUNK_DATA = 0x13;

    /**
     * Finalises a chunked large-value write (item 133). Layout:
     * {@code [1 byte CHUNK_MANIFEST][UTF key][4 int totalChunks][8 long totalSize]}.
     * On apply, the state machine assembles all chunks under "__chunk__/&lt;key&gt;/*" into
     * the real key value, then deletes the chunk entries.
     */
    static final byte CHUNK_MANIFEST = 0x14;

    /**
     * Create a new first-class client session (item 144). Layout:
     * {@code [1 byte SESSION_CREATE][UTF sessionId][8 long ttlMs]}.
     */
    static final byte SESSION_CREATE = 0x20;

    /** Renew an existing session's TTL (item 144). Layout: {@code [1 byte SESSION_HEARTBEAT][UTF sessionId]}. */
    static final byte SESSION_HEARTBEAT = 0x21;

    /** Expire (remove) a session (item 144). Layout: {@code [1 byte SESSION_EXPIRE][UTF sessionId]}. */
    static final byte SESSION_EXPIRE = 0x22;

    /**
     * Create a secondary index definition (item 138). Layout:
     * {@code [1 byte INDEX_CREATE][UTF indexName][UTF keyPrefix][UTF fieldName]}.
     */
    static final byte INDEX_CREATE = 0x30;

    /** Drop a secondary index definition (item 138). Layout: {@code [1 byte INDEX_DROP][UTF indexName]}. */
    static final byte INDEX_DROP = 0x31;

    /**
     * Publish a message to a topic (item 153). Layout:
     * {@code [1 byte TOPIC_PUBLISH][UTF topicName][4 int msgLen][msgLen message bytes]}.
     */
    static final byte TOPIC_PUBLISH = 0x40;

    /**
     * JSON-typed put (item 139 — JSON document mode). Layout:
     * {@code [1 byte JSON_PUT][UTF key][4 int jsonLen][jsonLen utf-8 json bytes]}.
     * The value is pre-validated at the HTTP layer; malformed JSON must never be encoded.
     * Applied like a regular PUT but marks the key as JSON-typed in the state machine.
     */
    static final byte JSON_PUT = 0x50;

    /**
     * RFC-6902 JSON Patch (item 139 — JSON document mode). Layout:
     * {@code [1 byte JSON_PATCH][UTF key][4 int patchLen][patchLen utf-8 patch-array bytes]}.
     * Applied atomically on the Raft apply thread. Returns {@link Boolean#TRUE} when the
     * patch succeeds, {@link Boolean#FALSE} when the key is absent, not JSON-typed, or the
     * patch itself fails (operation is idempotent: no mutation occurs on failure).
     */
    static final byte JSON_PATCH = 0x51;

    /**
     * Store a value in the content-addressable blob store (item 131). Layout:
     * {@code [1 byte BLOB_PUT][UTF key][4 int hashLen][hashLen hash-hex bytes][4 int valueLen][valueLen value bytes]}.
     * The state machine stores the value in the blob map keyed by its SHA-256 hex digest,
     * increments the reference count, and sets the key's stored bytes to
     * {@code "__blob__:<hashHex>"} when the value length is at or above the dedup threshold.
     * Below-threshold values are stored directly (no sentinel prefix).
     */
    static final byte BLOB_PUT    = 0x60;

    /**
     * Remove a key and decrement the blob reference count (item 131). Layout:
     * {@code [1 byte BLOB_DELETE][UTF key]}.
     * If the reference count reaches zero, the blob is removed from the blob store.
     */
    static final byte BLOB_DELETE = 0x61;
    static final byte SCRIPT_RUN   = 0x70;

    /**
     * Register a key prefix for AP-mode consistency (Item 122). Layout:
     * {@code [1 byte AP_MODE_REGISTER][UTF prefix][1 byte strategy]}.
     * Strategy bytes: 0=LWW, 1=G_COUNTER, 2=OR_SET.
     */
    static final byte AP_MODE_REGISTER   = 0x78;

    /**
     * Deregister an AP-mode prefix (Item 122). Layout:
     * {@code [1 byte AP_MODE_DEREGISTER][UTF prefix]}.
     */
    static final byte AP_MODE_DEREGISTER = 0x79;

    /**
     * Flush CRDT-merged AP-mode writes into the Raft log (Item 122). Layout:
     * {@code [1 byte CRDT_MERGE][4 int count][count × (writeUTF(key) + 4-int-len + bytes)]}.
     */
    static final byte CRDT_MERGE = 0x7A;

    public static byte[] encodeScriptRun(String script) {
        return encode(dos -> {
            dos.writeByte(SCRIPT_RUN);
            dos.writeUTF(script);
        });
    }

    /** Encodes an AP_MODE_REGISTER command (Item 122). Strategy: 0=LWW, 1=G_COUNTER, 2=OR_SET. */
    public static byte[] encodeApModeRegister(String prefix, byte strategy) {
        return encode(dos -> {
            dos.writeByte(AP_MODE_REGISTER);
            dos.writeUTF(prefix);
            dos.writeByte(strategy);
        });
    }

    /** Encodes an AP_MODE_DEREGISTER command (Item 122). */
    public static byte[] encodeApModeDeregister(String prefix) {
        return encode(dos -> {
            dos.writeByte(AP_MODE_DEREGISTER);
            dos.writeUTF(prefix);
        });
    }

    /**
     * Encodes a CRDT_MERGE command: a batch of merged key-value pairs to commit
     * from the AP-mode pending queue into the Raft log (Item 122).
     */
    public static byte[] encodeCrdtMerge(java.util.Map<String, byte[]> mergedValues) {
        return encode(dos -> {
            dos.writeByte(CRDT_MERGE);
            dos.writeInt(mergedValues.size());
            for (java.util.Map.Entry<String, byte[]> e : mergedValues.entrySet()) {
                dos.writeUTF(e.getKey());
                dos.writeInt(e.getValue().length);
                dos.write(e.getValue());
            }
        });
    }

    private CommandEncoder() {}

    /** Encodes an atomic increment of {@code key} by the signed {@code delta} (item 60). */
    public static byte[] encodeIncr(String key, long delta) {
        return encode(dos -> {
            dos.writeByte(INCR);
            dos.writeUTF(key);
            dos.writeLong(delta);
        });
    }

    /**
     * Wraps an already-encoded inner command so the state machine can deduplicate a
     * retried client request. {@code seq} must be monotonic per {@code clientId}; the
     * state machine treats any {@code seq} not greater than the last one it applied for
     * that client as a duplicate and returns the cached result without re-applying.
     */
    public static byte[] encodeDedup(String clientId, long seq, byte[] inner) {
        if (clientId == null || clientId.isEmpty()) {
            throw new IllegalArgumentException("clientId must be non-empty");
        }
        if (inner == null || inner.length == 0) {
            throw new IllegalArgumentException("inner command must be non-empty");
        }
        return encode(dos -> {
            dos.writeByte(DEDUP);
            dos.writeUTF(clientId);
            dos.writeLong(seq);
            dos.write(inner);
        });
    }

    public static byte[] encodePut(String key, byte[] value) {
        return encode(dos -> {
            dos.writeByte(PUT);
            dos.writeUTF(key);
            dos.writeInt(value.length);
            dos.write(value);
        });
    }

    public static byte[] encodeDelete(String key) {
        return encode(dos -> {
            dos.writeByte(DELETE);
            dos.writeUTF(key);
        });
    }

    public static byte[] encodeCas(String key, byte[] expected, byte[] newValue) {
        return encode(dos -> {
            dos.writeByte(CAS);
            dos.writeUTF(key);
            dos.writeInt(expected.length);
            dos.write(expected);
            dos.writeInt(newValue.length);
            dos.write(newValue);
        });
    }

    /**
     * Encodes a multi-op batch into a single command. Because the batch travels as one
     * Raft log entry, all of its operations commit — and are applied — together.
     */
    public static byte[] encodeBatch(List<BatchOp> ops) {
        if (ops.isEmpty()) {
            throw new IllegalArgumentException("batch must contain at least one op");
        }
        return encode(dos -> {
            dos.writeByte(BATCH);
            dos.writeInt(ops.size());
            for (BatchOp op : ops) {
                dos.writeByte(op.type());
                dos.writeUTF(op.key());
                if (op.type() == PUT) {
                    dos.writeInt(op.value().length);
                    dos.write(op.value());
                }
            }
        });
    }

    /**
     * Encodes a guarded transaction: all compares are evaluated; if every compare
     * passes the ops are applied atomically (item 35). An empty compare list always
     * passes (unconditional transaction). Returns {@link Boolean#TRUE} on apply,
     * {@link Boolean#FALSE} on compare failure.
     */
    public static byte[] encodeTxn(List<TxnCompare> compares, List<BatchOp> ops) {
        Objects.requireNonNull(compares, "compares");
        if (ops == null || ops.isEmpty()) {
            throw new IllegalArgumentException("txn ops must not be empty");
        }
        return encode(dos -> {
            dos.writeByte(TXN);
            dos.writeInt(compares.size());
            for (TxnCompare cmp : compares) {
                dos.writeUTF(cmp.key());
                if (cmp.expectedValue() == null) {
                    // sentinel -1 → key must be absent
                    dos.writeInt(-1);
                } else {
                    dos.writeInt(cmp.expectedValue().length);
                    dos.write(cmp.expectedValue());
                }
            }
            dos.writeInt(ops.size());
            for (BatchOp op : ops) {
                dos.writeByte(op.type());
                dos.writeUTF(op.key());
                if (op.type() == PUT) {
                    dos.writeInt(op.value().length);
                    dos.write(op.value());
                }
            }
        });
    }

    /**
     * Encodes a TTL-bearing put (item 34): the key is stored with an expiry timestamp
     * in epoch milliseconds. Expired keys are invisible to readers (return null on get)
     * even though they remain in storage until a DELETE command purges them.
     */
    public static byte[] encodeTtlPut(String key, byte[] value, long expiryEpochMs) {
        return encode(dos -> {
            dos.writeByte(TTL_PUT);
            dos.writeUTF(key);
            dos.writeInt(value.length);
            dos.write(value);
            dos.writeLong(expiryEpochMs);
        });
    }

    /**
     * Encodes a get-and-set command (item 141): atomically replaces the key's value
     * and returns the prior value. A null prior value means the key was absent.
     */
    public static byte[] encodeGetAndSet(String key, byte[] value) {
        return encode(dos -> {
            dos.writeByte(GET_SET);
            dos.writeUTF(key);
            dos.writeInt(value.length);
            dos.write(value);
        });
    }

    /**
     * Encodes a get-and-delete command (item 141): atomically reads and removes the
     * key, returning its prior value (null if absent).
     */
    public static byte[] encodeGetAndDelete(String key) {
        return encode(dos -> {
            dos.writeByte(GET_DEL);
            dos.writeUTF(key);
        });
    }

    /**
     * Encodes a write-once put (item 151): writes the key only if it is absent.
     * Returns true on success, false if the key already exists or is write-once protected.
     */
    public static byte[] encodeWriteOncePut(String key, byte[] value) {
        return encode(dos -> {
            dos.writeByte(WRITE_ONCE_PUT);
            dos.writeUTF(key);
            dos.writeInt(value.length);
            dos.write(value);
        });
    }

    /**
     * Encodes a key alias command (item 150). An empty or null {@code targetKey}
     * removes the alias.
     */
    public static byte[] encodeAlias(String aliasKey, String targetKey) {
        String target = targetKey == null ? "" : targetKey;
        return encode(dos -> {
            dos.writeByte(ALIAS);
            dos.writeUTF(aliasKey);
            dos.writeUTF(target);
        });
    }

    /** Encodes a list push command: append {@code value} to the list at {@code key}. */
    public static byte[] encodeListPush(String key, byte[] value) {
        return encode(dos -> {
            dos.writeByte(LIST_PUSH);
            dos.writeUTF(key);
            dos.writeInt(value.length);
            dos.write(value);
        });
    }

    /** Encodes a list pop command: remove and return the head of the list at {@code key}. */
    public static byte[] encodeListPop(String key) {
        return encode(dos -> {
            dos.writeByte(LIST_POP);
            dos.writeUTF(key);
        });
    }

    /** Encodes a soft-delete command: moves the value to {@code /trash/key} with a retention TTL. */
    public static byte[] encodeSoftDelete(String key, long retentionMs) {
        return encode(dos -> {
            dos.writeByte(SOFT_DELETE);
            dos.writeUTF(key);
            dos.writeLong(retentionMs);
        });
    }

    /** Encodes an append command: appends {@code suffix} to the raw bytes already stored at {@code key}. */
    public static byte[] encodeAppend(String key, byte[] suffix) {
        return encode(dos -> {
            dos.writeByte(APPEND);
            dos.writeUTF(key);
            dos.writeInt(suffix.length);
            dos.write(suffix);
        });
    }

    /** Encodes an ephemeral put: stores {@code value} and binds the key to {@code sessionId}. */
    public static byte[] encodeEphemeralPut(String key, byte[] value, String sessionId) {
        return encode(dos -> {
            dos.writeByte(EPHEMERAL_PUT);
            dos.writeUTF(key);
            dos.writeInt(value.length);
            dos.write(value);
            dos.writeUTF(sessionId);
        });
    }

    /**
     * Encodes an extended guarded transaction (TXN2). Each guard specifies a guard
     * type and an optional payload. Ops are standard PUT/DELETE sub-records.
     */
    public static byte[] encodeTxn2(List<TxnGuard2> guards, List<BatchOp> ops) {
        Objects.requireNonNull(guards, "guards");
        if (ops == null || ops.isEmpty()) {
            throw new IllegalArgumentException("txn2 ops must not be empty");
        }
        return encode(dos -> {
            dos.writeByte(TXN2);
            dos.writeInt(guards.size());
            for (TxnGuard2 g : guards) {
                dos.writeByte(g.guardType());
                dos.writeUTF(g.key());
                byte[] payload = g.payload();
                if (g.guardType() == TxnGuard2.GUARD_EXACT) {
                    int len = payload == null ? -1 : payload.length;
                    dos.writeInt(len);
                    if (payload != null) {
                        dos.write(payload);
                    }
                } else if (g.guardType() == TxnGuard2.GUARD_LEN_GT
                        || g.guardType() == TxnGuard2.GUARD_LEN_LT) {
                    dos.writeInt(payload == null ? 0 : java.nio.ByteBuffer.wrap(payload).getInt());
                } else if (g.guardType() == TxnGuard2.GUARD_REV_EQ) {
                    long rev = payload == null ? 0L : java.nio.ByteBuffer.wrap(payload).getLong();
                    dos.writeLong(rev);
                }
                // GUARD_EXISTS / GUARD_ABSENT: no payload written
            }
            dos.writeInt(ops.size());
            for (BatchOp op : ops) {
                dos.writeByte(op.type());
                dos.writeUTF(op.key());
                if (op.type() == PUT) {
                    dos.writeInt(op.value().length);
                    dos.write(op.value());
                }
            }
        });
    }

    /**
     * Encodes a JSON-typed put (item 139). The {@code jsonBytes} must represent
     * valid JSON; the HTTP layer validates the document before calling this method.
     * On apply, the state machine stores the bytes and marks the key as JSON-typed.
     *
     * @param key       the key to write
     * @param jsonBytes the UTF-8 encoded JSON document bytes
     */
    public static byte[] encodeJsonPut(String key, byte[] jsonBytes) {
        return encode(dos -> {
            dos.writeByte(JSON_PUT);
            dos.writeUTF(key);
            dos.writeInt(jsonBytes.length);
            dos.write(jsonBytes);
        });
    }

    /**
     * Encodes a JSON Patch operation (RFC-6902, item 139). The {@code patchBytes}
     * must be a valid JSON array; the HTTP layer validates the patch before calling
     * this method. On apply, the patch is executed atomically: the result is
     * {@link Boolean#TRUE} on success and {@link Boolean#FALSE} on any failure
     * (absent key, non-JSON key, or patch error) without mutating the stored value.
     *
     * @param key        the key to patch
     * @param patchBytes the UTF-8 encoded RFC-6902 patch array bytes
     */
    public static byte[] encodeJsonPatch(String key, byte[] patchBytes) {
        return encode(dos -> {
            dos.writeByte(JSON_PATCH);
            dos.writeUTF(key);
            dos.writeInt(patchBytes.length);
            dos.write(patchBytes);
        });
    }

    /**
     * Encodes a topic publish command (item 153). The message flows through the Raft
     * log for ordering but is not stored in the KV map — it is delivered to active
     * in-process subscribers of the topic on apply and then discarded.
     *
     * @param topicName the topic name (must be non-empty)
     * @param message   the raw message bytes to deliver
     */
    public static byte[] encodeTopicPublish(String topicName, byte[] message) {
        if (topicName == null || topicName.isEmpty()) {
            throw new IllegalArgumentException("topicName must be non-empty");
        }
        if (message == null) {
            throw new IllegalArgumentException("message must not be null");
        }
        return encode(dos -> {
            dos.writeByte(TOPIC_PUBLISH);
            dos.writeUTF(topicName);
            dos.writeInt(message.length);
            dos.write(message);
        });
    }

    /**
     * Encodes a chunk of data for a large-value write (item 133). The state machine
     * stores this chunk internally under {@code "__chunk__/<manifestKey>/<chunkIndex>"}.
     * After all chunks are committed, a {@link #encodeChunkManifest} command assembles
     * them into the real key value and removes the chunk entries.
     */
    public static byte[] encodeChunkData(String manifestKey, int chunkIndex, byte[] data) {
        return encode(dos -> {
            dos.writeByte(CHUNK_DATA);
            dos.writeUTF(manifestKey);
            dos.writeInt(chunkIndex);
            dos.writeInt(data.length);
            dos.write(data);
        });
    }

    /**
     * Encodes the manifest that finalises a chunked large-value write (item 133).
     * On apply, the state machine assembles all chunk entries stored under
     * {@code "__chunk__/<key>/*"} into the real key value, then removes the chunks.
     */
    public static byte[] encodeChunkManifest(String key, int totalChunks, long totalSize) {
        return encode(dos -> {
            dos.writeByte(CHUNK_MANIFEST);
            dos.writeUTF(key);
            dos.writeInt(totalChunks);
            dos.writeLong(totalSize);
        });
    }

    /** Encodes SESSION_CREATE (item 144). */
    public static byte[] encodeSessionCreate(String sessionId, long ttlMs) {
        return encode(dos -> {
            dos.writeByte(SESSION_CREATE);
            dos.writeUTF(sessionId);
            dos.writeLong(ttlMs);
        });
    }

    /** Encodes SESSION_HEARTBEAT (item 144). */
    public static byte[] encodeSessionHeartbeat(String sessionId) {
        return encode(dos -> {
            dos.writeByte(SESSION_HEARTBEAT);
            dos.writeUTF(sessionId);
        });
    }

    /** Encodes SESSION_EXPIRE (item 144). */
    public static byte[] encodeSessionExpire(String sessionId) {
        return encode(dos -> {
            dos.writeByte(SESSION_EXPIRE);
            dos.writeUTF(sessionId);
        });
    }

    /** Encodes INDEX_CREATE (item 138). */
    public static byte[] encodeIndexCreate(String indexName, String keyPrefix, String fieldName) {
        Objects.requireNonNull(indexName, "indexName");
        Objects.requireNonNull(keyPrefix, "keyPrefix");
        Objects.requireNonNull(fieldName, "fieldName");
        return encode(dos -> {
            dos.writeByte(INDEX_CREATE);
            dos.writeUTF(indexName);
            dos.writeUTF(keyPrefix);
            dos.writeUTF(fieldName);
        });
    }

    /** Encodes INDEX_DROP (item 138). */
    public static byte[] encodeIndexDrop(String indexName) {
        Objects.requireNonNull(indexName, "indexName");
        return encode(dos -> {
            dos.writeByte(INDEX_DROP);
            dos.writeUTF(indexName);
        });
    }

    /**
     * Encodes a blob-put command (item 131). The {@code hashHex} is the SHA-256 hex
     * digest of {@code value}, computed by the caller (typically {@link
     * io.kronos.server.http.BlobHandler}). The state machine decides based on value
     * length whether to use a sentinel reference or store the value directly.
     */
    public static byte[] encodeBlobPut(String key, String hashHex, byte[] value) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(hashHex, "hashHex");
        Objects.requireNonNull(value, "value");
        return encode(dos -> {
            dos.writeByte(BLOB_PUT);
            dos.writeUTF(key);
            byte[] hashBytes = hashHex.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            dos.writeInt(hashBytes.length);
            dos.write(hashBytes);
            dos.writeInt(value.length);
            dos.write(value);
        });
    }

    /**
     * Encodes a blob-delete command (item 131). The state machine decrements the
     * referenced blob's reference count, removes the blob when count reaches zero,
     * and removes the key from the store.
     */
    public static byte[] encodeBlobDelete(String key) {
        Objects.requireNonNull(key, "key");
        return encode(dos -> {
            dos.writeByte(BLOB_DELETE);
            dos.writeUTF(key);
        });
    }

    private static byte[] encode(IoWriter writer) {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            writer.write(dos);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return baos.toByteArray();
    }

    @FunctionalInterface
    private interface IoWriter {
        void write(DataOutputStream dos) throws IOException;
    }

    /**
     * One compare guard inside a transaction (item 35). A null {@code expectedValue}
     * means the key must be absent; a non-null value must match exactly.
     */
    public record TxnCompare(String key, byte[] expectedValue) {

        public TxnCompare(String key, byte[] expectedValue) {
            this.key           = Objects.requireNonNull(key, "key");
            this.expectedValue = expectedValue == null ? null : expectedValue.clone();
        }

        @Override
        public byte[] expectedValue() {
            return expectedValue == null ? null : expectedValue.clone();
        }
    }

    /**
     * Extended transaction guard (TXN2). Supports richer conditions than the original
     * TXN compare (exact-match only). A null payload means "key must be absent" for
     * GUARD_EXACT; for GUARD_LEN_GT/LT and GUARD_REV_EQ the payload encodes the
     * threshold as a big-endian int or long respectively.
     */
    public record TxnGuard2(byte guardType, String key, byte[] payload) {

        public static final byte GUARD_EXACT   = 0x00;
        public static final byte GUARD_EXISTS  = 0x01;
        public static final byte GUARD_ABSENT  = 0x02;
        public static final byte GUARD_LEN_GT  = 0x03;
        public static final byte GUARD_LEN_LT  = 0x04;
        public static final byte GUARD_REV_EQ  = 0x05;

        public TxnGuard2(byte guardType, String key, byte[] payload) {
            this.guardType = guardType;
            this.key       = Objects.requireNonNull(key, "key");
            this.payload   = payload == null ? null : payload.clone();
        }

        @Override
        public byte[] payload() {
            return payload == null ? null : payload.clone();
        }

        /** Convenience factory: key must equal expected value (null = must be absent). */
        public static TxnGuard2 exact(String key, byte[] expected) {
            return new TxnGuard2(GUARD_EXACT, key, expected);
        }

        /** Convenience factory: key must exist. */
        public static TxnGuard2 exists(String key) {
            return new TxnGuard2(GUARD_EXISTS, key, null);
        }

        /** Convenience factory: key must be absent. */
        public static TxnGuard2 absent(String key) {
            return new TxnGuard2(GUARD_ABSENT, key, null);
        }

        /** Convenience factory: key length must exceed {@code n} bytes. */
        public static TxnGuard2 lenGt(String key, int n) {
            byte[] p = java.nio.ByteBuffer.allocate(4).putInt(n).array();
            return new TxnGuard2(GUARD_LEN_GT, key, p);
        }

        /** Convenience factory: key length must be below {@code n} bytes. */
        public static TxnGuard2 lenLt(String key, int n) {
            byte[] p = java.nio.ByteBuffer.allocate(4).putInt(n).array();
            return new TxnGuard2(GUARD_LEN_LT, key, p);
        }

        /** Convenience factory: key revision must equal {@code rev}. */
        public static TxnGuard2 revEq(String key, long rev) {
            byte[] p = java.nio.ByteBuffer.allocate(8).putLong(rev).array();
            return new TxnGuard2(GUARD_REV_EQ, key, p);
        }
    }

    /**
     * One operation inside a batch — either a PUT (key + value) or a DELETE (key only).
     * Constructed via the {@link #put} / {@link #delete} factories so callers outside
     * this package never deal with the raw wire-type bytes.
     */
    public record BatchOp(byte type, String key, byte[] value) {

        public BatchOp(byte type, String key, byte[] value) {
            this.type  = type;
            this.key   = key;
            this.value = value == null ? null : value.clone();
        }

        @Override
        public byte[] value() {
            return value == null ? null : value.clone();
        }

        public static BatchOp put(String key, byte[] value) {
            if (value == null) {
                throw new IllegalArgumentException("put value must not be null");
            }
            return new BatchOp(PUT, key, value);
        }

        public static BatchOp delete(String key) {
            return new BatchOp(DELETE, key, null);
        }
    }
}
