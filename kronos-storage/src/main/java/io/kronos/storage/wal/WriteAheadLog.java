package io.kronos.storage.wal;

import io.kronos.common.log.KronosLogger;
import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.Term;
import io.kronos.common.util.CRC32Util;
import io.kronos.storage.encryption.AtRestEncryption;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileChannel.MapMode;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;

import static java.nio.file.StandardOpenOption.*;

/**
 * Append-only write-ahead log stored as a series of segment files.
 *
 * <p>File format per segment:
 * <pre>
 * HEADER (32 bytes): [8] magic  [8] firstIndex  [8] createdAt  [8] reserved
 * RECORD (repeated): [4] recLen  [8] term  [8] index  [4] pLen  [N] payload  [4] CRC32
 * </pre>
 * CRC32 is computed over the concatenation of term + index + payload bytes.
 *
 * <p>Reserved-field layout (bytes 24–31):
 * <ul>
 *   <li>Bytes 24–25: format version (short, big-endian; Item 171).</li>
 *   <li>Byte 24 is also used as the sealed flag (Item 127): value {@code 0x53} ('S')
 *       means the segment was cleanly closed at rotation time; {@code 0x00} means
 *       active / not sealed. The sealed write sets the high byte of the version short,
 *       making the version field read as 0x5300 after sealing — that value is never
 *       validated, only logged, so this is safe.</li>
 *   <li>Bytes 26–31: reserved, zero.</li>
 * </ul>
 */
public final class WriteAheadLog implements Closeable {

    private static final KronosLogger log = KronosLogger.forClass(WriteAheadLog.class);

    private static final long   MAGIC             = 0x4B524F4E4F530000L;
    private static final int    HEADER_SIZE       = 32;
    private static final int    MAX_SEGMENT_BYTES = 64 * 1024 * 1024;
    private static final String SEGMENT_PREFIX    = "segment-";
    private static final String SEGMENT_SUFFIX    = ".wal";

    // Item 123 — segment recycling pool
    private static final int    SEGMENT_POOL_SIZE = 3;
    private static final String RECYCLED_PREFIX   = "recycled-";

    // Item 127 — sealed-segment torn-write detection
    private static final int  HEADER_SEALED_OFFSET = 24; // byte 0 of the reserved block
    private static final byte HEADER_SEALED_BYTE   = 0x53; // ASCII 'S'

    private final Path walDir;

    /**
     * Item 134 — optional at-rest encryption. When non-null, WAL record payloads are
     * encrypted before being written to disk and decrypted after CRC verification on
     * recovery. The CRC covers the encrypted bytes so the integrity check requires no
     * decryption. Null (default) means plaintext storage; existing records are
     * unaffected until they are rewritten.
     */
    private volatile AtRestEncryption encryption;

    /** firstIndex → segment file path, sorted ascending. */
    private final NavigableMap<Long, Path> segmentMap = new TreeMap<>();

    /** Item 123 — pool of segment files available for reuse; keyed by recycled name, max 3. */
    private final ArrayDeque<Path> segmentPool = new ArrayDeque<>(SEGMENT_POOL_SIZE);

    private FileChannel activeChannel;

    /**
     * Optional dedicated executor for async WAL writes (Issue 207).
     * When set, {@link #persistAsync} offloads the blocking fsync to this
     * executor so the raft thread is not stalled. When null, {@link #persistAsync}
     * falls back to a synchronous persist on the calling thread.
     */
    private volatile Executor walExecutor;

    public WriteAheadLog(Path walDir) throws IOException {
        this.walDir = walDir;
        Files.createDirectories(walDir);
        loadExistingSegments();
        openOrCreateActiveSegment();
    }

    /**
     * Item 54 — when true, {@link #persistAll} writes WAL bytes to the kernel buffer
     * but skips {@code FileChannel.force()} (no fsync). A quorum of nodes acking the
     * write in memory is sufficient to commit; the write is durable only after the OS
     * flushes the page cache. Default false (fsync-before-ack). Set via config
     * {@code durability.mode=quorum-memory}.
     */
    private volatile boolean asyncWrites;

    /** Enables or disables the quorum-memory durability mode (item 54). Thread-safe. */
    public void setAsyncWrites(boolean async) {
        this.asyncWrites = async;
    }

    /**
     * Set (or clear) the at-rest encryption engine (item 134). Thread-safe via volatile.
     * Pass null to disable encryption. Should be called once before any writes begin.
     */
    public void setEncryption(AtRestEncryption enc) {
        this.encryption = enc;
    }

    /** Append one entry durably. Rotates to a new segment when the current one is full. */
    public void persist(LogEntry entry) throws IOException {
        persistAll(List.of(entry));
    }

    /**
     * Append a batch of entries durably with a SINGLE fsync covering all of them.
     * Per-entry fsync is the dominant write-throughput limiter; an AppendEntries
     * batch of N entries must not cost N fsyncs.
     *
     * <p>On any write failure the segment is truncated back to the pre-call position
     * so the torn partial record is removed. Without this, a subsequent successful
     * append would produce a valid record after a torn one — on recovery, the torn
     * record stops replay and the valid later records are silently dropped even though
     * they were acked to the leader.
     */
    public void persistAll(List<LogEntry> entries) throws IOException {
        if (entries.isEmpty()) {
            return;
        }
        long savedPosition = activeChannel.position();
        try {
            for (LogEntry entry : entries) {
                writeAll(activeChannel, encodeRecord(entry));
            }
            if (!asyncWrites) {
                activeChannel.force(false);
            }
        } catch (IOException e) {
            try {
                activeChannel.truncate(savedPosition);
            } catch (IOException truncFailed) {
                e.addSuppressed(truncFailed);
            }
            throw e;
        }

        if (activeChannel.size() >= MAX_SEGMENT_BYTES) {
            rotateSegment(entries.get(entries.size() - 1).index().increment());
        }
    }

    /**
     * Set the dedicated executor used by {@link #persistAsync}.
     * Should be called once before any async writes begin (e.g. at node startup).
     * Thread-safe: volatile write.
     */
    public void setExecutor(Executor executor) {
        this.walExecutor = executor;
    }

    /**
     * Durably write {@code entries} on the WAL executor (Issue 207).
     *
     * <p>If a WAL executor has been configured via {@link #setExecutor}, the
     * fsync is submitted to that executor and the returned future completes
     * when the disk write finishes. This keeps the raft thread free to process
     * heartbeats and other RPCs while the disk is busy.
     *
     * <p>If no executor is configured (e.g. in tests using InMemoryRaftLog),
     * the call falls back to a synchronous {@link #persistAll} on the calling
     * thread and returns an already-completed future.
     */
    public CompletableFuture<Void> persistAsync(List<LogEntry> entries) {
        if (entries.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        Executor exec = walExecutor;
        if (exec == null) {
            try {
                persistAll(entries);
                return CompletableFuture.completedFuture(null);
            } catch (IOException e) {
                return CompletableFuture.failedFuture(e);
            }
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        exec.execute(() -> {
            try {
                persistAll(entries);
                result.complete(null);
            } catch (Throwable t) {
                result.completeExceptionally(t);
            }
        });
        return result;
    }

    private ByteBuffer encodeRecord(LogEntry entry) {
        byte[] payload = entry.payloadRaw();
        // Item 134: encrypt the payload if an encryption engine is configured.
        // The CRC is computed over the (potentially encrypted) bytes so the
        // integrity check on recovery does not require decryption first.
        AtRestEncryption enc = this.encryption;
        if (enc != null) {
            payload = enc.encrypt(payload);
        }
        // recLen covers: term(8) + index(8) + payloadLen(4) + payload(N) + CRC(4)
        int recLen = 8 + 8 + 4 + payload.length + 4;

        ByteBuffer crcBuf = ByteBuffer.allocate(8 + 8 + payload.length);
        crcBuf.putLong(entry.term().value());
        crcBuf.putLong(entry.index().value());
        crcBuf.put(payload);
        int crc = (int) CRC32Util.compute(crcBuf.array());

        ByteBuffer buf = ByteBuffer.allocate(4 + recLen);
        buf.putInt(recLen);
        buf.putLong(entry.term().value());
        buf.putLong(entry.index().value());
        buf.putInt(payload.length);
        buf.put(payload);
        buf.putInt(crc);
        buf.flip();
        return buf;
    }

    /** Replay all WAL segments and return entries in index order. */
    public List<LogEntry> recover() throws IOException {
        if (segmentMap.isEmpty()) {
            return Collections.emptyList();
        }
        Long lastKey = segmentMap.lastKey();

        // Submit all non-last segments to the common ForkJoinPool for parallel mmap read.
        // Non-last segments are sealed; torn tails there are hard corruption, not benign.
        List<Map.Entry<Long, CompletableFuture<List<LogEntry>>>> futures = new ArrayList<>();
        for (Map.Entry<Long, Path> seg : segmentMap.entrySet()) {
            if (seg.getKey().equals(lastKey)) {
                continue; // last segment handled serially below
            }
            Path path = seg.getValue();
            CompletableFuture<List<LogEntry>> f = CompletableFuture.supplyAsync(() -> {
                try (FileChannel fc = FileChannel.open(path, READ)) {
                    long size = fc.size();
                    if (size <= HEADER_SIZE) {
                        return Collections.emptyList();
                    }
                    MappedByteBuffer buf = fc.map(MapMode.READ_ONLY, 0, size);
                    return replayMapped(buf, path);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }, ForkJoinPool.commonPool());
            futures.add(Map.entry(seg.getKey(), f));
        }

        List<LogEntry> entries = new ArrayList<>();
        for (Map.Entry<Long, CompletableFuture<List<LogEntry>>> fe : futures) {
            try {
                entries.addAll(fe.getValue().get());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("WAL recovery interrupted", e);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof UncheckedIOException u) {
                    throw u.getCause();
                }
                if (cause instanceof IOException io) {
                    throw io;
                }
                throw new IOException("WAL recovery failed", cause);
            }
        }

        // Last segment: serial replay with torn-tail truncation support.
        entries.addAll(replaySegment(segmentMap.get(lastKey), true));
        return entries;
    }

    /**
     * Parse log entries from a memory-mapped buffer of a non-last (sealed) WAL segment.
     * Mirrors {@link #readNextRecord} but reads from a {@link MappedByteBuffer} rather
     * than a {@link FileChannel}. Because this is only called for sealed segments, any
     * structural error or CRC mismatch is hard corruption (not a benign torn tail).
     */
    private List<LogEntry> replayMapped(MappedByteBuffer buf, Path seg) throws IOException {
        buf.position(HEADER_SIZE);
        List<LogEntry> entries = new ArrayList<>();
        while (buf.remaining() > 0) {
            if (buf.remaining() < 4) {
                throw new CorruptedWalException(
                    "partial record-length field (" + buf.remaining() + " bytes) in "
                    + seg.getFileName());
            }
            int recLen = buf.getInt();
            if (recLen <= 0) {
                throw new CorruptedWalException(
                    "non-positive record length " + recLen + " in " + seg.getFileName());
            }
            if (recLen > buf.remaining()) {
                throw new CorruptedWalException(
                    "record length " + recLen + " exceeds remaining bytes " + buf.remaining()
                    + " in " + seg.getFileName());
            }
            long termVal  = buf.getLong();
            long indexVal = buf.getLong();
            int  pLen     = buf.getInt();
            if (pLen < 0 || pLen != recLen - RECORD_OVERHEAD) {
                throw new CorruptedWalException(
                    "inconsistent payload length " + pLen + " (recLen=" + recLen
                    + ") at index " + indexVal + " in " + seg.getFileName());
            }
            byte[] payload = new byte[pLen];
            buf.get(payload);
            int storedCrc = buf.getInt();

            ByteBuffer crcBuf = ByteBuffer.allocate(8 + 8 + pLen);
            crcBuf.putLong(termVal);
            crcBuf.putLong(indexVal);
            crcBuf.put(payload);
            int computed = (int) CRC32Util.compute(crcBuf.array());
            if (computed != storedCrc) {
                throw new CorruptedWalException(
                    "CRC32 mismatch at index " + indexVal + " in " + seg.getFileName());
            }
            // Item 134: decrypt after CRC verification (CRC is over encrypted bytes).
            AtRestEncryption enc = this.encryption;
            if (enc != null) {
                try {
                    payload = enc.decrypt(payload);
                } catch (RuntimeException e) {
                    throw new CorruptedWalException(
                        "decryption failed at index " + indexVal + " in " + seg.getFileName()
                        + ": " + e.getMessage());
                }
            }
            entries.add(new LogEntry(Term.of(termVal), LogIndex.of(indexVal), payload));
        }
        return entries;
    }

    /**
     * Remove all entries with index >= from.
     * Rewrites the segment containing {@code from}; deletes all later segments.
     */
    public void truncateFrom(LogIndex from) throws IOException {
        long fromVal = from.value();
        Long segKey = segmentMap.floorKey(fromVal);
        if (segKey == null) {
            return;
        }

        // Close the active channel up front. The active segment is among the files we
        // are about to delete and/or rewrite, and deleting or atomically replacing a
        // file while it is still open is unreliable (an ATOMIC_MOVE over an open target
        // fails outright on Windows). Reopen it once the rewrite is in place.
        if (activeChannel != null) {
            activeChannel.close();
            activeChannel = null;
        }

        Path segPath = segmentMap.get(segKey);
        IOException failure = null;
        try {
            // Delete segments strictly after the containing segment
            List<Long> toDelete = new ArrayList<>(segmentMap.tailMap(segKey, false).keySet());
            for (Long key : toDelete) {
                recycleOrDelete(segmentMap.remove(key));
            }

            // Rewrite the segment that contains fromVal, keeping entries before it
            List<LogEntry> kept = new ArrayList<>();
            for (LogEntry e : replaySegment(segPath)) {
                if (e.index().value() < fromVal) {
                    kept.add(e);
                }
            }
            rewriteSegment(segPath, segKey, kept);
            syncDir(walDir); // persist the deletions and the rewritten segment
        } catch (IOException e) {
            failure = e;
        }

        // The channel must be live again whatever happened above: a transient I/O
        // error mid-truncation would otherwise leave activeChannel null and every
        // subsequent persist() would NPE instead of failing cleanly.
        try {
            activeChannel = FileChannel.open(segPath, WRITE, APPEND);
        } catch (IOException reopenFailed) {
            if (failure != null) {
                failure.addSuppressed(reopenFailed);
            } else {
                failure = reopenFailed;
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    /**
     * Delete segments whose entries are entirely before {@code snapshotLastIndex},
     * and compact the boundary segment to drop the pre-snapshot portion.
     *
     * <p>Without boundary compaction the full segment (up to 64 MiB) persists per
     * snapshot cycle even though every entry in its pre-snapshot half is unreachable
     * after the snapshot file exists — the space is never reclaimed. Rewriting the
     * segment in place keeps only the post-snapshot records and updates the header's
     * firstIndex so recovery loads it correctly.
     */
    public void deleteSegmentsBefore(LogIndex snapshotLastIndex) throws IOException {
        long snapVal  = snapshotLastIndex.value();
        Long keepFrom = segmentMap.floorKey(snapVal);
        if (keepFrom == null) {
            return;
        }

        // 1. Delete segments strictly before the boundary segment.
        List<Long> toDelete = new ArrayList<>(segmentMap.headMap(keepFrom, false).keySet());
        for (Long key : toDelete) {
            recycleOrDelete(segmentMap.remove(key));
        }

        // 2. Compact the boundary segment: rewrite it to drop entries ≤ snapVal.
        compactBoundarySegment(keepFrom, snapVal);

        syncDir(walDir); // persist all deletions and the rewritten segment
    }

    /**
     * Rewrite the segment identified by {@code segKey} to drop every entry at or
     * below {@code snapVal}. If no entries survive, delete the segment entirely and
     * (if it was the active write segment) create a fresh one starting at snapVal+1.
     */
    private void compactBoundarySegment(long segKey, long snapVal) throws IOException {
        Path seg = segmentMap.get(segKey);
        if (seg == null) {
            return;
        }
        boolean isActive = segKey == segmentMap.lastKey();

        List<LogEntry> remaining = new ArrayList<>();
        for (LogEntry e : replaySegment(seg)) {
            if (e.index().value() > snapVal) {
                remaining.add(e);
            }
        }

        if (remaining.isEmpty() && !isActive) {
            // Non-active boundary segment is fully covered — recycle or delete it.
            recycleOrDelete(segmentMap.remove(segKey));
            return;
        }

        // Must close before rewriting or renaming (Windows ATOMIC_MOVE constraint).
        if (isActive && activeChannel != null) {
            activeChannel.close();
            activeChannel = null;
        }

        if (remaining.isEmpty()) {
            // Active segment fully covered: recycle or delete and create a fresh replacement.
            recycleOrDelete(segmentMap.remove(segKey));
            createSegment(snapVal + 1);
            return;
        }

        long newFirstIndex = remaining.get(0).index().value();
        // Rewrite in-place: same file path, updated header firstIndex.
        rewriteSegment(seg, newFirstIndex, remaining);
        // segmentMap key must reflect the new logical firstIndex for recovery ordering.
        segmentMap.remove(segKey);
        segmentMap.put(newFirstIndex, seg);

        if (isActive) {
            activeChannel = FileChannel.open(seg, WRITE, APPEND);
        }
    }

    @Override
    public void close() throws IOException {
        if (activeChannel != null) {
            activeChannel.close();
            activeChannel = null;
        }
    }

    // -----------------------------------------------------------------------

    private void loadExistingSegments() throws IOException {
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(
                walDir, SEGMENT_PREFIX + "*" + SEGMENT_SUFFIX)) {
            for (Path seg : ds) {
                // A crash between creating a segment file and fsyncing its header leaves a
                // file shorter than a full header. Such a file holds no records, so delete
                // it and move on rather than refusing to boot on a "bad magic" error.
                if (Files.size(seg) < HEADER_SIZE) {
                    Files.deleteIfExists(seg);
                    continue;
                }
                long firstIdx = readSegmentFirstIndex(seg);
                segmentMap.put(firstIdx, seg);
            }
        }
    }

    private long readSegmentFirstIndex(Path seg) throws IOException {
        try (FileChannel fc = FileChannel.open(seg, READ)) {
            ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
            if (readAll(fc, header) < HEADER_SIZE) {
                throw new CorruptedWalException("truncated WAL header in " + seg.getFileName());
            }
            header.flip();
            long magic = header.getLong();
            if (magic != MAGIC) {
                throw new CorruptedWalException("bad WAL magic in " + seg.getFileName());
            }
            long firstIndex = header.getLong(); // position 8
            header.getLong();                   // skip createdAt at position 16
            short version = header.getShort();  // version at position 24
            log.debug("WAL segment %s firstIndex=%d version=%d",
                seg.getFileName(), firstIndex, version);
            return firstIndex;
        }
    }

    /**
     * Item 171 — reads the format version stored in bytes 24-25 of the segment header.
     * Returns 0 for legacy segments that were written before this field was defined.
     */
    public short readSegmentVersion(Path segmentPath) throws IOException {
        try (FileChannel fc = FileChannel.open(segmentPath, READ)) {
            ByteBuffer buf = ByteBuffer.allocate(HEADER_SIZE);
            if (readAll(fc, buf) < HEADER_SIZE) {
                return 0;
            }
            buf.flip();
            long magic = buf.getLong(); // 0
            if (magic != MAGIC) {
                return 0;
            }
            buf.getLong(); // firstIndex at 8
            buf.getLong(); // createdAt at 16
            return buf.getShort(); // version at 24
        }
    }

    private void openOrCreateActiveSegment() throws IOException {
        if (segmentMap.isEmpty()) {
            createSegment(1L);
        } else {
            Map.Entry<Long, Path> last = segmentMap.lastEntry();
            activeChannel = FileChannel.open(last.getValue(), WRITE, APPEND);
        }
    }

    private void createSegment(long firstIndex) throws IOException {
        Path segPath = walDir.resolve(
            SEGMENT_PREFIX + String.format("%016d", firstIndex) + SEGMENT_SUFFIX);
        // Item 123: reuse a pooled (recycled) file if one is available, to avoid
        // file-creation metadata overhead (block allocation, directory writes).
        acquireSegmentFile(segPath);
        try (FileChannel fc = FileChannel.open(segPath, WRITE, CREATE, TRUNCATE_EXISTING)) {
            ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
            header.putLong(MAGIC);
            header.putLong(firstIndex);
            header.putLong(System.currentTimeMillis());
            // Item 171: write format version 1 in bytes 24-25 of the reserved field.
            // Item 127: byte 24 (high byte of this short) doubles as the sealed flag;
            // it is 0x00 here (unsealed / active), set to 0x53 by sealSegment() at rotation.
            header.putShort((short) 1); // version
            header.putShort((short) 0); // reserved padding
            header.putInt(0);           // rest of reserved field
            header.flip();
            writeAll(fc, header);
            fc.force(true);
        }
        syncDir(walDir); // make the new segment's directory entry durable
        segmentMap.put(firstIndex, segPath);
        activeChannel = FileChannel.open(segPath, WRITE, APPEND);
    }

    private void rotateSegment(LogIndex nextFirstIndex) throws IOException {
        // Capture the path of the segment we are about to close so we can seal it.
        Path oldSegPath = segmentMap.lastEntry().getValue();
        activeChannel.close();
        // Item 127: mark the closed segment as sealed before moving it to the pool.
        // A sealed segment that later shows a torn tail during recovery is treated as
        // hard corruption rather than a benign process-crash tail truncation.
        sealSegment(oldSegPath);
        // Item 123: move the old segment into the recycle pool instead of deleting it.
        // recycleOrDelete is NOT called here — the file stays in segmentMap until it is
        // explicitly retired by deleteSegmentsBefore or truncateFrom. Sealing alone is
        // sufficient here; the file remains a live (non-active) WAL segment.
        createSegment(nextFirstIndex.value());
    }

    // -----------------------------------------------------------------------
    // Item 123 — segment recycling helpers

    /**
     * Move {@code segPath} into the recycling pool (renaming it with the
     * {@value #RECYCLED_PREFIX} prefix) so it can be reused as a future segment
     * file without paying file-creation overhead. If the pool is already full,
     * the file is deleted instead.
     */
    private void recycleOrDelete(Path segPath) throws IOException {
        if (segPath == null) {
            return;
        }
        if (segmentPool.size() < SEGMENT_POOL_SIZE) {
            Path recycled = walDir.resolve(RECYCLED_PREFIX + segPath.getFileName());
            Files.move(segPath, recycled, StandardCopyOption.REPLACE_EXISTING);
            segmentPool.addLast(recycled);
        } else {
            Files.deleteIfExists(segPath);
        }
    }

    /**
     * If the pool contains a recycled file, rename it to {@code targetPath} so the
     * caller can open it for writing without creating a new file. If the pool is
     * empty this is a no-op; the caller's subsequent {@code FileChannel.open(...,
     * CREATE, TRUNCATE_EXISTING)} will create the file from scratch.
     */
    private void acquireSegmentFile(Path targetPath) throws IOException {
        if (!segmentPool.isEmpty()) {
            Path recycled = segmentPool.pollFirst();
            Files.move(recycled, targetPath, StandardCopyOption.REPLACE_EXISTING);
        }
        // If pool was empty, targetPath doesn't exist yet; the caller opens it for
        // WRITE + CREATE + TRUNCATE_EXISTING which creates and zeroes it.
    }

    // -----------------------------------------------------------------------
    // Item 127 — sealed-segment torn-write detection helpers

    /**
     * Write the sealed flag byte ({@code 0x53}) at offset {@value #HEADER_SEALED_OFFSET}
     * in {@code segPath}'s header and fsync the change. Called just before a segment
     * is closed at rotation time so a later recovery can distinguish a clean close
     * from a process crash.
     *
     * <p>Sealing is best-effort: if the write fails we log a warning but do not abort
     * rotation. The segment is then treated as unsealed on recovery, which is the old
     * (safe) torn-tail-truncation behavior.
     */
    private void sealSegment(Path segPath) {
        try (FileChannel fc = FileChannel.open(segPath, READ, WRITE)) {
            ByteBuffer b = ByteBuffer.allocate(1);
            b.put(HEADER_SEALED_BYTE);
            b.flip();
            fc.write(b, HEADER_SEALED_OFFSET);
            fc.force(false);
        } catch (IOException e) {
            log.warn("failed to seal segment %s: %s", segPath.getFileName(), e.getMessage());
        }
    }

    /**
     * Read the sealed flag from a segment header.
     *
     * @return {@code true} iff byte at offset {@value #HEADER_SEALED_OFFSET} equals
     *         {@value #HEADER_SEALED_BYTE}, meaning the segment was cleanly closed.
     */
    private boolean readSealedFlag(Path seg) {
        try (FileChannel fc = FileChannel.open(seg, READ)) {
            ByteBuffer b = ByteBuffer.allocate(1);
            int got = 0;
            while (b.hasRemaining()) {
                int n = fc.read(b, HEADER_SEALED_OFFSET + got);
                if (n == -1) {
                    break;
                }
                got += n;
            }
            b.flip();
            return b.hasRemaining() && b.get() == HEADER_SEALED_BYTE;
        } catch (IOException e) {
            // Cannot read the header — treat as unsealed (conservative / safe).
            log.warn("could not read sealed flag from %s: %s", seg.getFileName(), e.getMessage());
            return false;
        }
    }

    // -----------------------------------------------------------------------

    private List<LogEntry> replaySegment(Path seg) throws IOException {
        return replaySegment(seg, false);
    }

    private List<LogEntry> replaySegment(Path seg, boolean tolerateTailCorruption)
            throws IOException {
        // Item 127: a sealed segment was cleanly closed; any torn tail within it is
        // unexpected hard corruption, not a benign process-crash tail.
        boolean sealed = tolerateTailCorruption && readSealedFlag(seg);

        List<LogEntry> entries = new ArrayList<>();
        long truncateAt = -1;
        try (FileChannel fc = FileChannel.open(seg, READ)) {
            fc.position(HEADER_SIZE);
            ByteBuffer lenBuf = ByteBuffer.allocate(4);
            while (true) {
                long recordStart = fc.position();
                LogEntry entry;
                try {
                    entry = readNextRecord(fc, lenBuf, seg);
                } catch (CorruptedWalException e) {
                    if (!tolerateTailCorruption) {
                        throw e;
                    }
                    // Item 127: if the last segment is sealed, a torn tail is hard corruption.
                    if (sealed) {
                        throw new CorruptedWalException(
                            "torn tail in sealed segment " + seg.getFileName()
                            + " at offset " + recordStart + ": " + e.getMessage());
                    }
                    log.warn("torn tail in %s at offset %d (%s) — truncating unacked records",
                        seg.getFileName(), recordStart, e.getMessage());
                    truncateAt = recordStart;
                    break;
                }
                if (entry == null) {
                    break;
                }
                entries.add(entry);
            }
        }
        if (truncateAt >= 0) {
            try (FileChannel fc = FileChannel.open(seg, WRITE)) {
                fc.truncate(truncateAt);
                fc.force(true);
            }
        }
        return entries;
    }

    private static final int RECORD_OVERHEAD = 24; // term(8) + index(8) + pLen(4) + crc(4)

    private LogEntry readNextRecord(FileChannel fc, ByteBuffer lenBuf, Path seg) throws IOException {
        lenBuf.clear();
        int got = readAll(fc, lenBuf);
        if (got == 0) {
            return null; // clean end-of-log
        }
        if (got < 4) {
            // Partial length field: torn write at end of segment.
            throw new CorruptedWalException(
                "partial record-length field (" + got + " bytes) in " + seg.getFileName());
        }
        lenBuf.flip();
        int recLen = lenBuf.getInt();
        // A non-positive or implausibly large length is a corrupt length field, not
        // a clean end-of-log. Treat it as corruption so non-last-segment callers
        // (tolerateTailCorruption=false) refuse to boot rather than silently
        // dropping all subsequent log entries.
        if (recLen <= 0) {
            throw new CorruptedWalException(
                "non-positive record length " + recLen + " in " + seg.getFileName());
        }
        long remaining = fc.size() - fc.position();
        if (recLen > remaining) {
            // Could be a torn write at the very end; let the tolerateTailCorruption
            // path in the last segment handle it gracefully.
            throw new CorruptedWalException(
                "record length " + recLen + " exceeds remaining bytes " + remaining
                + " in " + seg.getFileName());
        }

        ByteBuffer rec = ByteBuffer.allocate(recLen);
        if (readAll(fc, rec) < recLen) {
            // Truncated body: the length field was fsynced but the body was not.
            throw new CorruptedWalException(
                "truncated record body (expected " + recLen + " bytes) in " + seg.getFileName());
        }

        rec.flip();
        // A record body is exactly term(8) + index(8) + pLen(4) + payload(pLen) + crc(4),
        // so a valid payload length is precisely recLen - RECORD_OVERHEAD. Anything else is
        // a torn or corrupt record; bail out (treat as end-of-log) rather than risk a
        // BufferUnderflowException from reading more payload bytes than remain.
        long termVal  = rec.getLong();
        long indexVal = rec.getLong();
        int  pLen     = rec.getInt();
        if (pLen < 0 || pLen != recLen - RECORD_OVERHEAD) {
            throw new CorruptedWalException(
                "inconsistent payload length " + pLen + " (recLen=" + recLen
                + ") at index " + indexVal + " in " + seg.getFileName());
        }

        byte[] payload = new byte[pLen];
        rec.get(payload);
        int storedCrc = rec.getInt();

        ByteBuffer crcBuf = ByteBuffer.allocate(8 + 8 + pLen);
        crcBuf.putLong(termVal);
        crcBuf.putLong(indexVal);
        crcBuf.put(payload);
        int computed = (int) CRC32Util.compute(crcBuf.array());
        if (computed != storedCrc) {
            throw new CorruptedWalException(
                "CRC32 mismatch at index " + indexVal + " in " + seg.getFileName());
        }
        // Item 134: decrypt after CRC verification (CRC is over encrypted bytes).
        AtRestEncryption enc = this.encryption;
        if (enc != null) {
            try {
                payload = enc.decrypt(payload);
            } catch (RuntimeException e) {
                throw new CorruptedWalException(
                    "decryption failed at index " + indexVal + " in " + seg.getFileName()
                    + ": " + e.getMessage());
            }
        }
        return new LogEntry(Term.of(termVal), LogIndex.of(indexVal), payload);
    }

    private void rewriteSegment(Path seg, long firstIndex, List<LogEntry> entries) throws IOException {
        Path tmp = seg.resolveSibling(seg.getFileName() + ".tmp");
        try (FileChannel fc = FileChannel.open(tmp, WRITE, CREATE, TRUNCATE_EXISTING)) {
            ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
            header.putLong(MAGIC);
            header.putLong(firstIndex);
            header.putLong(System.currentTimeMillis());
            header.putLong(0L);
            header.flip();
            writeAll(fc, header);

            // Item 134: re-encrypt payloads when rewriting (entries were decrypted on read).
            AtRestEncryption enc = this.encryption;
            for (LogEntry e : entries) {
                byte[] payload = e.payloadRaw();
                if (enc != null) {
                    payload = enc.encrypt(payload);
                }
                int recLen = 8 + 8 + 4 + payload.length + 4;

                ByteBuffer crcBuf = ByteBuffer.allocate(8 + 8 + payload.length);
                crcBuf.putLong(e.term().value());
                crcBuf.putLong(e.index().value());
                crcBuf.put(payload);
                int crc = (int) CRC32Util.compute(crcBuf.array());

                ByteBuffer buf = ByteBuffer.allocate(4 + recLen);
                buf.putInt(recLen);
                buf.putLong(e.term().value());
                buf.putLong(e.index().value());
                buf.putInt(payload.length);
                buf.put(payload);
                buf.putInt(crc);
                buf.flip();
                writeAll(fc, buf);
            }
            fc.force(true);
        }
        // Atomic rename so a crash mid-truncation leaves either the old or the rewritten
        // segment fully intact, never a half-replaced file (matches SnapshotManager).
        Files.move(tmp, seg, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    /**
     * Best-effort fsync of a directory so a file create/rename/delete within it is
     * durable across a crash (fsyncing a file's contents does not persist its directory
     * entry). Silently ignored on platforms that don't permit opening a directory as a
     * channel (e.g. Windows), where this is a no-op.
     */
    private static void syncDir(Path dir) {
        try (FileChannel dc = FileChannel.open(dir, READ)) {
            dc.force(true);
        } catch (IOException ignored) {
            // Directory fsync unsupported on this platform — best effort only.
        }
    }

    private static void writeAll(FileChannel fc, ByteBuffer buf) throws IOException {
        while (buf.hasRemaining()) {
            fc.write(buf);
        }
    }

    private static int readAll(FileChannel fc, ByteBuffer buf) throws IOException {
        int total = 0;
        while (buf.hasRemaining()) {
            int n = fc.read(buf);
            if (n == -1) {
                break;
            }
            total += n;
        }
        return total;
    }
}
