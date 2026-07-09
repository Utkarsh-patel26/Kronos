package io.kronos.storage.snapshot;

import io.kronos.common.model.LogIndex;
import io.kronos.common.model.Term;

import io.kronos.common.log.KronosLogger;
import io.kronos.storage.encryption.AtRestEncryption;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import java.util.zip.CRC32;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import static java.nio.file.StandardOpenOption.*;

/**
 * Manages snapshot files on disk.
 *
 * <p>Snapshot file format:
 * <pre>
 * HEADER (48 bytes): [8] magic  [8] lastIncludedIndex  [8] lastIncludedTerm
 *                    [8] bodyLength  [8] createdAt  [8] reserved
 * BODY (bodyLength bytes): serialized state-machine state
 * FOOTER (4 bytes): CRC32 of header + body
 * </pre>
 * Files are atomically renamed from a temp file so partial writes are never visible.
 */
public final class SnapshotManager {

    private static final KronosLogger log = KronosLogger.forClass(SnapshotManager.class);

    private static final long   MAGIC       = 0x534E415053484F54L; // "SNAPSHOT"
    private static final int    HEADER_SIZE = 48;
    private static final String SNAP_PREFIX = "snapshot-";
    private static final String SNAP_SUFFIX = ".snap";
    /** Flag bit (in the former reserved header field): body is gzip-compressed. */
    private static final long   FLAG_GZIP   = 1L;
    /** How many snapshot generations to retain. With only the newest kept, a single
     *  corrupt file would leave no fallback and crash-loop the node on boot. */
    private static final int    RETAINED_SNAPSHOTS = 2;
    /** Force-sync the assembly channel every time this many bytes have been written.
     *  A per-chunk fsync is ~16 000 syscalls for a 4 GiB snapshot; syncing every 4 MiB
     *  (16 chunks) limits data loss on crash to at most one interval while avoiding the
     *  per-chunk overhead. */
    private static final long   CHUNK_FSYNC_INTERVAL = 4 * 1024 * 1024L;

    private final Path snapshotDir;

    /**
     * Item 134 — optional at-rest encryption. When non-null, snapshot bodies are
     * encrypted before being written and decrypted after CRC verification on load.
     * The CRC covers the encrypted body bytes, so the integrity check requires no
     * decryption first. Null (default) means plaintext storage.
     */
    private volatile AtRestEncryption encryption;

    /**
     * Item 129 — optional archiver that uploads finalized snapshots to S3-compatible
     * object storage. Null (default) means archival is disabled.
     */
    private SnapshotArchiver archiver;

    /** Temp file used when assembling an incoming chunked snapshot from a leader. */
    private Path chunkedTempFile;
    /** Channel kept open across all chunks for a transfer — avoids one open+fsync+close
     *  per 256 KiB chunk (a 4 GiB snapshot would cost ~16 000 open/close cycles). */
    private FileChannel chunkChannel;

    public SnapshotManager(Path snapshotDir) throws IOException {
        this.snapshotDir = snapshotDir;
        Files.createDirectories(snapshotDir);
        // Remove any leftover assembly temp from a crash mid-transfer; a fresh transfer
        // always restarts from offset 0, so a stale incoming.tmp is only dead weight.
        Files.deleteIfExists(snapshotDir.resolve("incoming.tmp"));
    }

    /**
     * Set (or clear) the at-rest encryption engine (item 134). Thread-safe via volatile.
     * Pass null to disable encryption. Should be called once before any saves begin.
     */
    public void setEncryption(AtRestEncryption enc) {
        this.encryption = enc;
    }

    /**
     * Set the snapshot archiver (item 129). When non-null, every finalized snapshot is
     * asynchronously uploaded to S3-compatible object storage after the local save.
     */
    public void setArchiver(SnapshotArchiver a) {
        this.archiver = a;
    }

    /**
     * Write a complete snapshot to disk atomically.
     * Deletes all previous snapshot files after the new one is in place.
     */
    public SnapshotMetadata save(LogIndex lastIndex, Term lastTerm, byte[] state) throws IOException {
        Path tmp = snapshotDir.resolve("snapshot.tmp");

        // Gzip the body: snapshots ship raw KV state, which for text-heavy values
        // compresses several-fold — shrinking disk, transfer, and recovery cost.
        byte[] body = gzip(state);
        // Item 134: encrypt the body (post-gzip) if an encryption engine is configured.
        // The CRC is computed over the encrypted bytes so integrity checks do not require
        // decryption first. FLAG_GZIP is always set when writing; decryption happens after
        // CRC verification and before gunzip in loadState.
        AtRestEncryption enc = this.encryption;
        if (enc != null) {
            body = enc.encrypt(body);
        }

        ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
        header.putLong(MAGIC);
        header.putLong(lastIndex.value());
        header.putLong(lastTerm.value());
        header.putLong(body.length);
        header.putLong(System.currentTimeMillis());
        // Item 171: encode FLAG_GZIP in lower bits; format version 1 in bytes 40-41
        long reservedField = FLAG_GZIP | ((long) 1 << 16);
        header.putLong(reservedField);
        header.flip();

        CRC32 crc = new CRC32();
        crc.update(header.array(), 0, HEADER_SIZE);
        crc.update(body);

        try (FileChannel fc = FileChannel.open(tmp, WRITE, CREATE, TRUNCATE_EXISTING)) {
            writeAll(fc, header);
            writeAll(fc, ByteBuffer.wrap(body));
            ByteBuffer footer = ByteBuffer.allocate(4);
            footer.putInt((int) crc.getValue());
            footer.flip();
            writeAll(fc, footer);
            fc.force(true);
        }

        Path finalPath = snapshotDir.resolve(
            String.format("%s%08d-term-%d%s",
                SNAP_PREFIX, lastIndex.value(), lastTerm.value(), SNAP_SUFFIX));
        Files.move(tmp, finalPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        syncDir(snapshotDir); // persist the rename

        deleteOldSnapshots(finalPath);

        // Item 129 — async upload to object storage if an archiver is configured.
        if (archiver != null) {
            archiver.uploadAsync(finalPath, lastIndex.value(), lastTerm.value());
        }

        return new SnapshotMetadata(lastIndex, lastTerm, finalPath);
    }

    /** Returns the latest snapshot metadata, or {@code null} if no snapshot exists. */
    public SnapshotMetadata latestSnapshot() throws IOException {
        try (Stream<Path> stream = Files.list(snapshotDir)) {
            // Select by the NUMERIC lastIncludedIndex, not the filename string. The
            // index is zero-padded to a fixed width, so once it grows past that width
            // lexicographic ordering is wrong (e.g. "...-123456789-..." sorts before
            // "...-99999999-...") and we would load an older snapshot, losing state.
            Optional<Path> latest = stream
                .filter(p -> {
                    Path name = p.getFileName();
                    if (name == null) {
                        return false;
                    }
                    String n = name.toString();
                    return n.startsWith(SNAP_PREFIX) && n.endsWith(SNAP_SUFFIX);
                })
                .max(Comparator.comparingLong(SnapshotManager::indexOf));
            return latest.map(this::readMetadata).orElse(null);
        }
    }

    /** Parses the lastIncludedIndex out of a {@code snapshot-<index>-term-<term>.snap} name. */
    private static long indexOf(Path p) {
        Path fileNamePath = p.getFileName();
        if (fileNamePath == null) {
            return -1;
        }
        String name  = fileNamePath.toString();
        int    start = SNAP_PREFIX.length();
        int    dash  = name.indexOf("-term-", start);
        if (dash < 0) {
            return -1;
        }
        try {
            return Long.parseLong(name.substring(start, dash));
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    /**
     * Load and return the state bytes from a snapshot file, verifying its CRC.
     * Throws {@link CorruptedSnapshotException} if the CRC does not match.
     */
    public byte[] loadState(SnapshotMetadata meta) throws IOException {
        try (FileChannel fc = FileChannel.open(meta.path(), READ)) {
            ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
            readAll(fc, header);
            header.flip();

            long magic = header.getLong();
            if (magic != MAGIC) {
                throw new CorruptedSnapshotException("bad magic in " + meta.path().getFileName());
            }
            header.getLong(); // lastIncludedIndex — already in meta
            header.getLong(); // lastIncludedTerm  — already in meta
            long bodyLen = header.getLong();
            header.getLong(); // createdAt
            long flags = header.getLong();
            header.rewind();
            // bodyLen comes from the file header, which on a follower is assembled from
            // leader-supplied chunks. Cap it to what the file can actually hold so a
            // forged/corrupt header (e.g. 2 GB) cannot trigger a huge allocation before
            // the read fails. Body must fit in: fileSize - header - 4-byte footer.
            long maxBody = fc.size() - HEADER_SIZE - 4;
            if (bodyLen < 0 || bodyLen > Integer.MAX_VALUE || bodyLen > maxBody) {
                throw new CorruptedSnapshotException("invalid body length in " + meta.path().getFileName());
            }

            byte[] state = new byte[(int) bodyLen];
            readAll(fc, ByteBuffer.wrap(state));

            ByteBuffer footer = ByteBuffer.allocate(4);
            readAll(fc, footer);
            footer.flip();
            int storedCrc = footer.getInt();

            CRC32 crc = new CRC32();
            crc.update(header.array(), 0, HEADER_SIZE);
            crc.update(state);
            if ((int) crc.getValue() != storedCrc) {
                throw new CorruptedSnapshotException("CRC32 mismatch in " + meta.path().getFileName());
            }
            // Item 134: decrypt after CRC verification (CRC is over encrypted bytes).
            // Decryption must happen before gunzip since we encrypt post-gzip in save().
            AtRestEncryption enc = this.encryption;
            if (enc != null) {
                try {
                    state = enc.decrypt(state);
                } catch (RuntimeException e) {
                    throw new CorruptedSnapshotException(
                        "decryption failed in " + meta.path().getFileName() + ": " + e.getMessage());
                }
            }
            if ((flags & FLAG_GZIP) != 0) {
                try {
                    state = gunzip(state);
                } catch (IOException e) {
                    throw new CorruptedSnapshotException(
                        "gzip body corrupt in " + meta.path().getFileName());
                }
            }
            return state;
        }
    }

    /**
     * Load the newest snapshot whose CRC validates, quarantining (renaming to
     * {@code .corrupt}) any newer snapshot that fails validation so it is not
     * retried on every boot. Returns {@code null} when no valid snapshot exists —
     * the node then boots empty and the leader re-streams state.
     */
    public LoadedSnapshot loadLatestValidState() throws IOException {
        for (Path p : snapshotsNewestFirst()) {
            SnapshotMetadata meta;
            try {
                meta = readMetadata(p);
            } catch (UncheckedIOException e) {
                quarantine(p, e.getCause().getMessage());
                continue;
            }
            try {
                byte[] state = loadState(meta);
                return new LoadedSnapshot(meta, state);
            } catch (CorruptedSnapshotException | IOException e) {
                quarantine(p, e.getMessage());
            }
        }
        return null;
    }

    /** A validated snapshot: its metadata plus the decoded state-machine bytes. */
    public record LoadedSnapshot(SnapshotMetadata meta, byte[] state) { }

    private void quarantine(Path p, String reason) {
        log.warn("snapshot %s failed validation (%s) — quarantining and falling back",
            p.getFileName(), reason);
        try {
            Files.move(p, p.resolveSibling(p.getFileName() + ".corrupt"),
                StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException moveFailed) {
            log.warn("failed to quarantine %s: %s", p.getFileName(), moveFailed.getMessage());
        }
    }

    private List<Path> snapshotsNewestFirst() throws IOException {
        try (Stream<Path> stream = Files.list(snapshotDir)) {
            return new ArrayList<>(stream
                .filter(p -> {
                    Path name = p.getFileName();
                    if (name == null) {
                        return false;
                    }
                    String n = name.toString();
                    return n.startsWith(SNAP_PREFIX) && n.endsWith(SNAP_SUFFIX);
                })
                .sorted(Comparator.comparingLong(SnapshotManager::indexOf).reversed())
                .toList());
        }
    }

    /** Read the raw bytes of a snapshot file (used when streaming the snapshot to a lagging follower). */
    public byte[] readRaw(SnapshotMetadata meta) throws IOException {
        return Files.readAllBytes(meta.path());
    }

    /** Total raw file size of a snapshot — the byte count a chunked transfer must cover. */
    public long rawSize(SnapshotMetadata meta) throws IOException {
        return Files.size(meta.path());
    }

    /**
     * Read one chunk of a snapshot file directly from disk. Streaming chunks this way
     * (instead of {@link #readRaw} materializing the whole file per lagging follower)
     * keeps leader heap usage flat regardless of snapshot size or follower count.
     */
    public byte[] readChunk(SnapshotMetadata meta, long offset, int maxLen) throws IOException {
        try (FileChannel fc = FileChannel.open(meta.path(), READ)) {
            long size = fc.size();
            if (offset < 0 || offset >= size) {
                return new byte[0];
            }
            int len = (int) Math.min(maxLen, size - offset);
            ByteBuffer buf = ByteBuffer.allocate(len);
            fc.position(offset);
            readAll(fc, buf);
            return buf.array();
        }
    }

    /**
     * Write one chunk of an incoming snapshot from a leader.
     *
     * <p>The {@link FileChannel} is held open across calls (rather than being
     * opened and closed per chunk) to avoid ~16 000 open/fsync/close syscalls for
     * a large snapshot. A periodic fsync every {@value #CHUNK_FSYNC_INTERVAL} bytes
     * bounds crash-recovery loss to at most one interval without paying per-chunk.
     *
     * <p>An offset of 0 starts a fresh temp file; subsequent offsets append to it.
     */
    public void writeChunk(int offset, byte[] data) throws IOException {
        if (offset == 0) {
            // Close any in-progress channel from a previous (possibly incomplete) transfer
            // before starting a fresh one.
            closeChunkChannel();
            chunkedTempFile = snapshotDir.resolve("incoming.tmp");
            Files.deleteIfExists(chunkedTempFile);
            chunkChannel = FileChannel.open(chunkedTempFile, WRITE, CREATE, APPEND);
        } else if (chunkChannel == null || chunkedTempFile == null) {
            // A non-initial chunk arrived with no assembly in progress (e.g. this node
            // restarted mid-transfer). Fail cleanly so the leader restarts from offset 0.
            throw new IOException("snapshot chunk at offset " + offset
                + " with no assembly in progress");
        } else {
            // A chunk must land exactly at the end of the assembly. A duplicated or
            // reordered chunk would otherwise corrupt the assembly in a way the CRC
            // only catches at finalize — forcing a full transfer restart.
            long assembled = chunkChannel.size();
            if (offset != assembled) {
                throw new IOException("snapshot chunk offset " + offset
                    + " does not match assembled size " + assembled);
            }
        }
        long sizeBefore = chunkChannel.size();
        writeAll(chunkChannel, ByteBuffer.wrap(data));
        // Fsync whenever we cross a CHUNK_FSYNC_INTERVAL boundary.
        long sizeAfter = chunkChannel.size();
        if ((sizeAfter / CHUNK_FSYNC_INTERVAL) > (sizeBefore / CHUNK_FSYNC_INTERVAL)) {
            chunkChannel.force(false);
        }
    }

    /**
     * Finalize an incoming chunked snapshot: validate CRC, cross-check header index/term
     * against the RPC-supplied values, then atomically rename to its permanent name.
     * Returns the metadata of the installed snapshot.
     */
    public SnapshotMetadata finalizeChunked(LogIndex lastIndex, Term lastTerm) throws IOException {
        if (chunkChannel == null || chunkedTempFile == null || !Files.exists(chunkedTempFile)) {
            throw new IOException("no chunked snapshot assembly in progress");
        }

        // Flush any buffered data and close the channel before reading back for validation.
        chunkChannel.force(false);
        closeChunkChannel();

        // Validate CRC.
        SnapshotMetadata tmpMeta = new SnapshotMetadata(lastIndex, lastTerm, chunkedTempFile);
        loadState(tmpMeta); // throws CorruptedSnapshotException if CRC invalid

        // Cross-check the file's stored index/term against what the leader told us via RPC.
        // A mismatch means the stream was corrupted in-flight in a way that coincidentally
        // produced a valid CRC (e.g. truncated header, byte-swap in the first 48 bytes).
        verifyHeaderIndexTerm(chunkedTempFile, lastIndex, lastTerm);

        Path finalPath = snapshotDir.resolve(
            String.format("%s%08d-term-%d%s",
                SNAP_PREFIX, lastIndex.value(), lastTerm.value(), SNAP_SUFFIX));
        Path tempToMove = chunkedTempFile;
        chunkedTempFile = null;
        Files.move(tempToMove, finalPath,
            StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        syncDir(snapshotDir); // persist the rename

        deleteOldSnapshots(finalPath);
        return new SnapshotMetadata(lastIndex, lastTerm, finalPath);
    }

    /**
     * Abandon an in-progress chunked assembly, deleting the temp file. Used when the
     * incoming snapshot turns out to be stale (older than what we have applied) so we
     * neither finalize it (which would clobber a newer snapshot) nor leak the temp file.
     */
    public void abortChunked() throws IOException {
        closeChunkChannel();
        if (chunkedTempFile != null) {
            Path temp = chunkedTempFile;
            chunkedTempFile = null;
            Files.deleteIfExists(temp);
        }
    }

    /**
     * How many bytes have been durably written to the assembly temp file so far.
     * Returned to the leader in each chunk response so it can resume streaming from
     * this offset on a transient failure instead of always restarting from 0.
     * Returns 0 when no assembly is in progress.
     */
    public long assembledBytes() {
        if (chunkChannel != null) {
            try {
                return chunkChannel.size();
            } catch (IOException e) {
                return 0L;
            }
        }
        Path tmp = chunkedTempFile;
        if (tmp == null) {
            return 0L;
        }
        try {
            return Files.exists(tmp) ? Files.size(tmp) : 0L;
        } catch (IOException e) {
            return 0L;
        }
    }

    /** Close and null out the persistent chunk channel. */
    private void closeChunkChannel() {
        if (chunkChannel != null) {
            try {
                chunkChannel.close();
            } catch (IOException ignored) {
                // best-effort close
            }
            chunkChannel = null;
        }
    }

    /**
     * Read the assembled temp file's header and verify that the stored index/term
     * match the values the leader supplied in the InstallSnapshot RPC.  A mismatch
     * indicates in-flight corruption that produced a coincidentally valid CRC.
     */
    private void verifyHeaderIndexTerm(Path file, LogIndex expectedIndex, Term expectedTerm)
            throws IOException {
        try (FileChannel fc = FileChannel.open(file, READ)) {
            ByteBuffer hdr = ByteBuffer.allocate(HEADER_SIZE);
            readAll(fc, hdr);
            hdr.flip();
            hdr.getLong();  // magic (already checked by loadState)
            long fileIndex = hdr.getLong();
            long fileTerm  = hdr.getLong();
            if (fileIndex != expectedIndex.value() || fileTerm != expectedTerm.value()) {
                throw new CorruptedSnapshotException(
                    "snapshot header index/term mismatch: file=" + fileIndex + "/" + fileTerm
                    + " rpc=" + expectedIndex.value() + "/" + expectedTerm.value());
            }
        }
    }

    // -----------------------------------------------------------------------

    private SnapshotMetadata readMetadata(Path path) {
        try (FileChannel fc = FileChannel.open(path, READ)) {
            ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
            readAll(fc, header);
            header.flip();
            header.getLong(); // magic
            long indexVal = header.getLong();
            long termVal  = header.getLong();
            return new SnapshotMetadata(LogIndex.of(indexVal), Term.of(termVal), path);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Retain the newest {@link #RETAINED_SNAPSHOTS} snapshots (always including
     * {@code keepPath}) and delete the rest, so a corrupt newest file still leaves
     * a fallback for {@link #loadLatestValidState()}.
     */
    private void deleteOldSnapshots(Path keepPath) throws IOException {
        List<Path> newestFirst = snapshotsNewestFirst();
        int kept = 0;
        for (Path p : newestFirst) {
            if (p.equals(keepPath) || kept < RETAINED_SNAPSHOTS) {
                kept++;
                continue;
            }
            try {
                Files.deleteIfExists(p);
            } catch (IOException ignored) {
                // best-effort cleanup of old snapshots
            }
        }
    }

    private static byte[] gzip(byte[] raw) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream(Math.max(64, raw.length / 4));
        try (GZIPOutputStream gz = new GZIPOutputStream(baos)) {
            gz.write(raw);
        }
        return baos.toByteArray();
    }

    private static byte[] gunzip(byte[] compressed) throws IOException {
        try (GZIPInputStream gz = new GZIPInputStream(new ByteArrayInputStream(compressed))) {
            return gz.readAllBytes();
        }
    }

    /** Best-effort directory fsync so a rename is durable; a no-op where unsupported (e.g. Windows). */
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

    private static void readAll(FileChannel fc, ByteBuffer buf) throws IOException {
        while (buf.hasRemaining()) {
            int n = fc.read(buf);
            if (n == -1) {
                break;
            }
        }
    }
}
