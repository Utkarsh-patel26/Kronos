package io.kronos.server.tools;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.zip.CRC32;

/**
 * Standalone CLI tool that copies a Kronos data directory to a new location,
 * verifying CRC integrity of WAL records and snapshot magic during the transfer.
 *
 * <p>Usage:
 * <pre>
 * java -cp kronos-server-all.jar io.kronos.server.tools.DataMigrator \
 *     --from &lt;srcDir&gt; --to &lt;dstDir&gt; [--verify-only]
 * </pre>
 *
 * <p>Source layout expected:
 * <ul>
 *   <li>{@code <src>/wal/segment-*.wal}</li>
 *   <li>{@code <src>/snapshots/snapshot-*.snap}</li>
 * </ul>
 */
public final class DataMigrator {

    // WAL format constants (must match WriteAheadLog)
    private static final int WAL_HEADER_SIZE    = 32;
    private static final int RECORD_OVERHEAD    = 24; // term(8)+index(8)+pLen(4)+crc(4)
    private static final long WAL_MAGIC         = 0x4B524F4E4F530000L;

    // Snapshot format constants (must match SnapshotManager)
    private static final long SNAPSHOT_MAGIC    = 0x534E415053484F54L; // "SNAPSHOT"
    private static final int  SNAP_HEADER_SIZE  = 48;

    private static final PrintStream OUT = System.out;
    private static final PrintStream ERR = System.err;

    private DataMigrator() {}

    /** Entry point. */
    public static void main(String[] args) {
        String from       = null;
        String to         = null;
        boolean verifyOnly = false;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--from":
                    if (i + 1 < args.length) { from = args[++i]; }
                    break;
                case "--to":
                    if (i + 1 < args.length) { to = args[++i]; }
                    break;
                case "--verify-only":
                    verifyOnly = true;
                    break;
                default:
                    ERR.println("Unknown argument: " + args[i]);
                    printUsage();
                    System.exit(2);
            }
        }

        if (from == null || (to == null && !verifyOnly)) {
            ERR.println("Missing required arguments.");
            printUsage();
            System.exit(2);
        }
        if (verifyOnly && from == null) {
            ERR.println("--verify-only requires --from.");
            printUsage();
            System.exit(2);
        }

        Path srcDir = Paths.get(from);
        Path dstDir = (to != null) ? Paths.get(to) : null;

        try {
            int[] result = run(srcDir, dstDir, verifyOnly);
            OUT.printf("Migration complete: %d WAL segments, %d total WAL records, %d snapshots%n",
                result[0], result[1], result[2]);
        } catch (MigrationException e) {
            ERR.println("ERROR: " + e.getMessage());
            System.exit(1);
        } catch (IOException e) {
            ERR.println("I/O error: " + e.getMessage());
            System.exit(1);
        }
    }

    /**
     * Run the migration/verification.
     *
     * @return int[3] = {walSegmentCount, totalWalRecords, snapshotCount}
     */
    private static int[] run(Path srcDir, Path dstDir, boolean verifyOnly)
            throws IOException, MigrationException {

        Path srcWal       = srcDir.resolve("wal");
        Path srcSnapshots = srcDir.resolve("snapshots");

        if (!verifyOnly) {
            Files.createDirectories(dstDir.resolve("wal"));
            Files.createDirectories(dstDir.resolve("snapshots"));
        }

        int walSegments   = 0;
        int totalRecords  = 0;
        int snapshotsCopied = 0;

        // --- WAL segments ---
        List<Path> walFiles = listSorted(srcWal, "segment-*.wal");
        for (Path walFile : walFiles) {
            int records = verifyWal(walFile);
            OUT.printf("Copied segment %s: %d records OK%n", walFile.getFileName(), records);
            if (!verifyOnly) {
                Path dst = dstDir.resolve("wal").resolve(walFile.getFileName());
                Files.copy(walFile, dst, StandardCopyOption.REPLACE_EXISTING);
            }
            walSegments++;
            totalRecords += records;
        }

        // --- Snapshots: copy only the latest (highest index) ---
        List<Path> snapFiles = listSorted(srcSnapshots, "snapshot-*.snap");
        if (!snapFiles.isEmpty()) {
            Path latest = findLatestSnapshot(snapFiles);
            verifySnapshot(latest);
            OUT.printf("Copied snapshot %s%n", latest.getFileName());
            if (!verifyOnly) {
                Path dst = dstDir.resolve("snapshots").resolve(latest.getFileName());
                Files.copy(latest, dst, StandardCopyOption.REPLACE_EXISTING);
            }
            snapshotsCopied = 1;
        }

        return new int[]{walSegments, totalRecords, snapshotsCopied};
    }

    /**
     * Read and verify all records in a WAL segment. Returns the number of valid records.
     * Throws {@link MigrationException} on any CRC mismatch or structural error.
     */
    private static int verifyWal(Path seg) throws IOException, MigrationException {
        int count = 0;
        try (FileChannel fc = FileChannel.open(seg, StandardOpenOption.READ)) {
            long fileSize = fc.size();
            if (fileSize < WAL_HEADER_SIZE) {
                // Too short to contain a header: no records.
                return 0;
            }

            // Validate WAL magic.
            ByteBuffer header = ByteBuffer.allocate(WAL_HEADER_SIZE);
            readFully(fc, header, seg);
            header.flip();
            long magic = header.getLong();
            if (magic != WAL_MAGIC) {
                throw new MigrationException(
                    "Bad WAL magic in " + seg.getFileName() + ": 0x" + Long.toHexString(magic));
            }
            // skip firstIndex(8), createdAt(8), reserved(8)

            ByteBuffer lenBuf = ByteBuffer.allocate(4);
            while (fc.position() < fileSize) {
                lenBuf.clear();
                int got = readSome(fc, lenBuf);
                if (got == 0) {
                    break; // clean EOF
                }
                if (got < 4) {
                    // Partial length field — torn tail at end of file (treat as end-of-log).
                    break;
                }
                lenBuf.flip();
                int recLen = lenBuf.getInt();
                if (recLen <= 0) {
                    throw new MigrationException(
                        "Non-positive record length " + recLen + " in " + seg.getFileName());
                }
                long remaining = fileSize - fc.position();
                if (recLen > remaining) {
                    // Torn tail: last record partially written; stop here.
                    break;
                }

                ByteBuffer rec = ByteBuffer.allocate(recLen);
                readFully(fc, rec, seg);
                rec.flip();

                long termVal  = rec.getLong();
                long indexVal = rec.getLong();
                int  pLen     = rec.getInt();
                if (pLen < 0 || pLen != recLen - RECORD_OVERHEAD) {
                    throw new MigrationException(
                        "Inconsistent payload length " + pLen + " (recLen=" + recLen
                        + ") at index " + indexVal + " in " + seg.getFileName());
                }
                byte[] payload = new byte[pLen];
                rec.get(payload);
                int storedCrc = rec.getInt();

                int computed = computeCrc(termVal, indexVal, payload);
                if (computed != storedCrc) {
                    throw new MigrationException(
                        "CRC32 mismatch at index " + indexVal + " in " + seg.getFileName());
                }
                count++;
            }
        }
        return count;
    }

    /**
     * Validate a snapshot file by checking its header magic bytes.
     * Throws {@link MigrationException} if the magic is wrong.
     */
    private static void verifySnapshot(Path snap) throws IOException, MigrationException {
        if (Files.size(snap) < SNAP_HEADER_SIZE) {
            throw new MigrationException(
                "Snapshot file too small (< " + SNAP_HEADER_SIZE + " bytes): " + snap.getFileName());
        }
        try (FileChannel fc = FileChannel.open(snap, StandardOpenOption.READ)) {
            ByteBuffer header = ByteBuffer.allocate(8);
            readFully(fc, header, snap);
            header.flip();
            long magic = header.getLong();
            if (magic != SNAPSHOT_MAGIC) {
                throw new MigrationException(
                    "Bad snapshot magic in " + snap.getFileName()
                    + ": 0x" + Long.toHexString(magic));
            }
        }
    }

    /**
     * Among all snapshot files, return the one with the highest numeric index
     * parsed from the filename {@code snapshot-<index>-term-<term>.snap}.
     */
    private static Path findLatestSnapshot(List<Path> snapFiles) {
        Path best  = null;
        long bestIdx = -1L;
        for (Path p : snapFiles) {
            long idx = parseSnapshotIndex(p.getFileName().toString());
            if (idx > bestIdx) {
                bestIdx = idx;
                best    = p;
            }
        }
        return best;
    }

    /**
     * Parse the numeric index from a snapshot filename.
     * Format: {@code snapshot-<index>-term-<term>.snap}.
     * Returns -1 if unparseable.
     */
    private static long parseSnapshotIndex(String filename) {
        // Example: snapshot-00000042-term-3.snap
        String prefix = "snapshot-";
        String suffix = ".snap";
        if (!filename.startsWith(prefix) || !filename.endsWith(suffix)) {
            return -1L;
        }
        String inner = filename.substring(prefix.length(), filename.length() - suffix.length());
        int dashTerm = inner.indexOf("-term-");
        if (dashTerm < 0) {
            return -1L;
        }
        try {
            return Long.parseLong(inner.substring(0, dashTerm));
        } catch (NumberFormatException e) {
            return -1L;
        }
    }

    /**
     * List files in {@code dir} matching {@code glob}, sorted lexicographically
     * (which equals index order for zero-padded WAL segment names).
     * Returns an empty list if the directory doesn't exist.
     */
    private static List<Path> listSorted(Path dir, String glob) throws IOException {
        List<Path> result = new ArrayList<>();
        if (!Files.isDirectory(dir)) {
            return result;
        }
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir, glob)) {
            for (Path p : ds) {
                result.add(p);
            }
        }
        result.sort(Comparator.comparing(p -> p.getFileName().toString()));
        return result;
    }

    /** Compute CRC32 over term(8) + index(8) + payload. */
    private static int computeCrc(long term, long index, byte[] payload) {
        CRC32 crc = new CRC32();
        ByteBuffer buf = ByteBuffer.allocate(8 + 8 + payload.length);
        buf.putLong(term);
        buf.putLong(index);
        buf.put(payload);
        crc.update(buf.array());
        return (int) crc.getValue();
    }

    /** Read {@code buf.remaining()} bytes fully from {@code fc}, throwing on short read. */
    private static void readFully(FileChannel fc, ByteBuffer buf, Path seg) throws IOException {
        while (buf.hasRemaining()) {
            int n = fc.read(buf);
            if (n == -1) {
                throw new IOException("Unexpected EOF in " + seg.getFileName());
            }
        }
    }

    /**
     * Read up to {@code buf.remaining()} bytes from {@code fc}; returns the number
     * of bytes actually read (may be 0 at EOF).
     */
    private static int readSome(FileChannel fc, ByteBuffer buf) throws IOException {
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

    private static void printUsage() {
        ERR.println("Usage: DataMigrator --from <srcDir> --to <dstDir> [--verify-only]");
    }

    /** Signals a verification failure during migration. */
    private static final class MigrationException extends Exception {
        MigrationException(String message) {
            super(message);
        }
    }
}
