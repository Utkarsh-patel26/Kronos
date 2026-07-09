package io.kronos.restore;

import io.kronos.common.log.KronosLogger;
import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.Term;
import io.kronos.server.kv.KvStateMachine;
import io.kronos.storage.snapshot.SnapshotManager;
import io.kronos.storage.snapshot.SnapshotMetadata;
import io.kronos.storage.wal.WriteAheadLog;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * Point-in-time restore tool (item 130).
 *
 * <p>Combines a snapshot with WAL segments to rebuild the KV store as of any retained
 * log index. Useful for disaster recovery when live replication is unavailable.
 *
 * <p>Usage:
 * <pre>{@code
 * java -jar kronos-restore.jar --data-dir <path> [--target-index <N>] [--output-snapshot <path>]
 * }</pre>
 *
 * <ul>
 *   <li>{@code --data-dir}        : root data directory containing {@code snapshots/} and
 *                                    {@code wal/} subdirectories (required).</li>
 *   <li>{@code --target-index}    : replay WAL entries only up to this log index (default:
 *                                    all available entries).</li>
 *   <li>{@code --output-snapshot} : write the restored state as a new snapshot file at
 *                                    this path instead of dumping keys to stdout.</li>
 * </ul>
 */
public final class RestoreTool {

    private static final KronosLogger log = KronosLogger.named("RestoreTool");

    /** Snapshot file header is 48 bytes; we read only the first 24 (magic+index+term). */
    private static final int SNAP_HEADER_PREFIX = 24;

    private RestoreTool() { }

    @SuppressWarnings("PMD.SystemPrintln")
    public static void main(String[] args) {
        try {
            run(args);
        } catch (IllegalArgumentException e) {
            System.err.println("ERROR: " + e.getMessage());
            System.err.println("Usage: restore-tool --data-dir <path>"
                + " [--target-index <N>] [--output-snapshot <path>]");
            System.exit(1);
        } catch (IOException e) {
            System.err.println("ERROR: " + e.getMessage());
            System.exit(2);
        }
    }

    private static void run(String[] args) throws IOException {
        String dataDirArg     = null;
        long   targetIndex    = Long.MAX_VALUE;
        String outputSnapshot = null;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--data-dir" -> {
                    if (++i >= args.length) {
                        throw new IllegalArgumentException("--data-dir requires a value");
                    }
                    dataDirArg = args[i];
                }
                case "--target-index" -> {
                    if (++i >= args.length) {
                        throw new IllegalArgumentException("--target-index requires a value");
                    }
                    try {
                        targetIndex = Long.parseLong(args[i]);
                    } catch (NumberFormatException e) {
                        throw new IllegalArgumentException(
                            "--target-index must be a positive long integer");
                    }
                }
                case "--output-snapshot" -> {
                    if (++i >= args.length) {
                        throw new IllegalArgumentException("--output-snapshot requires a value");
                    }
                    outputSnapshot = args[i];
                }
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }
        if (dataDirArg == null) {
            throw new IllegalArgumentException("--data-dir is required");
        }

        Path dataDir     = Path.of(dataDirArg);
        Path snapshotDir = dataDir.resolve("snapshots");
        Path walDir      = dataDir.resolve("wal");

        // Step 1: find the best snapshot at or before targetIndex.
        SnapshotMetadata snapMeta = findBestSnapshot(snapshotDir, targetIndex);
        long snapIndex = 0L;
        Term snapTerm  = Term.ZERO;
        KvStateMachine sm = new KvStateMachine();

        if (snapMeta != null) {
            SnapshotManager snapManager = new SnapshotManager(snapshotDir);
            byte[] state = snapManager.loadState(snapMeta);
            sm.installSnapshot(state);
            snapIndex = snapMeta.lastIncludedIndex().value();
            snapTerm  = snapMeta.lastIncludedTerm();
            log.info("loaded snapshot at index %d (term %d)", snapIndex, snapTerm.value());
        } else {
            log.info("no snapshot found; starting from empty state");
        }

        // Step 2: replay WAL entries after the snapshot boundary up to targetIndex.
        int    walReplayed = 0;
        long   finalIndex  = snapIndex;
        Term   finalTerm   = snapTerm;

        if (Files.isDirectory(walDir)) {
            WriteAheadLog wal = new WriteAheadLog(walDir);
            try {
                List<LogEntry> entries = wal.recover();
                for (LogEntry entry : entries) {
                    long idx = entry.index().value();
                    if (idx <= snapIndex) {
                        continue;
                    }
                    if (idx > targetIndex) {
                        break;
                    }
                    sm.apply(entry.index(), entry.payload());
                    walReplayed++;
                    finalIndex = idx;
                    finalTerm  = entry.term();
                }
            } finally {
                wal.close();
            }
        } else {
            log.info("WAL directory not found at %s — skipping WAL replay", walDir);
        }

        int keyCount = sm.keys().size();

        PrintStream err = System.err;
        err.println("=== Kronos Point-in-Time Restore ===");
        err.printf("Snapshot index used : %d%n", snapIndex);
        err.printf("WAL entries replayed: %d%n", walReplayed);
        err.printf("Final applied index : %d%n", finalIndex);
        err.printf("Key count           : %d%n", keyCount);

        if (outputSnapshot != null) {
            writeOutputSnapshot(sm, finalIndex, finalTerm, outputSnapshot, err);
        } else {
            dumpKeys(sm);
        }
    }

    private static void writeOutputSnapshot(KvStateMachine sm, long finalIndex,
            Term finalTerm, String outputSnapshot, PrintStream err) throws IOException {
        Path outFile   = Path.of(outputSnapshot);
        Path outParent = outFile.toAbsolutePath().getParent();
        if (outParent == null) {
            outParent = Path.of(".");
        }
        // Use a temp sub-directory so SnapshotManager's housekeeping (deleteOldSnapshots)
        // does not touch any existing snapshots in the data directory.
        Path tmpSnapDir = Files.createTempDirectory(outParent, "kronos-restore-tmp-");
        try {
            SnapshotManager outManager = new SnapshotManager(tmpSnapDir);
            byte[] snapshotBytes = sm.takeSnapshot();
            SnapshotMetadata saved = outManager.save(
                LogIndex.of(finalIndex), finalTerm, snapshotBytes);
            Files.move(saved.path(), outFile, StandardCopyOption.REPLACE_EXISTING);
            err.printf("Snapshot written to : %s%n", outFile.toAbsolutePath());
        } finally {
            // Clean up the temp snapshot directory (it should be empty after the move).
            try (Stream<Path> files = Files.list(tmpSnapDir)) {
                files.forEach(p -> {
                    try {
                        Files.deleteIfExists(p);
                    } catch (IOException ignored) {
                        // best-effort cleanup
                    }
                });
            }
            Files.deleteIfExists(tmpSnapDir);
        }
    }

    private static void dumpKeys(KvStateMachine sm) {
        Base64.Encoder b64      = Base64.getEncoder();
        List<String>   keys     = sm.keys();
        keys.sort(Comparator.naturalOrder());
        PrintStream    stdout   = System.out;
        for (String key : keys) {
            byte[] value = sm.get(key);
            if (value != null) {
                stdout.println(key + "=" + b64.encodeToString(value));
            }
        }
    }

    /**
     * Returns the snapshot whose {@code lastIncludedIndex} is the highest value
     * that is still ≤ {@code targetIndex}, or {@code null} when no such snapshot exists.
     */
    private static SnapshotMetadata findBestSnapshot(Path snapshotDir, long targetIndex)
            throws IOException {
        if (!Files.isDirectory(snapshotDir)) {
            return null;
        }
        Optional<Path> best;
        try (Stream<Path> stream = Files.list(snapshotDir)) {
            best = stream
                .filter(p -> isSnapFile(p))
                .filter(p -> parseSnapIndex(p) >= 0 && parseSnapIndex(p) <= targetIndex)
                .max(Comparator.comparingLong(RestoreTool::parseSnapIndex));
        }
        return best.isPresent() ? readSnapMetadata(best.get()) : null;
    }

    private static boolean isSnapFile(Path p) {
        Path fname = p.getFileName();
        if (fname == null) {
            return false;
        }
        String n = fname.toString();
        return n.startsWith("snapshot-") && n.endsWith(".snap");
    }

    /** Parses the {@code lastIncludedIndex} out of a {@code snapshot-NNNN-term-T.snap} name. */
    private static long parseSnapIndex(Path p) {
        Path fname = p.getFileName();
        if (fname == null) {
            return -1L;
        }
        String name  = fname.toString();
        int    start = "snapshot-".length();
        int    dash  = name.indexOf("-term-", start);
        if (dash < 0) {
            return -1L;
        }
        try {
            return Long.parseLong(name.substring(start, dash));
        } catch (NumberFormatException e) {
            return -1L;
        }
    }

    /**
     * Reads the first 24 bytes of the snapshot header to extract index and term,
     * returning a {@link SnapshotMetadata} without a full CRC validation — the full
     * validation is deferred to {@link SnapshotManager#loadState} when the snapshot
     * is actually read.
     */
    private static SnapshotMetadata readSnapMetadata(Path path) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(SNAP_HEADER_PREFIX);
        try (FileChannel fc = FileChannel.open(path, StandardOpenOption.READ)) {
            while (buf.hasRemaining()) {
                if (fc.read(buf) == -1) {
                    break;
                }
            }
        }
        buf.flip();
        if (buf.remaining() < SNAP_HEADER_PREFIX) {
            throw new IOException("snapshot file too short to read header: " + path.getFileName());
        }
        buf.getLong();  // magic — already know it's valid from the filename filter
        long idxVal  = buf.getLong();
        long termVal = buf.getLong();
        return new SnapshotMetadata(LogIndex.of(idxVal), Term.of(termVal), path);
    }
}
