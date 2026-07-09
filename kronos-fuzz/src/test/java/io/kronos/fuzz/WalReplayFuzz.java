package io.kronos.fuzz;

import com.code_intelligence.jazzer.junit.FuzzTest;
import io.kronos.storage.wal.CorruptedWalException;
import io.kronos.storage.wal.WriteAheadLog;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Coverage-guided fuzz harness for WAL segment replay.
 *
 * <p>The harness prepends a valid 32-byte WAL header to the fuzz bytes, writes
 * the combined bytes to a temp file named as a WAL segment, opens a
 * {@link WriteAheadLog} pointed at that directory (which triggers
 * {@code recover()}), then discards the result.
 *
 * <p>Acceptable outcomes:
 * <ul>
 *   <li>Normal return — fuzz data decoded as zero or more valid records.
 *   <li>{@link CorruptedWalException} — expected for CRC mismatches in non-final segments.
 *   <li>{@link IOException} — expected for OS-level failures on a malformed file.
 * </ul>
 * Any other unchecked exception (NPE, AIOOBE, OOME, etc.) is a bug.
 */
public class WalReplayFuzz {

    /** WAL segment magic from WriteAheadLog: {@code 0x4B524F4E4F530000L} ("KRONOS\0\0"). */
    private static final long WAL_MAGIC = 0x4B524F4E4F530000L;

    /** WAL header is 32 bytes: magic(8) + firstIndex(8) + createdAt(8) + reserved(8). */
    private static final int HEADER_SIZE = 32;

    /**
     * Builds a WAL segment file: a valid 32-byte header followed by the raw fuzz bytes.
     * Using firstIndex=1 so the segment is named {@code segment-0000000000000001.wal}.
     */
    private static byte[] buildSegment(byte[] fuzzBody) {
        ByteBuffer buf = ByteBuffer.allocate(HEADER_SIZE + fuzzBody.length);
        buf.putLong(WAL_MAGIC);
        buf.putLong(1L);                      // firstIndex
        buf.putLong(System.currentTimeMillis()); // createdAt
        buf.putShort((short) 1);              // format version (item 171)
        buf.putShort((short) 0);              // reserved padding
        buf.putInt(0);                        // rest of reserved field
        buf.put(fuzzBody);
        return buf.array();
    }

    @FuzzTest
    public void fuzzWalReplay(byte[] data) throws IOException {
        Path walDir = Files.createTempDirectory("kronos-fuzz-wal-");
        try {
            // Write the fuzz bytes as a single WAL segment file.
            Path segFile = walDir.resolve("segment-0000000000000001.wal");
            Files.write(segFile, buildSegment(data));

            // Opening WriteAheadLog calls loadExistingSegments() + recover() internally
            // when the caller invokes recover().  We call recover() explicitly after open.
            try (WriteAheadLog wal = new WriteAheadLog(walDir)) {
                wal.recover();
            } catch (CorruptedWalException e) {
                // CRC mismatch in a non-final segment — documented failure mode.
            } catch (IOException e) {
                // I/O error — acceptable for a malformed file on some paths.
            }
        } finally {
            // Best-effort cleanup of the temp directory.
            try (var ds = Files.newDirectoryStream(walDir)) {
                for (Path p : ds) {
                    Files.deleteIfExists(p);
                }
            } catch (IOException ignored) {
                // Cleanup failure is not a test failure.
            }
            Files.deleteIfExists(walDir);
        }
    }
}
