package io.kronos.storage.encryption;

import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.Term;
import io.kronos.storage.wal.WriteAheadLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for AES-256-GCM at-rest encryption of WAL records (item 134).
 */
class AtRestEncryptionWalTest {

    @TempDir
    Path tmpDir;

    private static byte[] randomKey() {
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        return key;
    }

    private static LogEntry entry(long term, long index, String payload) {
        return new LogEntry(Term.of(term), LogIndex.of(index), payload.getBytes());
    }

    // -----------------------------------------------------------------------
    // AtRestEncryption unit tests
    // -----------------------------------------------------------------------

    @Test
    void encryptDecryptRoundTrip() {
        byte[] key = randomKey();
        AtRestEncryption enc = buildEncryption(key);
        byte[] plaintext = "hello encryption".getBytes();
        byte[] blob = enc.encrypt(plaintext);
        byte[] recovered = enc.decrypt(blob);
        assertThat(recovered).isEqualTo(plaintext);
    }

    @Test
    void encryptedBlobDiffersFromPlaintext() {
        AtRestEncryption enc = buildEncryption(randomKey());
        byte[] plaintext = "secret data".getBytes();
        byte[] blob = enc.encrypt(plaintext);
        // The blob is [1 keyId][12 IV][ciphertext+tag] — at least 29 bytes for any non-empty input
        assertThat(blob.length).isGreaterThan(plaintext.length);
        // The blob should not simply contain the plaintext verbatim
        assertThat(containsSubarray(blob, plaintext)).isFalse();
    }

    @Test
    void differentIvEachEncrypt() {
        AtRestEncryption enc = buildEncryption(randomKey());
        byte[] plaintext = "same plaintext".getBytes();
        byte[] blob1 = enc.encrypt(plaintext);
        byte[] blob2 = enc.encrypt(plaintext);
        // IVs are at bytes 1-12; two encryptions of the same plaintext must differ
        assertThat(blob1).isNotEqualTo(blob2);
    }

    @Test
    void decryptWithWrongKeyFails() {
        byte[] key1 = randomKey();
        byte[] key2 = randomKey();
        AtRestEncryption enc1 = buildEncryption(key1);
        AtRestEncryption enc2 = buildEncryption(key2);
        byte[] blob = enc1.encrypt("data".getBytes());
        // Both instances use key id 0 but different key material — GCM auth tag fails
        assertThatThrownBy(() -> enc2.decrypt(blob))
            .isInstanceOf(RuntimeException.class)
            .hasMessageContaining("decryption failed");
    }

    @Test
    void keyRotationEncryptsWithActiveKey() {
        AtRestEncryption enc = buildEncryption(randomKey());
        // Add a second key and make it active
        byte[] key2 = randomKey();
        enc.addKey((byte) 1, key2);
        enc.setActiveKeyId((byte) 1);
        byte[] plaintext = "rotated".getBytes();
        byte[] blob = enc.encrypt(plaintext);
        // Key id byte should be 1
        assertThat(blob[0]).isEqualTo((byte) 1);
        // Decryption still works (key 1 is registered)
        assertThat(enc.decrypt(blob)).isEqualTo(plaintext);
    }

    @Test
    void keyRotationCanDecryptOldKeyBlobs() {
        byte[] key0 = randomKey();
        byte[] key1 = randomKey();
        AtRestEncryption enc = buildEncryption(key0);
        byte[] oldBlob = enc.encrypt("old".getBytes());
        enc.addKey((byte) 1, key1);
        enc.setActiveKeyId((byte) 1);
        // Can still decrypt blobs encrypted with key 0
        assertThat(enc.decrypt(oldBlob)).isEqualTo("old".getBytes());
    }

    @Test
    void fromFileMustBe32Bytes() throws Exception {
        Path tooShort = tmpDir.resolve("short.key");
        Files.write(tooShort, new byte[16]);
        assertThatThrownBy(() -> AtRestEncryption.fromFile(tooShort))
            .isInstanceOf(IOException.class)
            .hasMessageContaining("32 bytes");
    }

    // -----------------------------------------------------------------------
    // WAL integration: write encrypted, recover decrypted
    // -----------------------------------------------------------------------

    @Test
    void walEncryptedWriteAndRecovery() throws IOException {
        Path walDir = tmpDir.resolve("wal-enc");
        byte[] key = randomKey();
        AtRestEncryption enc = buildEncryption(key);

        // Write entries with encryption enabled
        LogEntry e1 = entry(1, 1, "put k1 v1");
        LogEntry e2 = entry(1, 2, "put k2 v2");
        LogEntry e3 = entry(2, 3, "del k1");
        try (WriteAheadLog wal = new WriteAheadLog(walDir)) {
            wal.setEncryption(enc);
            wal.persist(e1);
            wal.persist(e2);
            wal.persist(e3);
        }

        // Verify raw bytes on disk do NOT contain plaintext payloads
        Path[] segments = Files.list(walDir)
            .filter(p -> p.getFileName().toString().endsWith(".wal"))
            .toArray(Path[]::new);
        assertThat(segments).isNotEmpty();
        for (Path seg : segments) {
            byte[] raw = Files.readAllBytes(seg);
            assertThat(containsSubarray(raw, "put k1 v1".getBytes())).isFalse();
            assertThat(containsSubarray(raw, "put k2 v2".getBytes())).isFalse();
            assertThat(containsSubarray(raw, "del k1".getBytes())).isFalse();
        }

        // Recover with the same key — must get back the original payloads
        try (WriteAheadLog wal2 = new WriteAheadLog(walDir)) {
            wal2.setEncryption(buildEncryption(key));
            List<LogEntry> recovered = wal2.recover();
            assertThat(recovered).hasSize(3);
            assertThat(new String(recovered.get(0).payload())).isEqualTo("put k1 v1");
            assertThat(new String(recovered.get(1).payload())).isEqualTo("put k2 v2");
            assertThat(new String(recovered.get(2).payload())).isEqualTo("del k1");
        }
    }

    @Test
    void walWithoutEncryptionUnchanged() throws IOException {
        Path walDir = tmpDir.resolve("wal-plain");
        LogEntry e1 = entry(1, 1, "alpha");
        LogEntry e2 = entry(1, 2, "beta");

        try (WriteAheadLog wal = new WriteAheadLog(walDir)) {
            // No encryption set
            wal.persist(e1);
            wal.persist(e2);
        }

        try (WriteAheadLog wal2 = new WriteAheadLog(walDir)) {
            List<LogEntry> recovered = wal2.recover();
            assertThat(recovered).hasSize(2);
            assertThat(new String(recovered.get(0).payload())).isEqualTo("alpha");
            assertThat(new String(recovered.get(1).payload())).isEqualTo("beta");
        }
    }

    @Test
    void walTruncateWithEncryption() throws IOException {
        Path walDir = tmpDir.resolve("wal-trunc-enc");
        byte[] key = randomKey();

        LogEntry e1 = entry(1, 1, "a");
        LogEntry e2 = entry(1, 2, "b");
        LogEntry e3 = entry(1, 3, "c");

        try (WriteAheadLog wal = new WriteAheadLog(walDir)) {
            wal.setEncryption(buildEncryption(key));
            wal.persist(e1);
            wal.persist(e2);
            wal.persist(e3);
            // Truncate from index 3 — keep e1 and e2
            wal.truncateFrom(LogIndex.of(3));
        }

        try (WriteAheadLog wal2 = new WriteAheadLog(walDir)) {
            wal2.setEncryption(buildEncryption(key));
            List<LogEntry> recovered = wal2.recover();
            assertThat(recovered).hasSize(2);
            assertThat(new String(recovered.get(0).payload())).isEqualTo("a");
            assertThat(new String(recovered.get(1).payload())).isEqualTo("b");
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private static AtRestEncryption buildEncryption(byte[] key) {
        try {
            // Write key to a temp file and use fromFile
            Path tmp = Files.createTempFile("test-key-", ".bin");
            Files.write(tmp, key);
            tmp.toFile().deleteOnExit();
            return AtRestEncryption.fromFile(tmp);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static boolean containsSubarray(byte[] haystack, byte[] needle) {
        if (needle.length == 0) {
            return true;
        }
        outer:
        for (int i = 0; i <= haystack.length - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }
}
