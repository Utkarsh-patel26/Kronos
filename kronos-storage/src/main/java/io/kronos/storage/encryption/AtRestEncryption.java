package io.kronos.storage.encryption;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * AES-256-GCM at-rest encryption for WAL payloads and snapshot bodies (item 134).
 *
 * <p>Wire format of an encrypted blob:
 * {@code [1 byte keyId][12 bytes IV][N bytes ciphertext+GCM-tag(16 bytes)]}
 *
 * <p>Key files are raw 32-byte (256-bit) binary files. Multiple key versions
 * are supported for rotation: load them with {@link #addKey} keyed by a byte id (0-127).
 * Encryption always uses the active key; decryption uses the key-id in the blob.
 */
public final class AtRestEncryption {

    private static final int IV_LEN    = 12;
    private static final int TAG_BITS  = 128;
    private static final int KEY_BYTES = 32; // AES-256

    private static final SecureRandom RANDOM = new SecureRandom();

    private final Map<Byte, SecretKey> keys = new ConcurrentHashMap<>();
    private volatile byte activeKeyId;

    private AtRestEncryption() {}

    /** Load a single key from a 32-byte file. This key gets id=0 and becomes the active key. */
    public static AtRestEncryption fromFile(Path keyFile) throws IOException {
        byte[] raw = Files.readAllBytes(keyFile);
        if (raw.length != KEY_BYTES) {
            throw new IOException("key file must be exactly 32 bytes, got " + raw.length);
        }
        AtRestEncryption enc = new AtRestEncryption();
        enc.addKey((byte) 0, raw);
        enc.activeKeyId = 0;
        return enc;
    }

    /** Add or replace a key version. Byte id must be 0-127. */
    public void addKey(byte keyId, byte[] rawKey) {
        if (rawKey == null || rawKey.length != KEY_BYTES) {
            throw new IllegalArgumentException("key must be 32 bytes");
        }
        keys.put(keyId, new SecretKeySpec(rawKey.clone(), "AES"));
    }

    /** Set the active key id used for encryption. The key must already be loaded via addKey. */
    public void setActiveKeyId(byte keyId) {
        if (!keys.containsKey(keyId)) {
            throw new IllegalStateException("key id " + keyId + " not loaded");
        }
        this.activeKeyId = keyId;
    }

    /** Encrypt {@code plaintext}. Returns {@code [1 keyId][12 IV][ciphertext+tag]}. */
    public byte[] encrypt(byte[] plaintext) {
        byte keyId = activeKeyId;
        SecretKey key = keys.get(keyId);
        if (key == null) {
            throw new IllegalStateException("no active key for id " + keyId);
        }
        byte[] iv = new byte[IV_LEN];
        RANDOM.nextBytes(iv);
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, iv));
            byte[] ciphertext = cipher.doFinal(plaintext);
            ByteBuffer buf = ByteBuffer.allocate(1 + IV_LEN + ciphertext.length);
            buf.put(keyId);
            buf.put(iv);
            buf.put(ciphertext);
            return buf.array();
        } catch (GeneralSecurityException e) {
            throw new RuntimeException("encryption failed", e);
        }
    }

    /** Decrypt a blob produced by {@link #encrypt}. Throws on authentication failure. */
    public byte[] decrypt(byte[] blob) {
        if (blob.length < 1 + IV_LEN) {
            throw new IllegalArgumentException("blob too short");
        }
        ByteBuffer buf = ByteBuffer.wrap(blob);
        byte keyId = buf.get();
        byte[] iv = new byte[IV_LEN];
        buf.get(iv);
        byte[] ciphertext = new byte[buf.remaining()];
        buf.get(ciphertext);
        SecretKey key = keys.get(keyId);
        if (key == null) {
            throw new IllegalStateException("unknown key id " + keyId);
        }
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, iv));
            return cipher.doFinal(ciphertext);
        } catch (GeneralSecurityException e) {
            throw new RuntimeException("decryption failed -- data corrupt or wrong key", e);
        }
    }

    /** Returns true if encryption is available and configured. */
    public boolean isEnabled() {
        return !keys.isEmpty();
    }
}
