package io.kronos.server.security;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Item 135 — Vault-style seal/unseal guard.
 *
 * <p>When sealed, all client API calls are rejected with 503 until the correct
 * unseal token is presented to {@code POST /admin/unseal}. Protects at-rest
 * encrypted data (item 134) from a stolen disk: the data key is never written
 * to disk and the node serves nothing until explicitly unlocked.
 */
public final class SealManager {

    private final AtomicBoolean sealed;
    private final String unsealToken;

    /**
     * @param startSealed  when true the node starts in sealed state
     * @param unsealToken  token required to unseal; null means unseal is
     *                     unavailable until the node is restarted with the
     *                     property configured
     */
    public SealManager(boolean startSealed, String unsealToken) {
        this.sealed = new AtomicBoolean(startSealed);
        this.unsealToken = unsealToken;
    }

    public boolean isSealed() {
        return sealed.get();
    }

    /**
     * Unseals the node if the provided token matches.
     *
     * @throws IllegalStateException if the node is already unsealed
     * @throws SecurityException     if the token does not match or is not configured
     */
    public void unseal(String token) {
        if (!sealed.get()) {
            throw new IllegalStateException("node is not sealed");
        }
        if (unsealToken == null) {
            throw new SecurityException(
                "no unseal token configured — restart with seal.unseal.token set");
        }
        if (!constantTimeEquals(token, unsealToken)) {
            throw new SecurityException("invalid unseal token");
        }
        sealed.set(false);
    }

    /** Re-seals a running node (all subsequent requests are rejected until unsealed). */
    public void seal() {
        sealed.set(true);
    }

    private static boolean constantTimeEquals(String a, String b) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] ha = digest.digest(a.getBytes(StandardCharsets.UTF_8));
            digest.reset();
            byte[] hb = digest.digest(b.getBytes(StandardCharsets.UTF_8));
            return MessageDigest.isEqual(ha, hb);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
