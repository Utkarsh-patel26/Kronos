package io.kronos.network.auth;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;

/**
 * Wire codec for the {@code CLUSTER_AUTH} handshake frame (Item 27).
 *
 * <p>When {@code cluster.secret} is configured, every outbound TCP connection to the
 * Raft port must send this frame as its <em>first bytes</em> before any Raft RPCs.
 * The receiver validates the HMAC and rejects connections that fail.
 *
 * <h3>Request wire layout</h3>
 * <pre>
 *   [8]    random nonce
 *   [2+N]  sender nodeId (DataOutputStream.writeUTF)
 *   [32]   HMAC-SHA256( secret, "KRONOS-PEER-AUTH:" + nodeId + ":" + hex(nonce) )
 * </pre>
 *
 * <h3>Response wire layout</h3>
 * <pre>
 *   [1]  success (1 = accepted, 0 = rejected)
 * </pre>
 *
 * <p>The HMAC covers both the sender identity and the nonce, so a captured frame cannot
 * be replayed (different nonce every connect) and cannot be forged without the secret
 * (HMAC integrity). Connections whose HMAC fails are closed immediately; the node does
 * not send a rejection response to avoid leaking information to scanners.
 */
public final class ClusterAuthCodec {

    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final int HMAC_LEN = 32;
    private static final int NONCE_LEN = 8;
    private static final String MSG_PREFIX = "KRONOS-PEER-AUTH:";
    private static final SecureRandom RANDOM = new SecureRandom();

    private ClusterAuthCodec() {}

    /** Encode an auth request for the given nodeId, signed with the cluster secret. */
    public static byte[] encodeRequest(String nodeId, String secret) {
        byte[] nonce = new byte[NONCE_LEN];
        RANDOM.nextBytes(nonce);
        byte[] hmac = computeHmac(secret, nodeId, nonce);
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(NONCE_LEN + 2 + nodeId.length() + HMAC_LEN);
            DataOutputStream dos = new DataOutputStream(baos);
            dos.write(nonce);
            dos.writeUTF(nodeId);
            dos.write(hmac);
            dos.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("encode ClusterAuth", e);
        }
    }

    /**
     * Decode a CLUSTER_AUTH request body and validate the HMAC.
     *
     * @return the sender's claimed nodeId if the HMAC is valid
     * @throws SecurityException if the HMAC does not match
     */
    public static String decodeAndVerifyRequest(byte[] body, String secret) {
        try {
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(body));
            byte[] nonce = new byte[NONCE_LEN];
            dis.readFully(nonce);
            String nodeId = dis.readUTF();
            if (dis.available() < HMAC_LEN) {
                throw new SecurityException("cluster auth frame truncated");
            }
            byte[] receivedHmac = new byte[HMAC_LEN];
            dis.readFully(receivedHmac);
            byte[] expectedHmac = computeHmac(secret, nodeId, nonce);
            if (!constantTimeEquals(expectedHmac, receivedHmac)) {
                throw new SecurityException("cluster auth HMAC mismatch from claimed node: " + nodeId);
            }
            return nodeId;
        } catch (IOException e) {
            throw new UncheckedIOException("decode ClusterAuth", e);
        }
    }

    /** Encode a successful auth response. */
    public static byte[] encodeResponse(boolean success) {
        return new byte[]{(byte) (success ? 1 : 0)};
    }

    /** Decode an auth response body; returns true if the server accepted the credentials. */
    public static boolean decodeResponse(byte[] body) {
        return body.length > 0 && body[0] == 1;
    }

    private static byte[] computeHmac(String secret, String nodeId, byte[] nonce) {
        try {
            Mac mac = Mac.getInstance(HMAC_ALGORITHM);
            mac.init(new SecretKeySpec(
                secret.getBytes(StandardCharsets.UTF_8), HMAC_ALGORITHM));
            mac.update((MSG_PREFIX + nodeId + ":").getBytes(StandardCharsets.UTF_8));
            mac.update(toHex(nonce).getBytes(StandardCharsets.UTF_8));
            return mac.doFinal();
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new IllegalStateException("HMAC-SHA256 not available", e);
        }
    }

    private static String toHex(byte[] b) {
        StringBuilder sb = new StringBuilder(b.length * 2);
        for (byte v : b) {
            sb.append(String.format("%02x", v & 0xFF));
        }
        return sb.toString();
    }

    /** Constant-time comparison to prevent timing attacks. */
    private static boolean constantTimeEquals(byte[] a, byte[] b) {
        if (a.length != b.length) {
            return false;
        }
        int diff = 0;
        for (int i = 0; i < a.length; i++) {
            diff |= a[i] ^ b[i];
        }
        return diff == 0;
    }
}
