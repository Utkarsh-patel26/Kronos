package io.kronos.server.auth;

import com.sun.net.httpserver.HttpExchange;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.X509Certificate;
import javax.net.ssl.SSLSession;

/** Extracts the client certificate DN from an mTLS exchange. */
public final class MtlsIdentityExtractor {

    private MtlsIdentityExtractor() {}

    /**
     * Returns the X.500 DN of the client certificate, or null if no certificate is present.
     */
    public static String extractDn(HttpExchange ex) {
        Object attr = ex.getAttribute("javax.net.ssl.SSLSession");
        if (!(attr instanceof SSLSession session)) return null;
        try {
            java.security.cert.Certificate[] certs = session.getPeerCertificates();
            if (certs == null || certs.length == 0) return null;
            if (!(certs[0] instanceof X509Certificate x509)) return null;
            return x509.getSubjectX500Principal().getName();
        } catch (Exception e) {
            return null;
        }
    }

    /** Returns the SHA-256 hex digest of the DN string. */
    public static String sha256hex(String dn) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(dn.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(64);
            for (byte b : hash) sb.append(String.format("%02x", b));
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }
}
