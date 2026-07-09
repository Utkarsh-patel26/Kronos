package io.kronos.network.tls;

import io.kronos.common.log.KronosLogger;

import java.io.FileInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.security.KeyStore;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.TrustManagerFactory;

/** Provides an SSLContext loaded from a JKS keystore, with automatic hot-reload on file change. */
public final class TlsContextProvider {

    private static final KronosLogger log = KronosLogger.forClass(TlsContextProvider.class);

    private final Path   keystorePath;
    private final String keystorePassword;
    private final Path   truststorePath; // may be null
    private final long   reloadIntervalSeconds;
    private volatile SSLContext  current;
    private volatile FileTime    lastKeystoreModified;
    private final ScheduledExecutorService scheduler;
    /** True when a truststore was configured — peer identities can be verified,
     *  so inbound (server-mode) engines require the peer to present its own
     *  certificate too (mutual TLS) rather than only authenticating this side. */
    private final boolean mutualTls;

    public TlsContextProvider(String keystorePath, String keystorePassword,
                               String truststorePath, long reloadIntervalSeconds) throws Exception {
        this.keystorePath          = Path.of(keystorePath);
        this.keystorePassword      = keystorePassword != null ? keystorePassword : "";
        this.truststorePath        = truststorePath != null ? Path.of(truststorePath) : null;
        this.reloadIntervalSeconds = reloadIntervalSeconds > 0 ? reloadIntervalSeconds : 3600L;
        this.mutualTls             = this.truststorePath != null && Files.exists(this.truststorePath);
        this.current               = loadContext();
        this.lastKeystoreModified  = Files.getLastModifiedTime(this.keystorePath);
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "tls-reload");
            t.setDaemon(true);
            return t;
        });
        startHotReload();
    }

    private SSLContext loadContext() throws Exception {
        KeyStore ks = KeyStore.getInstance("JKS");
        try (FileInputStream fis = new FileInputStream(keystorePath.toFile())) {
            ks.load(fis, keystorePassword.toCharArray());
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance("SunX509");
        kmf.init(ks, keystorePassword.toCharArray());
        SSLContext ctx = SSLContext.getInstance("TLS");
        if (truststorePath != null && Files.exists(truststorePath)) {
            KeyStore ts = KeyStore.getInstance("JKS");
            try (FileInputStream fis = new FileInputStream(truststorePath.toFile())) {
                ts.load(fis, null);
            }
            TrustManagerFactory tmf = TrustManagerFactory.getInstance("SunX509");
            tmf.init(ts);
            ctx.init(kmf.getKeyManagers(), tmf.getTrustManagers(), null);
        } else {
            ctx.init(kmf.getKeyManagers(), null, null);
        }
        return ctx;
    }

    private void startHotReload() {
        scheduler.scheduleAtFixedRate(
            this::checkAndReload,
            reloadIntervalSeconds, reloadIntervalSeconds, TimeUnit.SECONDS);
    }

    private void checkAndReload() {
        try {
            FileTime current = Files.getLastModifiedTime(keystorePath);
            if (!current.equals(lastKeystoreModified)) {
                reload();
                lastKeystoreModified = current;
            }
        } catch (Exception e) {
            log.warn("TLS hot-reload check failed: %s", e.getMessage());
        }
    }

    /** Forces an immediate reload of the SSLContext from disk. */
    public void reload() {
        try {
            this.current = loadContext();
            log.info("TLS context reloaded from %s", keystorePath);
        } catch (Exception e) {
            log.warn("TLS reload failed, keeping old context: %s", e.getMessage());
        }
    }

    /** Returns the current SSLContext. */
    public SSLContext get() {
        return current;
    }

    /** True when a truststore was configured for this provider — peer TLS runs
     *  mutually authenticated (both sides present a certificate). */
    public boolean isMutualTls() {
        return mutualTls;
    }

    /**
     * Creates a server-mode {@link SSLEngine} for a freshly-accepted inbound
     * peer connection. Requires client certificates when a truststore is
     * configured (mutual TLS) — every node in a Raft cluster is both a TLS
     * client and server to its peers, so authenticating only the accepting
     * side would leave half the mutual-trust story unenforced.
     */
    public SSLEngine newServerEngine() {
        SSLEngine engine = current.createSSLEngine();
        engine.setUseClientMode(false);
        if (mutualTls) {
            engine.setNeedClientAuth(true);
        }
        return engine;
    }

    /**
     * Creates a client-mode {@link SSLEngine} for an outbound peer connection.
     * The (host, port) hint enables session resumption but is not used for
     * hostname verification — Raft peer trust is anchored to the shared
     * cluster truststore/keystore, not to certificate SAN/hostname matching,
     * which would be brittle against container/orchestrator-assigned hostnames.
     */
    public SSLEngine newClientEngine(String host, int port) {
        SSLEngine engine = current.createSSLEngine(host, port);
        engine.setUseClientMode(true);
        return engine;
    }

    /** Stops the background hot-reload scheduler. */
    public void stop() {
        scheduler.shutdownNow();
    }
}
