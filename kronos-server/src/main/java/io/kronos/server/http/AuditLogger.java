package io.kronos.server.http;

import io.kronos.common.log.KronosLogger;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

/**
 * Item 81 — Append-only audit log for mutating operations. Writes are
 * non-blocking: events are queued and drained by a single background daemon
 * thread so the HTTP handler is never stalled waiting for a disk write.
 *
 * <p>Log file: {@code <dataDir>/audit.log}. Rotates at 10 MiB (renamed to
 * {@code audit.log.1}; prior {@code audit.log.1} is overwritten). Line format:
 * {@code [ISO-8601]\t[nodeId]\t[traceId]\t[clientIP]\t[method]\t[path]\t[status]\t[detail]}
 */
public final class AuditLogger {

    private static final KronosLogger log = KronosLogger.forClass(AuditLogger.class);

    /** Max audit log file size before rotation. */
    private static final long MAX_FILE_BYTES = 10L * 1024 * 1024; // 10 MiB

    /** Bounded queue — if it fills up entries are dropped silently to stay non-blocking. */
    private static final int QUEUE_CAPACITY = 65_536;

    private final Path   logFile;
    private final String nodeId;
    private final BlockingQueue<String> queue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);

    /** Approximate bytes written since last rotation. Updated only on the drainer thread. */
    private volatile long approxBytes;

    /**
     * Item 165 — optional remote shipping endpoint URL.
     * When set (via system property {@code kronos.audit.remote.url}), events are
     * POSTed as newline-delimited text to this endpoint in addition to local disk.
     */
    private final String remoteUrl;
    private final HttpClient remoteHttp;

    public AuditLogger(Path dataDir, String nodeId) throws IOException {
        Files.createDirectories(dataDir);
        this.logFile  = dataDir.resolve("audit.log");
        this.nodeId   = nodeId;
        this.remoteUrl = System.getProperty("kronos.audit.remote.url");
        this.remoteHttp = (remoteUrl != null && !remoteUrl.isEmpty())
            ? HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
            : null;
        Thread drainer = new Thread(this::drain, "audit-drainer");
        drainer.setDaemon(true);
        drainer.start();
    }

    /**
     * Enqueues one audit event (non-blocking). Dropped silently when the queue
     * is full (backpressure — the node is overloaded; audit loss is acceptable
     * rather than stalling the HTTP handler).
     */
    public void log(String traceId, String clientIp, String method,
                    String path, int status, String detail) {
        String line = Instant.now()
            + "\t" + nodeId
            + "\t" + safe(traceId)
            + "\t" + safe(clientIp)
            + "\t" + safe(method)
            + "\t" + safe(path)
            + "\t" + status
            + "\t" + safe(detail);
        queue.offer(line); // non-blocking; drops if full
    }

    // -----------------------------------------------------------------------
    // Drainer loop
    // -----------------------------------------------------------------------

    private void drain() {
        try (BufferedWriter writer = openWriter()) {
            String line;
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    line = queue.take(); // blocks until an entry arrives
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                writeLine(writer, line);
                // Drain any additional entries already in the queue in the same pass
                while ((line = queue.poll()) != null) {
                    writeLine(writer, line);
                }
                try {
                    writer.flush();
                } catch (IOException e) {
                    log.warn("audit log flush error: %s", e.getMessage());
                }
            }
        } catch (IOException e) {
            log.warn("audit log drainer exited with error: %s", e.getMessage());
        }
    }

    private void writeLine(BufferedWriter writer, String line) {
        try {
            writer.write(line);
            writer.newLine();
            approxBytes += line.length() + 1;
            if (approxBytes >= MAX_FILE_BYTES) {
                rotate(writer);
                approxBytes = 0;
            }
        } catch (IOException e) {
            log.warn("audit log write error: %s", e.getMessage());
        }
        // Item 165 — ship to remote endpoint if configured
        if (remoteHttp != null && remoteUrl != null) {
            shipRemote(line);
        }
    }

    /**
     * Item 165 — ships a single audit line to the configured remote URL via HTTP POST.
     * Best-effort: errors are logged and swallowed (audit shipping failure must never
     * stall or crash the drainer thread).
     */
    private void shipRemote(String line) {
        try {
            byte[] body = (line + "\n").getBytes(StandardCharsets.UTF_8);
            HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(remoteUrl))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "text/plain; charset=utf-8")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();
            HttpResponse<Void> resp = remoteHttp.send(req, HttpResponse.BodyHandlers.discarding());
            if (resp.statusCode() >= 400) {
                log.warn("audit remote shipping to %s returned %d", remoteUrl, resp.statusCode());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.warn("audit remote shipping to %s failed: %s", remoteUrl, e.getMessage());
        }
    }

    private void rotate(BufferedWriter writer) {
        try {
            writer.flush();
        } catch (IOException ignored) { /* best effort */ }
        try {
            Path rotated = logFile.resolveSibling("audit.log.1");
            Files.deleteIfExists(rotated);
            Files.move(logFile, rotated);
        } catch (IOException e) {
            log.warn("audit log rotate failed: %s", e.getMessage());
        }
    }

    private BufferedWriter openWriter() throws IOException {
        return Files.newBufferedWriter(logFile, StandardCharsets.UTF_8,
            StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    /** Replace tabs and newlines so a single line stays a single record. */
    private static String safe(String s) {
        if (s == null) {
            return "-";
        }
        return s.replace('\t', ' ').replace('\n', ' ').replace('\r', ' ');
    }

    // -----------------------------------------------------------------------
    // Static singleton helper
    // -----------------------------------------------------------------------

    private static volatile AuditLogger instance;

    /** Initialises the global singleton; called once from NodeBootstrap. */
    public static void init(Path dataDir, String nodeId) {
        try {
            instance = new AuditLogger(dataDir, nodeId);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to open audit log", e);
        }
    }

    /**
     * Records an audit event via the global singleton. No-ops when not
     * initialised (e.g. tests that don't call {@link #init}).
     */
    public static void record(String traceId, String clientIp, String method,
                               String path, int status, String detail) {
        AuditLogger a = instance;
        if (a != null) {
            a.log(traceId, clientIp, method, path, status, detail);
        }
    }
}
