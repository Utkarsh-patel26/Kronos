package io.kronos.storage.snapshot;

import io.kronos.common.log.KronosLogger;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Item 129 — Uploads finalized snapshots to S3-compatible object storage.
 *
 * <p>Uses AWS Signature Version 4 for authentication. Compatible with AWS S3,
 * MinIO, and any S3-compatible endpoint. Upload is async — failures are logged
 * but do not affect local snapshot durability.
 */
public final class SnapshotArchiver {

    private static final KronosLogger log = KronosLogger.forClass(SnapshotArchiver.class);

    private static final DateTimeFormatter DATE_TIME_FMT =
        DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter DATE_FMT =
        DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);

    private final String endpoint;
    private final String region;
    private final String bucket;
    private final String prefix;
    private final String accessKey;
    private final String secretKey;
    private final HttpClient http;
    private final ExecutorService uploadExecutor;

    /**
     * @param endpoint  S3 endpoint URL, e.g. {@code "https://s3.amazonaws.com"} (no trailing slash)
     * @param region    AWS region, e.g. {@code "us-east-1"}
     * @param bucket    S3 bucket name
     * @param prefix    object key prefix (no leading/trailing slash), e.g. {@code "kronos/node1"}
     * @param accessKey AWS access key ID (or equivalent for S3-compatible stores)
     * @param secretKey AWS secret access key
     */
    public SnapshotArchiver(String endpoint, String region, String bucket,
                            String prefix, String accessKey, String secretKey) {
        this.endpoint = endpoint.replaceAll("/+$", "");
        this.region = region;
        this.bucket = bucket;
        this.prefix = prefix == null ? "" : prefix.replaceAll("^/+|/+$", "");
        this.accessKey = accessKey;
        this.secretKey = secretKey;
        this.http = HttpClient.newHttpClient();
        this.uploadExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "snapshot-archiver");
            t.setDaemon(true);
            return t;
        });
    }

    /** Schedules an async upload of the given snapshot file. Never blocks the caller. */
    public void uploadAsync(Path snapshotPath, long index, long term) {
        uploadExecutor.submit(() -> {
            try {
                upload(snapshotPath, index, term);
            } catch (Exception e) {
                log.warn("snapshot archive upload failed for index %d: %s", index, e.getMessage());
            }
        });
    }

    private void upload(Path snapshotPath, long index, long term) throws IOException {
        byte[] body = Files.readAllBytes(snapshotPath);
        String objectKey = (prefix.isEmpty() ? "" : prefix + "/")
            + String.format("snapshot-%016d-term-%d.snap", index, term);
        String urlPath = "/" + bucket + "/" + objectKey;
        URI uri = URI.create(endpoint + urlPath);

        Instant now = Instant.now();
        String dateTime = DATE_TIME_FMT.format(now);
        String date = DATE_FMT.format(now);
        String contentSha256 = sha256Hex(body);
        String contentType = "application/octet-stream";

        String host = uri.getHost() + (uri.getPort() > 0 ? ":" + uri.getPort() : "");
        String canonicalHeaders =
            "content-type:" + contentType + "\n"
            + "host:" + host + "\n"
            + "x-amz-content-sha256:" + contentSha256 + "\n"
            + "x-amz-date:" + dateTime + "\n";
        String signedHeaders = "content-type;host;x-amz-content-sha256;x-amz-date";

        String canonicalRequest =
            "PUT\n" + urlPath + "\n\n"
            + canonicalHeaders + "\n" + signedHeaders + "\n" + contentSha256;

        String credentialScope = date + "/" + region + "/s3/aws4_request";
        String stringToSign =
            "AWS4-HMAC-SHA256\n" + dateTime + "\n" + credentialScope + "\n"
            + sha256Hex(canonicalRequest.getBytes(StandardCharsets.UTF_8));

        byte[] signingKey = deriveSigningKey(secretKey, date, region);
        String signature = HexFormat.of().formatHex(
            hmacSha256(signingKey, stringToSign.getBytes(StandardCharsets.UTF_8)));

        String authorization = "AWS4-HMAC-SHA256 Credential=" + accessKey + "/" + credentialScope
            + ", SignedHeaders=" + signedHeaders + ", Signature=" + signature;

        HttpRequest request = HttpRequest.newBuilder(uri)
            .PUT(HttpRequest.BodyPublishers.ofByteArray(body))
            .header("Content-Type", contentType)
            .header("x-amz-date", dateTime)
            .header("x-amz-content-sha256", contentSha256)
            .header("Authorization", authorization)
            .build();

        HttpResponse<String> response;
        try {
            response = http.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("upload interrupted", e);
        }
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException("S3 upload returned HTTP " + response.statusCode()
                + ": " + response.body());
        }
        log.info("snapshot index %d uploaded to s3://%s/%s", index, bucket, objectKey);
    }

    /** Shuts down the background upload executor gracefully. */
    public void close() {
        uploadExecutor.shutdown();
    }

    private static String sha256Hex(byte[] data) {
        try {
            return HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(data));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }

    private static String sha256Hex(String data) {
        return sha256Hex(data.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] hmacSha256(byte[] key, byte[] data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data);
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new IllegalStateException("HmacSHA256 not available", e);
        }
    }

    private static byte[] deriveSigningKey(String secret, String date, String awsRegion) {
        byte[] kSecret = ("AWS4" + secret).getBytes(StandardCharsets.UTF_8);
        byte[] kDate   = hmacSha256(kSecret, date.getBytes(StandardCharsets.UTF_8));
        byte[] kRegion = hmacSha256(kDate, awsRegion.getBytes(StandardCharsets.UTF_8));
        byte[] kService = hmacSha256(kRegion, "s3".getBytes(StandardCharsets.UTF_8));
        return hmacSha256(kService, "aws4_request".getBytes(StandardCharsets.UTF_8));
    }
}
