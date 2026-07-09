package io.kronos.kafka;

import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.json.JSONObject;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class KronosSourceTask extends SourceTask {

    private final LinkedBlockingQueue<SourceRecord> recordQueue = new LinkedBlockingQueue<>(1000);
    private final AtomicBoolean running = new AtomicBoolean(false);
    private Thread workerThread;

    private List<String> endpoints;
    private String topic;
    private long lastRevision = 0L;

    @Override
    public String version() {
        return "0.1.0";
    }

    @Override
    public void start(Map<String, String> props) {
        String epsConfig = props.get(KronosSourceConnector.ENDPOINTS_CONFIG);
        if (epsConfig == null || epsConfig.isBlank()) {
            throw new IllegalArgumentException("Endpoints config missing");
        }
        endpoints = new ArrayList<>();
        for (String ep : epsConfig.split(",")) {
            ep = ep.trim();
            while (ep.endsWith("/")) {
                ep = ep.substring(0, ep.length() - 1);
            }
            if (!ep.isEmpty()) {
                endpoints.add(ep);
            }
        }
        topic = props.getOrDefault(KronosSourceConnector.TOPIC_CONFIG, "kronos-cdc");

        // Recover offset from storage if available
        Map<String, Object> partition = Collections.singletonMap("cluster", "kronos");
        if (context != null && context.offsetStorageReader() != null) {
            Map<String, Object> offset = context.offsetStorageReader().offset(partition);
            if (offset != null && offset.containsKey("revision")) {
                lastRevision = ((Number) offset.get("revision")).longValue();
            } else {
                String startIdxStr = props.get(KronosSourceConnector.START_INDEX_CONFIG);
                if (startIdxStr != null) {
                    try {
                        lastRevision = Long.parseLong(startIdxStr.trim());
                    } catch (NumberFormatException ignored) {}
                }
            }
        }

        running.set(true);
        workerThread = new Thread(this::runLoop, "kronos-kafka-source-worker");
        workerThread.start();
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        List<SourceRecord> records = new ArrayList<>();
        SourceRecord rec = recordQueue.poll(100, TimeUnit.MILLISECONDS);
        if (rec != null) {
            records.add(rec);
            recordQueue.drainTo(records, 99);
        }
        return records.isEmpty() ? null : records;
    }

    @Override
    public void stop() {
        running.set(false);
        if (workerThread != null) {
            workerThread.interrupt();
            try {
                workerThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void runLoop() {
        int backoffMs = 1000;
        int epIdx = 0;

        while (running.get() && !Thread.currentThread().isInterrupted()) {
            if (endpoints.isEmpty()) {
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException e) {
                    break;
                }
                continue;
            }

            String currentEp = endpoints.get(epIdx % endpoints.size());
            HttpURLConnection conn = null;
            try {
                URI uri = URI.create(currentEp + "/export?from=" + lastRevision);
                conn = (HttpURLConnection) uri.toURL().openConnection();
                conn.setRequestMethod("GET");
                conn.setConnectTimeout(3000);
                conn.setReadTimeout(0); // stream indefinitely
                conn.setInstanceFollowRedirects(false);

                int status = conn.getResponseCode();
                if (status == 301 || status == 302 || status == 303 || status == 307) {
                    String loc = conn.getHeaderField("Location");
                    if (loc != null && !loc.isEmpty()) {
                        URI redirectedUri = uri.resolve(loc);
                        String redirectedEp = redirectedUri.getScheme() + "://" + redirectedUri.getAuthority();
                        if (!endpoints.contains(redirectedEp)) {
                            endpoints.add(0, redirectedEp);
                            epIdx = 0; // target new leader immediately
                        }
                    }
                    continue;
                }

                if (status != 200) {
                    throw new IOException("HTTP export endpoint returned status " + status);
                }

                // Reset backoff on successful connection
                backoffMs = 1000;

                try (BufferedReader reader = new BufferedReader(new InputStreamReader(conn.getInputStream(), StandardCharsets.UTF_8))) {
                    String line;
                    while (running.get() && (line = reader.readLine()) != null) {
                        if (line.isBlank()) continue;

                        JSONObject json = new JSONObject(line);
                        String type = json.getString("type");
                        String keyB64 = json.getString("key");
                        String valB64 = json.isNull("value") ? null : json.getString("value");
                        long rev = json.getLong("rev");

                        byte[] keyBytes = Base64.getDecoder().decode(keyB64);
                        byte[] valBytes = valB64 == null ? null : Base64.getDecoder().decode(valB64);

                        String key = new String(keyBytes, StandardCharsets.UTF_8);

                        // Build record metadata
                        Map<String, Object> sourcePartition = Collections.singletonMap("cluster", "kronos");
                        Map<String, Object> sourceOffset = Collections.singletonMap("revision", rev);

                        Map<String, Object> valueMap = new HashMap<>();
                        valueMap.put("type", type);
                        valueMap.put("key", key);
                        valueMap.put("value", valBytes);
                        valueMap.put("revision", rev);

                        SourceRecord record = new SourceRecord(
                            sourcePartition,
                            sourceOffset,
                            topic,
                            null, // partition
                            org.apache.kafka.connect.data.Schema.STRING_SCHEMA,
                            key,
                            org.apache.kafka.connect.data.Schema.BYTES_SCHEMA, // or custom map schema
                            valBytes
                        );

                        while (running.get() && !recordQueue.offer(record, 1, TimeUnit.SECONDS)) {
                            // queue is full, wait and retry
                        }

                        lastRevision = rev;
                    }
                }

            } catch (Exception e) {
                // Connection failed or disconnected. Failover to next endpoint.
                epIdx++;
                try {
                    Thread.sleep(backoffMs);
                    backoffMs = Math.min(backoffMs * 2, 30000);
                } catch (InterruptedException ie) {
                    break;
                }
            } finally {
                if (conn != null) {
                    conn.disconnect();
                }
            }
        }
    }
}
