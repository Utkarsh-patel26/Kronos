package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.model.LogEntry;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Exposes a dedicated log streaming endpoint for asynchronous read-only replica clusters (Item 44).
 * GET /cluster/follower-stream?fromIndex=<N>
 */
public final class FollowerStreamHandler implements HttpHandler {

    private final RaftNode raft;
    private final Map<NodeId, String> peerHttpAddresses;

    public FollowerStreamHandler(RaftNode raft, Map<NodeId, String> peerHttpAddresses) {
        this.raft = raft;
        this.peerHttpAddresses = peerHttpAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
                return;
            }

            Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
            long fromIndex = 1L;
            try {
                String fromStr = q.get("fromIndex");
                if (fromStr != null) {
                    fromIndex = Long.parseLong(fromStr.trim());
                }
            } catch (NumberFormatException ignored) {}

            // Redirect non-leaders
            if (raft.role() != RaftRole.LEADER) {
                NodeId leader = raft.currentLeader();
                if (leader != null) {
                    String httpAddr = peerHttpAddresses.get(leader);
                    if (httpAddr != null) {
                        String location = KeysHandler.toUrl(httpAddr) + "/cluster/follower-stream?fromIndex=" + fromIndex;
                        ex.getResponseHeaders().set("Location", location);
                        KeysHandler.sendText(ex, 307, "Redirecting to leader");
                        return;
                    }
                }
                KeysHandler.sendText(ex, 503, "No leader available");
                return;
            }

            // Confirm leadership
            try {
                raft.confirmLeadership().get(2, TimeUnit.SECONDS);
            } catch (Exception e) {
                KeysHandler.sendText(ex, 503, "Leadership confirmation failed");
                return;
            }

            ex.getResponseHeaders().set("Content-Type", "application/x-ndjson");
            ex.sendResponseHeaders(200, 0);

            try (OutputStream os = ex.getResponseBody()) {
                Base64.Encoder b64 = Base64.getEncoder();
                long currentIndex = fromIndex;

                while (!Thread.currentThread().isInterrupted()) {
                    List<LogEntry> entries;
                    try {
                        entries = raft.entriesFrom(currentIndex).get(2, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        break;
                    }

                    if (entries.isEmpty()) {
                        // Caught up. Sleep and check again.
                        try {
                            Thread.sleep(500);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                        continue;
                    }

                    for (LogEntry e : entries) {
                        String line = "{\"index\":" + e.index().value()
                            + ",\"term\":" + e.term().value()
                            + ",\"payload\":\"" + b64.encodeToString(e.payload()) + "\"}\n";
                        os.write(line.getBytes(StandardCharsets.UTF_8));
                        os.flush();
                        currentIndex = e.index().value() + 1;
                    }
                }
            } catch (IOException ignored) {
                // Client disconnected
            }
        } finally {
            ex.close();
        }
    }
}
