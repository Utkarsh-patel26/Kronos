package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.server.sharding.MultiRaftCoordinator;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Item 45/118/119 (multi-raft, wired) — {@code GET /shards} reports this node's
 * shard placement: which shard it hosts locally, the total shard count, and the
 * known HTTP addresses for every other shard. Lets operators and the CLI/GUI
 * verify shard topology without cross-referencing every node's static config.
 */
final class ShardsHandler implements HttpHandler {

    private final MultiRaftCoordinator coordinator;
    private final Map<Integer, List<String>> shardAddresses;

    ShardsHandler(MultiRaftCoordinator coordinator, Map<Integer, List<String>> shardAddresses) {
        this.coordinator = coordinator;
        this.shardAddresses = shardAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "{\"error\":\"Method Not Allowed\"}");
                return;
            }
            StringBuilder sb = new StringBuilder();
            sb.append("{\"shardCount\":").append(coordinator.getRouter().getShardCount());
            sb.append(",\"mode\":\"").append(coordinator.getRouter().getMode()).append('"');
            sb.append(",\"localShards\":[");
            boolean first = true;
            for (int shardId : new TreeSet<>(coordinator.localShardIds())) {
                if (!first) {
                    sb.append(',');
                }
                sb.append(shardId);
                first = false;
            }
            sb.append("],\"addresses\":{");
            first = true;
            for (Map.Entry<Integer, List<String>> e : new TreeMap<>(shardAddresses).entrySet()) {
                if (!first) {
                    sb.append(',');
                }
                sb.append('"').append(e.getKey()).append("\":[");
                boolean firstAddr = true;
                for (String addr : e.getValue()) {
                    if (!firstAddr) {
                        sb.append(',');
                    }
                    sb.append('"').append(KeysHandler.escape(addr)).append('"');
                    firstAddr = false;
                }
                sb.append(']');
                first = false;
            }
            sb.append("}}");
            KeysHandler.sendJson(ex, 200, sb.toString());
        } finally {
            ex.close();
        }
    }
}
