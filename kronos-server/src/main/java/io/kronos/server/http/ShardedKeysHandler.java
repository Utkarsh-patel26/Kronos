package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.server.sharding.MultiRaftCoordinator;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Item 45/118/119 (multi-raft, wired) — routes {@code /keys/{key}} requests across
 * shards.
 *
 * <p>Each Kronos node process hosts exactly one shard's Raft group: its own
 * {@code raft}/{@code sm}, registered locally with the {@link MultiRaftCoordinator}
 * during bootstrap (see {@code NodeBootstrap}). When a request's key hashes to this
 * node's local shard, it is delegated unchanged to the ordinary single-shard
 * {@link KeysHandler} — no behavior difference from a non-sharded deployment.
 * When the key belongs to a different shard, the client is redirected (307) to one
 * of that shard's configured HTTP addresses; that node applies the same routing
 * (and, within its own shard, {@link KeysHandler}'s existing leader redirect) until
 * the request lands on a node that can serve it.
 *
 * <p>This intentionally does not attempt to multiplex several Raft groups' network
 * traffic through one {@code NioServer} in a single JVM — each shard is a fully
 * independent Raft deployment (own process, own ports, own data dir via
 * {@code group.id}). That keeps the already-hardened single-Raft-group network,
 * WAL, and consensus code paths completely untouched by sharding.
 */
final class ShardedKeysHandler implements HttpHandler {

    private static final String PREFIX = "/keys/";

    private final MultiRaftCoordinator coordinator;
    private final KeysHandler localHandler;
    private final Map<Integer, List<String>> shardAddresses;
    private final AtomicInteger roundRobin = new AtomicInteger();

    ShardedKeysHandler(MultiRaftCoordinator coordinator, KeysHandler localHandler,
                        Map<Integer, List<String>> shardAddresses) {
        this.coordinator = coordinator;
        this.localHandler = localHandler;
        this.shardAddresses = shardAddresses;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        if (!path.startsWith(PREFIX)) {
            // Terminal response — this handler owns closing the exchange, matching
            // the convention KeysHandler itself uses for every response it sends.
            KeysHandler.sendText(exchange, 404, "{\"error\":\"not found\"}");
            exchange.close();
            return;
        }
        String key = extractKey(path.substring(PREFIX.length()));
        if (key.isEmpty()) {
            // Let the local handler produce its normal "key must not be empty" 400 —
            // no shard can own an empty key, so routing it is pointless. KeysHandler
            // closes the exchange itself; do not close it here too.
            localHandler.handle(exchange);
            return;
        }

        int shardId = coordinator.shardIdFor(key);
        if (coordinator.raftForShard(shardId) != null) {
            // This node hosts the shard the key belongs to — serve locally, exactly
            // like a non-sharded deployment. KeysHandler closes the exchange itself.
            localHandler.handle(exchange);
            return;
        }

        List<String> addrs = shardAddresses.get(shardId);
        if (addrs == null || addrs.isEmpty()) {
            KeysHandler.sendText(exchange, 503,
                "{\"error\":\"no known address for shard " + shardId + "\"}");
            exchange.close();
            return;
        }
        String target = addrs.get(Math.floorMod(roundRobin.getAndIncrement(), addrs.size()));
        String base = target.startsWith("http://") || target.startsWith("https://")
            ? target : "http://" + target;
        String rawQuery = exchange.getRequestURI().getRawQuery();
        String location = base + path + (rawQuery != null ? "?" + rawQuery : "");

        exchange.getResponseHeaders().add("Location", location);
        exchange.getResponseHeaders().add("X-Shard-Id", String.valueOf(shardId));
        KeysHandler.sendText(exchange, 307, "{\"error\":\"key belongs to shard " + shardId
            + "\",\"shard\":" + shardId + ",\"redirect\":\"" + KeysHandler.escape(location) + "\"}");
        exchange.close();
    }

    /** Mirrors {@link KeysHandler}'s suffix-stripping so routing hashes the same base key. */
    static String extractKey(String rest) {
        if (rest.endsWith("/history"))        return rest.substring(0, rest.length() - "/history".length());
        if (rest.endsWith("/get-and-set"))    return rest.substring(0, rest.length() - "/get-and-set".length());
        if (rest.endsWith("/get-and-delete")) return rest.substring(0, rest.length() - "/get-and-delete".length());
        if (rest.endsWith("/alias"))          return rest.substring(0, rest.length() - "/alias".length());
        if (rest.endsWith("/cas"))            return rest.substring(0, rest.length() - 4);
        return rest;
    }
}
