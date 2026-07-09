package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import io.kronos.common.config.PeerConfig;
import io.kronos.common.config.TokenEntry;
import io.kronos.common.log.KronosLogger;
import io.kronos.common.model.NodeId;
import io.kronos.network.channel.NioServer;
import io.kronos.raft.core.RaftNode;
import io.kronos.server.kv.KvStateMachine;
import io.kronos.server.auth.JwtVerifier;
import io.kronos.server.auth.Permission;
import io.kronos.server.auth.RbacManager;
import io.kronos.server.auth.TokenManager;
import io.kronos.server.security.SealManager;
import io.kronos.server.sharding.MultiRaftCoordinator;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * HTTP API server using the JDK built-in {@code com.sun.net.httpserver}.
 * Zero external dependencies — suitable for embedding in a single fat-JAR.
 *
 * <pre>
 * PUT  /keys/{key}          – linearizable write
 * GET  /keys/{key}          – linearizable read (?consistency=stale for local reads)
 * DELETE /keys/{key}        – linearizable delete
 * POST /keys/{key}/cas      – atomic compare-and-swap
 * GET  /keys/{key}/history  – per-key mutation history (item 50)
 * POST /batch               – atomic multi-key batch write (one log entry)
 * POST /mget                – multi-key batch read (item 63)
 * POST /txn                 – guarded transaction (item 35)
 * GET  /watch/{key}         – long-poll for the key's next change
 * GET  /watch               – long-poll for the next change under a prefix (item 68)
 * GET  /keys                – linearizable key listing with pagination
 * GET  /counters/{key}      – atomic counter read
 * POST /counters/{key}/incr – atomic counter increment
 * GET  /locks/{name}        – inspect a distributed lock (item 58)
 * POST /locks/{name}        – acquire a distributed lock (item 58)
 * DELETE /locks/{name}      – release a distributed lock (item 58)
 * POST /admin/maintenance   – set maintenance mode (item 176)
 * GET  /admin/maintenance   – query maintenance mode (item 176)
 * GET  /admin/status        – recovery readiness (issue 299)
 * GET  /cluster             – cluster state (peers, indices, roles)
 * GET  /cluster/health      – cluster health summary (item 74)
 * GET  /metrics             – Prometheus scrape endpoint
 * GET  /version             – node version info (item 177)
 * POST /debug/kill          – tear the node down (only when debug is enabled)
 * POST /debug/delay?ms=N    – inject request delay (item 85, debug only)
 * POST /debug/reset         – reset fault injection (item 85, debug only)
 * GET  /debug/raft          – Raft state inspector (item 83, debug only)
 * </pre>
 */
public final class HttpApiServer {

    private static final KronosLogger log = KronosLogger.forClass(HttpApiServer.class);

    /** Hard ceiling on how long a single exchange may run before it is force-closed. */
    private static final long REQUEST_DEADLINE_MS = 15_000;
    /** Seconds to let in-flight exchanges finish on shutdown before forcing the socket closed. */
    private static final int SHUTDOWN_GRACE_SECONDS = 3;

    /**
     * Item 80 — per-IP rate limiting. 200 requests/sec per IP using a token-bucket.
     * Eviction runs every 60 seconds to remove stale buckets.
     */
    private static final int RATE_LIMIT_RPS = 200;

    private final HttpServer server;
    private final ExecutorService executor;
    private final ExecutorService healthExecutor;
    private final ScheduledExecutorService watchdog;
    private final String authToken;
    /**
     * Item 160 — multi-token list. When non-empty, replaces the legacy single-token
     * check in {@link #isAuthorized}. Tokens may carry an expiry epoch-ms.
     */
    private final List<TokenEntry> multiTokens;
    private final String corsAllowedOrigin;
    /** Item 109: exempt loopback-origin read requests (GET/HEAD) from the bearer token. */
    private final boolean loopbackReadonlyExempt;

    /** Per-IP token-bucket state (item 80). */
    private final ConcurrentHashMap<String, TokenBucket> ipBuckets = new ConcurrentHashMap<>();

    /** Item 135 — seal manager; null when seal mode is not configured. */
    private volatile SealManager sealManager;
    /** Item 135 — admin handler reference, kept to forward the seal manager. */
    private final AdminHandler adminHandler;

    /** Item 159 — prefix-scoped RBAC manager; null when RBAC is not enabled. */
    private volatile RbacManager rbacManager;
    /** Item 158 — reference kept so rbacManager can be forwarded on install. */
    private final WatchHandler watchHandler;
    /** Item 160 — token lifecycle manager; null when not configured. */
    private volatile TokenManager tokenManager;
    /** Item 161 — OIDC/JWT verifier; null when not configured. */
    private volatile JwtVerifier jwtVerifier;
    /** Item 162 — when true, mTLS client DN is checked for authorization. */
    private volatile boolean mtlsEnabled;
    /** Item 162 — state machine reference for mTLS binding lookups. */
    private final KvStateMachine kvSm;
    /** Item 163 — references the raft node for /rbac and /tokens context registration. */
    private final RaftNode raftRef;
    /** Item 45/118/119 (wired) — the /keys/ handler for this node's own (local) shard
     *  or, in single-Raft-group mode, for the entire keyspace. Captured so
     *  {@link #enableMultiRaft} can wrap it in shard-routing without reconstructing it. */
    private final KeysHandler primaryKeysHandler;
    /** Non-null once {@link #enableMultiRaft} has been called. */
    private volatile MultiRaftCoordinator multiRaft;

    public HttpApiServer(RaftNode raft,
                         KvStateMachine sm,
                         List<PeerConfig> peerConfigs,
                         Map<NodeId, String> peerHttpAddresses,
                         int port) throws IOException {
        this(raft, sm, peerConfigs, peerHttpAddresses, port, false, null);
    }

    public HttpApiServer(RaftNode raft,
                         KvStateMachine sm,
                         List<PeerConfig> peerConfigs,
                         Map<NodeId, String> peerHttpAddresses,
                         int port,
                         boolean debugEnabled,
                         Runnable killAction) throws IOException {
        this(raft, sm, peerConfigs, peerHttpAddresses, "0.0.0.0", port, debugEnabled, killAction,
             8, null, null, Integer.MAX_VALUE, null, false);
    }

    /**
     * Full constructor. When {@code debugEnabled} is true and a {@code killAction}
     * is supplied, the {@code /debug} context is registered for the GUI's chaos
     * controls. When {@code authToken} is non-null, every endpoint except /health
     * and /ready requires {@code Authorization: Bearer <token>}. When
     * {@code corsAllowedOrigin} is non-null, CORS headers are emitted.
     */
    public HttpApiServer(RaftNode raft,
                         KvStateMachine sm,
                         List<PeerConfig> peerConfigs,
                         Map<NodeId, String> peerHttpAddresses,
                         int port,
                         boolean debugEnabled,
                         Runnable killAction,
                         int httpThreads,
                         String authToken,
                         String corsAllowedOrigin,
                         int maxPendingWrites) throws IOException {
        this(raft, sm, peerConfigs, peerHttpAddresses, "0.0.0.0", port, debugEnabled, killAction,
             httpThreads, authToken, corsAllowedOrigin, maxPendingWrites, null, false);
    }

    /**
     * Full constructor with bind host and NioServer reference.
     *
     * <p>The {@code bindHost} controls which interface the HTTP listener binds to
     * (matches the Raft port's bind address from {@code bind.host} config). Defaults
     * to {@code 0.0.0.0} in the convenience overloads.
     *
     * <p>When {@code nioServer} is non-null, {@code /health} reports unhealthy if the
     * NIO thread has exited unexpectedly so orchestrators restart rather than leaving
     * the node deaf at the consensus layer.
     */
    public HttpApiServer(RaftNode raft,
                         KvStateMachine sm,
                         List<PeerConfig> peerConfigs,
                         Map<NodeId, String> peerHttpAddresses,
                         String bindHost,
                         int port,
                         boolean debugEnabled,
                         Runnable killAction,
                         int httpThreads,
                         String authToken,
                         String corsAllowedOrigin,
                         int maxPendingWrites,
                         NioServer nioServer,
                         boolean loopbackReadonlyExempt) throws IOException {
        this(raft, sm, peerConfigs, peerHttpAddresses, bindHost, port, debugEnabled, killAction,
             httpThreads, authToken, corsAllowedOrigin, maxPendingWrites, nioServer,
             loopbackReadonlyExempt, List.of());
    }

    /**
     * Full constructor with multi-token support (item 160). When {@code multiTokens} is
     * non-empty, any valid (non-expired) entry is accepted in place of the legacy single
     * {@code authToken}. Passing an empty list falls back to the {@code authToken} field.
     */
    public HttpApiServer(RaftNode raft,
                         KvStateMachine sm,
                         List<PeerConfig> peerConfigs,
                         Map<NodeId, String> peerHttpAddresses,
                         String bindHost,
                         int port,
                         boolean debugEnabled,
                         Runnable killAction,
                         int httpThreads,
                         String authToken,
                         String corsAllowedOrigin,
                         int maxPendingWrites,
                         NioServer nioServer,
                         boolean loopbackReadonlyExempt,
                         List<TokenEntry> multiTokens) throws IOException {
        this.authToken         = authToken;
        this.multiTokens       = List.copyOf(multiTokens);
        this.corsAllowedOrigin = corsAllowedOrigin;
        this.loopbackReadonlyExempt = loopbackReadonlyExempt;
        this.kvSm   = sm;
        this.raftRef = raft;
        server = HttpServer.create(new InetSocketAddress(bindHost, port), 50);
        executor = Executors.newFixedThreadPool(httpThreads,
            r -> { Thread t = new Thread(r, "http-api"); t.setDaemon(true); return t; });
        server.setExecutor(executor);
        watchdog = Executors.newSingleThreadScheduledExecutor(
            r -> { Thread t = new Thread(r, "http-watchdog"); t.setDaemon(true); return t; });

        WriteThrottle throttle = new WriteThrottle(maxPendingWrites);

        // Long-poll watches park a worker thread for up to 10 s each; cap them to
        // half the pool so they can never starve health checks and normal traffic.
        Semaphore watchSlots = new Semaphore(Math.max(1, httpThreads / 2));

        // Reserve a tiny dedicated pool for /health and /ready so liveness probes
        // can never queue behind data operations (PUT, watch, etc.).  Without this,
        // 8 simultaneous slow commits occupy every thread and the orchestrator's
        // health probe times out, triggering an unnecessary node restart.
        this.healthExecutor = Executors.newFixedThreadPool(2,
            r -> { Thread t = new Thread(r, "http-health"); t.setDaemon(true); return t; });

        // Schedule eviction of stale per-IP rate-limit buckets (item 80)
        watchdog.scheduleAtFixedRate(this::evictStaleBuckets, 60, 60, TimeUnit.SECONDS);

        // Item 164 — IP allowlist for admin/debug endpoints
        IpAllowlist adminAllowlist = IpAllowlist.fromSystemProperty();

        this.primaryKeysHandler = new KeysHandler(raft, sm, peerHttpAddresses, throttle);
        server.createContext("/keys/",      wrap(primaryKeysHandler, true));
        server.createContext("/keys",       wrap(new KeyListHandler(raft, sm), true));
        server.createContext("/batch",      wrap(new BatchHandler(raft, peerHttpAddresses, throttle), true));
        server.createContext("/mget",       wrap(new MGetHandler(raft, sm), true));
        server.createContext("/txn",        wrap(new TransactionHandler(raft, peerHttpAddresses), true));
        server.createContext("/counters/",  wrap(new CounterHandler(raft, sm, peerHttpAddresses, throttle), true));
        this.watchHandler = new WatchHandler(sm);
        server.createContext("/watch/",     wrap(limited(watchHandler, watchSlots), true));
        server.createContext("/watch",      wrap(new PrefixWatchHandler(sm), true));
        server.createContext("/locks/",     wrap(new LocksHandler(raft, sm, peerHttpAddresses), true));
        server.createContext("/elections/", wrap(new ElectionsHandler(raft, sm, peerHttpAddresses), true));
        // Item 61 — list data structure endpoints
        server.createContext("/lists/",     wrap(new ListHandler(raft, sm, peerHttpAddresses), true));
        // Item 69 + 157 — SSE stream
        server.createContext("/stream/",    wrap(new SseStreamHandler(sm), true));
        // Item 153 — pub/sub topics
        server.createContext("/topics/",    wrap(new TopicHandler(raft, sm, peerHttpAddresses), true));
        // Item 71 — webhook registration
        server.createContext("/hooks",      wrap(new WebhookHandler(raft, sm), true));
        // Item 137 — soft-delete trash namespace
        server.createContext("/.trash/",    wrap(new TrashHandler(raft, sm, peerHttpAddresses), true));
        // Item 138 — secondary indexes
        server.createContext("/indexes/",   wrap(new IndexHandler(raft, sm, peerHttpAddresses), true));
        server.createContext("/indexes",    wrap(new IndexHandler(raft, sm, peerHttpAddresses), true));
        // Item 139 — JSON document mode
        server.createContext("/json/",      wrap(new JsonHandler(raft, sm, peerHttpAddresses), true));
        // Item 131 — content-addressable blob dedup
        server.createContext("/blobs/",     wrap(new BlobHandler(raft, sm, peerHttpAddresses), true));
        server.createContext("/blobs",      wrap(new BlobHandler(raft, sm, peerHttpAddresses), true));
        // Item 132 — compression dictionaries and compress/decompress endpoints
        server.createContext("/compress/",  wrap(new CompressHandler(raft, sm, peerHttpAddresses), true));
        server.createContext("/compress",   wrap(new CompressHandler(raft, sm, peerHttpAddresses), true));
        this.adminHandler = new AdminHandler(raft, sm, peerHttpAddresses);
        server.createContext("/sessions",   wrap(new SessionHandler(raft, sm, peerHttpAddresses), true));
        server.createContext("/admin/script", wrapAdmin(new ScriptHandler(raft, peerHttpAddresses), true, adminAllowlist));
        server.createContext("/admin",      wrapAdmin(adminHandler, true, adminAllowlist));
        // Item 154 — CDC export stream
        server.createContext("/export",     wrap(new ExportHandler(raft, sm, peerHttpAddresses), true));
        server.createContext("/cluster/follower-stream", wrap(new FollowerStreamHandler(raft, peerHttpAddresses), true));
        server.createContext("/cluster",    wrap(new ClusterInfoHandler(raft, peerConfigs), true));
        
        EtcdGatewayHandler etcdHandler = new EtcdGatewayHandler(raft, sm, peerHttpAddresses);
        server.createContext("/v3/kv/put",          wrap(etcdHandler, true));
        server.createContext("/v3/kv/range",        wrap(etcdHandler, true));
        server.createContext("/v3/kv/deleterange",   wrap(etcdHandler, true));
        server.createContext("/v3/kv/txn",          wrap(etcdHandler, true));
        server.createContext("/metrics",    wrap(new MetricsHandler(raft, sm), true));
        server.createContext("/version",    wrap(new VersionHandler(raft), false)); // no auth like /health
        server.createContext("/health",     wrapWithExecutor(new HealthHandler(raft, false, nioServer), false, healthExecutor));
        server.createContext("/ready",      wrapWithExecutor(new HealthHandler(raft, true, nioServer), false, healthExecutor));

        if (debugEnabled && killAction != null) {
            server.createContext("/debug/raft", wrapAdmin(new RaftInspectorHandler(raft, peerConfigs), true, adminAllowlist));
            server.createContext("/debug",      wrapAdmin(new DebugHandler(killAction), true, adminAllowlist));
        }
    }

    /**
     * Item 135 — installs the seal manager. When set, all API paths except
     * {@code /health}, {@code /ready}, and {@code /admin/unseal} return 503
     * while the node is sealed.
     */
    public void setSealManager(SealManager mgr) {
        this.sealManager = mgr;
        this.adminHandler.setSealManager(mgr);
    }

    /** Item 159 — installs RBAC manager and registers /rbac context. */
    public void setRbacManager(RbacManager mgr) {
        server.createContext("/rbac", wrap(new RbacHandler(raftRef, mgr), true));
        this.rbacManager = mgr;
        // Item 158 — forward to WatchHandler so it can enforce key-level read ACLs.
        this.watchHandler.rbacManager = mgr;
    }

    /** Item 160 — installs token manager and registers /tokens context. */
    public void setTokenManager(TokenManager mgr) {
        server.createContext("/tokens", wrap(new TokensHandler(mgr), true));
        this.tokenManager = mgr;
    }

    /** Item 161 — installs OIDC/JWT verifier. */
    public void setJwtVerifier(JwtVerifier v) {
        this.jwtVerifier = v;
    }

    /** Item 162 — enables mTLS identity extraction and registers /mtls context. */
    public void setMtlsEnabled(boolean enabled) {
        if (enabled) {
            server.createContext("/mtls", wrap(new MtlsHandler(raftRef), true));
        }
        this.mtlsEnabled = enabled;
    }

    /**
     * Item 45/118/119 (multi-raft, wired) — switches {@code /keys/} routing from
     * "serve everything through the single local Raft group" to "serve keys that
     * hash to this node's shard locally, redirect everything else." Must be called
     * before {@link #start()}. {@code shardAddresses} maps shardId to the HTTP
     * addresses of that shard's member nodes, used for the cross-shard 307 redirect.
     */
    public void enableMultiRaft(MultiRaftCoordinator coordinator,
                                 Map<Integer, List<String>> shardAddresses) {
        this.multiRaft = coordinator;
        server.removeContext("/keys/");
        server.createContext("/keys/", wrap(
            new ShardedKeysHandler(coordinator, primaryKeysHandler, shardAddresses), true));
        server.createContext("/shards", wrap(
            new ShardsHandler(coordinator, shardAddresses), true));
    }

    /** Deadline + access logging + policy headers + (optionally) bearer-token auth. */
    private HttpHandler wrap(HttpHandler handler, boolean requiresAuth) {
        return deadlined(logged(rateLimited(serverTimeTagged(policied(handler, requiresAuth)))));
    }

    /**
     * Like {@link #wrap} but additionally enforces an IP allowlist (item 164).
     * Used for /admin and /debug endpoints.
     */
    private HttpHandler wrapAdmin(HttpHandler handler, boolean requiresAuth,
                                  IpAllowlist allowlist) {
        return deadlined(logged(rateLimited(serverTimeTagged(ipAllowlisted(
            policied(handler, requiresAuth), allowlist)))));
    }

    /** Item 173 — adds X-Server-Time header (epoch-ms) to every response. */
    private static HttpHandler serverTimeTagged(HttpHandler delegate) {
        return (HttpExchange ex) -> {
            ex.getResponseHeaders().set("X-Server-Time",
                String.valueOf(System.currentTimeMillis()));
            delegate.handle(ex);
        };
    }

    /**
     * Item 164 — IP allowlist enforcement. Rejects requests from IPs not on the list
     * with 403 before the request reaches the handler.
     */
    private static HttpHandler ipAllowlisted(HttpHandler delegate, IpAllowlist allowlist) {
        return (HttpExchange ex) -> {
            var remote = ex.getRemoteAddress();
            java.net.InetAddress addr = remote != null ? remote.getAddress() : null;
            if (!allowlist.isAllowed(addr)) {
                byte[] body = "{\"error\":\"access denied\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
                ex.sendResponseHeaders(403, body.length);
                try (var os = ex.getResponseBody()) { os.write(body); }
                ex.close();
                return;
            }
            delegate.handle(ex);
        };
    }

    /**
     * Like {@link #wrap} but dispatches on a specific executor (used for /health+/ready
     * to guarantee liveness probes are never queued behind data operations).
     */
    private HttpHandler wrapWithExecutor(HttpHandler handler, boolean requiresAuth,
                                         ExecutorService pool) {
        HttpHandler wrapped = deadlined(policied(handler, requiresAuth));
        return ex -> pool.execute(() -> {
            try {
                wrapped.handle(ex);
            } catch (IOException e) {
                // ignore — exchange already closed
            }
        });
    }

    /**
     * Cross-cutting HTTP policy: {@code Cache-Control: no-store} on everything
     * (intermediaries must never serve a cached "linearizable" read), configurable
     * CORS, bearer-token enforcement, and heap-pressure load-shedding for writes.
     */
    private HttpHandler policied(HttpHandler delegate, boolean requiresAuth) {
        return (HttpExchange ex) -> {
            // Item 135 — seal check: reject all requests while sealed except health/ready/unseal.
            SealManager sm2 = sealManager;
            if (sm2 != null && sm2.isSealed()) {
                String p = ex.getRequestURI().getPath();
                if (!"/health".equals(p) && !"/ready".equals(p) && !p.startsWith("/admin/unseal")) {
                    byte[] body = "{\"error\":\"node is sealed\",\"hint\":\"POST /admin/unseal\"}"
                        .getBytes(StandardCharsets.UTF_8);
                    ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
                    ex.sendResponseHeaders(503, body.length);
                    try (var os = ex.getResponseBody()) { os.write(body); }
                    ex.close();
                    return;
                }
            }
            ex.getResponseHeaders().set("Cache-Control", "no-store");
            if (corsAllowedOrigin != null) {
                ex.getResponseHeaders().set("Access-Control-Allow-Origin", corsAllowedOrigin);
                ex.getResponseHeaders().set("Access-Control-Allow-Methods",
                    "GET, PUT, POST, DELETE, OPTIONS");
                ex.getResponseHeaders().set("Access-Control-Allow-Headers",
                    "Authorization, Content-Type");
                if ("OPTIONS".equals(ex.getRequestMethod())) {
                    ex.sendResponseHeaders(204, -1);
                    ex.close();
                    return;
                }
            }
            // Item 162 — mTLS: if client cert DN maps to a role binding, authorize without token
            boolean mtlsAuthorized = false;
            if (mtlsEnabled && requiresAuth) {
                String dn = io.kronos.server.auth.MtlsIdentityExtractor.extractDn(ex);
                if (dn != null) {
                    String dnHash = io.kronos.server.auth.MtlsIdentityExtractor.sha256hex(dn);
                    byte[] roleBytes = kvSm.get("__mtls__/" + dnHash);
                    if (roleBytes != null) {
                        mtlsAuthorized = true;
                    }
                }
            }
            boolean hasAuthConfig = !multiTokens.isEmpty() || authToken != null
                || tokenManager != null || jwtVerifier != null;
            if (requiresAuth && hasAuthConfig && !mtlsAuthorized && !isExemptLoopbackRead(ex)) {
                String auth = ex.getRequestHeaders().getFirst("Authorization");
                if (auth == null || !isAuthorized(auth)) {
                    byte[] body = "{\"error\":\"unauthorized\"}".getBytes(StandardCharsets.UTF_8);
                    ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
                    ex.sendResponseHeaders(401, body.length);
                    try (var os = ex.getResponseBody()) {
                        os.write(body);
                    }
                    ex.close();
                    return;
                }
                // Item 159 — RBAC: check prefix-scoped permissions after auth passes.
                // Item 158 — /watch/{key} ACL is enforced inside WatchHandler using
                // the /keys/{key} path convention so that a single RBAC rule covers
                // both GET reads and watches on a prefix. Skip the generic URL-path
                // check here for watch paths to avoid false 403s and to let the
                // handler emit the key-specific error body.
                RbacManager rbac = rbacManager;
                String reqPath = ex.getRequestURI().getPath();
                if (rbac != null && auth.startsWith("Bearer ") && !reqPath.startsWith("/watch/")) {
                    String token = auth.substring(7);
                    String reqMethod = ex.getRequestMethod();
                    Permission perm = ("GET".equals(reqMethod) || "HEAD".equals(reqMethod))
                        ? Permission.READ : Permission.WRITE;
                    if (!rbac.authorize(token, perm, reqPath)) {
                        byte[] body = "{\"error\":\"forbidden\"}".getBytes(StandardCharsets.UTF_8);
                        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
                        ex.sendResponseHeaders(403, body.length);
                        try (var os = ex.getResponseBody()) { os.write(body); }
                        ex.close();
                        return;
                    }
                }
            }
            // Item 174 — heap watermark backpressure: shed write requests under heap pressure
            String method = ex.getRequestMethod();
            boolean isWrite = "PUT".equals(method) || "POST".equals(method) || "DELETE".equals(method);
            if (isWrite && HeapGuard.shouldShedLoad()) {
                byte[] body = "{\"error\":\"heap pressure — retry later\"}"
                    .getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Retry-After", "5");
                ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
                ex.sendResponseHeaders(429, body.length);
                try (var os = ex.getResponseBody()) { os.write(body); }
                ex.close();
                return;
            }
            delegate.handle(ex);
        };
    }

    /**
     * Item 80 — per-IP rate limiting via a token-bucket.
     * Applied before auth so a denial-of-service attempt burns no auth-compare cycles.
     * Health endpoints bypass rate limiting (handled via wrapWithExecutor, not wrap).
     */
    private HttpHandler rateLimited(HttpHandler delegate) {
        return (HttpExchange ex) -> {
            var remote = ex.getRemoteAddress();
            if (remote != null) {
                String ip = remote.getAddress() != null
                    ? remote.getAddress().getHostAddress() : remote.toString();
                TokenBucket bucket = ipBuckets.computeIfAbsent(ip,
                    k -> new TokenBucket(RATE_LIMIT_RPS));
                if (!bucket.tryConsume()) {
                    byte[] body = "{\"error\":\"rate limit exceeded\"}"
                        .getBytes(StandardCharsets.UTF_8);
                    ex.getResponseHeaders().set("Retry-After", "1");
                    ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
                    ex.sendResponseHeaders(429, body.length);
                    try (var os = ex.getResponseBody()) {
                        os.write(body);
                    }
                    ex.close();
                    return;
                }
            }
            delegate.handle(ex);
        };
    }

    /** Removes token buckets that haven't been accessed in the last 120 seconds. */
    private void evictStaleBuckets() {
        long cutoff = System.currentTimeMillis() - 120_000L;
        Iterator<Map.Entry<String, TokenBucket>> it = ipBuckets.entrySet().iterator();
        while (it.hasNext()) {
            if (it.next().getValue().lastAccessMs() < cutoff) {
                it.remove();
            }
        }
    }

    /**
     * Item 82 — request trace IDs. Reads {@code X-Request-Id} from the request
     * and echoes it back (or generates a UUID if absent), then emits a structured
     * access-log line including the trace ID so log lines can be correlated.
     */
    private HttpHandler logged(HttpHandler delegate) {
        return (HttpExchange ex) -> {
            // Propagate or generate a trace ID
            String traceId = ex.getRequestHeaders().getFirst("X-Request-Id");
            if (traceId == null || traceId.isEmpty()) {
                traceId = UUID.randomUUID().toString();
            }
            ex.getResponseHeaders().set("X-Request-Id", traceId);

            long start = System.currentTimeMillis();
            delegate.handle(ex);
            long ms = System.currentTimeMillis() - start;
            int status = ex.getResponseCode();
            String peer = ex.getRemoteAddress() != null ? ex.getRemoteAddress().toString() : "-";
            String line = "[%s] %s %s %d %dms %s";
            if (status >= 500) {
                log.warn(line, traceId, ex.getRequestMethod(),
                    ex.getRequestURI().getPath(), status, ms, peer);
            } else if (status >= 400) {
                log.warn(line, traceId, ex.getRequestMethod(),
                    ex.getRequestURI().getPath(), status, ms, peer);
            } else {
                log.debug(line, traceId, ex.getRequestMethod(),
                    ex.getRequestURI().getPath(), status, ms, peer);
            }
        };
    }

    /**
     * Item 109 opt-out: a read-only request (GET/HEAD) from a loopback peer is exempt
     * from the bearer token when {@code loopbackReadonlyExempt} is enabled, letting a
     * co-located scraper read /metrics without the token. The peer address on a TCP
     * connection cannot be forged remotely, so loopback is a sound trust boundary.
     * Mutations and remote requests are never exempt; /debug uses POST so it is never
     * exempt either.
     */
    private boolean isExemptLoopbackRead(HttpExchange ex) {
        if (!loopbackReadonlyExempt) {
            return false;
        }
        String method = ex.getRequestMethod();
        if (!"GET".equals(method) && !"HEAD".equals(method)) {
            return false;
        }
        var remote = ex.getRemoteAddress();
        return remote != null && remote.getAddress() != null
            && remote.getAddress().isLoopbackAddress();
    }

    /**
     * Checks whether the supplied {@code Authorization} header grants access.
     * Checks (in order): JWT verification, SM-based token lifecycle, multi-token list,
     * legacy single-token.
     */
    private boolean isAuthorized(String authHeader) {
        String token = authHeader.startsWith("Bearer ") ? authHeader.substring(7) : null;

        // Item 161 — JWT/OIDC check
        JwtVerifier jv = jwtVerifier;
        if (token != null && jv != null) {
            try {
                String role = jv.verifyAndExtractRole(token);
                if (role != null) {
                    return true;
                }
            } catch (Exception ignored) {
                // fall through to static token check
            }
        }

        // Item 160 — SM-based token lifecycle check
        TokenManager tm = tokenManager;
        if (token != null && tm != null && tm.isValidToken(token)) {
            return true;
        }

        // Multi-token list (item 160 static list)
        if (!multiTokens.isEmpty()) {
            for (TokenEntry entry : multiTokens) {
                if (entry.isValid()
                        && constantTimeEquals("Bearer " + entry.token(), authHeader)) {
                    return true;
                }
            }
            if (authToken == null) {
                return false;
            }
        }
        // Legacy single-token fallback
        return authToken != null && constantTimeEquals("Bearer " + authToken, authHeader);
    }

    /** Token comparison that does not leak the match length through timing. */
    private static boolean constantTimeEquals(String a, String b) {
        return MessageDigest.isEqual(
            a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }

    /** Sheds long-poll watch requests beyond the reserved worker budget with 503. */
    private static HttpHandler limited(HttpHandler delegate, Semaphore slots) {
        return (HttpExchange ex) -> {
            if (!slots.tryAcquire()) {
                byte[] body = "{\"error\":\"too many concurrent watches\"}"
                    .getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Retry-After", "1");
                ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
                ex.sendResponseHeaders(503, body.length);
                try (var os = ex.getResponseBody()) {
                    os.write(body);
                }
                ex.close();
                return;
            }
            try {
                delegate.handle(ex);
            } finally {
                slots.release();
            }
        };
    }

    /**
     * Wraps a handler with a watchdog that force-closes the exchange if it runs past
     * {@link #REQUEST_DEADLINE_MS}. This bounds the time a slow or stalled client
     * (e.g. a slowloris dribbling a request body) can occupy one of the 8 worker
     * threads — closing the exchange unblocks any in-progress socket read.
     */
    private HttpHandler deadlined(HttpHandler delegate) {
        return (HttpExchange ex) -> {
            // Guard against a race where the watchdog fires after the handler has
            // already started writing the response: HttpExchange is not thread-safe,
            // so a concurrent ex.close() from the watchdog thread can corrupt the
            // response stream. The AtomicBoolean ensures only one closer wins.
            AtomicBoolean closed = new AtomicBoolean(false);
            ScheduledFuture<?> kill = watchdog.schedule(() -> {
                if (closed.compareAndSet(false, true)) {
                    log.warn("request to %s exceeded %d ms — closing",
                        ex.getRequestURI(), REQUEST_DEADLINE_MS);
                    ex.close();
                }
            }, REQUEST_DEADLINE_MS, TimeUnit.MILLISECONDS);
            try {
                delegate.handle(ex);
            } finally {
                closed.set(true);
                kill.cancel(false);
            }
        };
    }

    public void start() { server.start(); }

    public void stop()  {
        // Give in-flight exchanges a few seconds to drain instead of cutting them off.
        server.stop(SHUTDOWN_GRACE_SECONDS);
        watchdog.shutdownNow();
        healthExecutor.shutdownNow();
        // HttpServer.stop does not touch a user-supplied executor, so shut it down
        // explicitly — otherwise its 8 worker threads leak on every restart / debug kill.
        executor.shutdown();
        try {
            if (!executor.awaitTermination(SHUTDOWN_GRACE_SECONDS, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    // -----------------------------------------------------------------------
    // Item 80 — token-bucket rate limiter
    // -----------------------------------------------------------------------

    /**
     * Thread-safe token bucket for per-IP rate limiting (item 80).
     * Capacity = {@code rps} tokens; refills at {@code rps} tokens per second via
     * lazy refill on each request (no background thread needed).
     */
    private static final class TokenBucket {

        private final int    capacity;
        private       double tokens;
        private       long   lastRefillMs;
        private final AtomicLong lastAccessMsAtomic = new AtomicLong();

        TokenBucket(int rps) {
            this.capacity    = rps;
            this.tokens      = rps;
            this.lastRefillMs = System.currentTimeMillis();
            this.lastAccessMsAtomic.set(lastRefillMs);
        }

        synchronized boolean tryConsume() {
            long now = System.currentTimeMillis();
            lastAccessMsAtomic.set(now);
            double elapsed = (now - lastRefillMs) / 1000.0;
            tokens = Math.min(capacity, tokens + elapsed * capacity);
            lastRefillMs = now;
            if (tokens >= 1.0) {
                tokens -= 1.0;
                return true;
            }
            return false;
        }

        long lastAccessMs() {
            return lastAccessMsAtomic.get();
        }
    }
}
