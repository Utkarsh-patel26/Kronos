package io.kronos.common.config;

import io.kronos.common.log.KronosLogger;
import io.kronos.common.model.NodeId;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;

/**
 * Static, validated configuration for a single Kronos node.
 *
 * <p>This object is populated once at process startup from a properties file
 * or environment variables, then treated as immutable. Subsequent phases
 * (Raft, network, storage, server) read from it; none of them mutate it.
 */
public final class KronosConfig {

    private static final KronosLogger log = KronosLogger.forClass(KronosConfig.class);

    /** Exhaustive set of recognized configuration keys. Any key in a properties file or
     *  KRONOS_* env var that is not in this set triggers a startup warning. */
    private static final Set<String> KNOWN_KEYS = Set.of(
        "node.id", "bind.host", "raft.port", "http.port", "data.dir",
        "peers", "peers.http", "peers.priority",
        "election.timeout.min.ms", "election.timeout.max.ms",
        "heartbeat.interval.ms", "snapshot.threshold", "snapshot.threshold.bytes",
        "debug.enabled", "rpc.timeout.ms", "auth.token", "auth.tokens",
        "http.threads", "max.pending.writes", "cors.allowed.origin",
        "auth.loopback.readonly.exempt", "snapshot.max.bytes.per.sec",
        "discovery.hints",
        "election.priority",
        "cluster.secret", "group.id",
        "learner.peers",
        "fast.recovery",
        "durability.mode",
        "witness.mode",
        "encryption.key.file",
        "leader.lease.duration.ms",
        "quorum.write.size",
        "snapshot.archive.s3.endpoint", "snapshot.archive.s3.region",
        "snapshot.archive.s3.bucket", "snapshot.archive.s3.prefix",
        "snapshot.archive.s3.access.key", "snapshot.archive.s3.secret.key",
        "seal.mode", "seal.unseal.token",
        "rbac.enabled",
        "token.expiry.default.hours",
        "oidc.enabled", "oidc.issuer.url", "oidc.jwks.url", "oidc.audience", "oidc.role.claim",
        "https.enabled", "https.port", "https.keystore.path", "https.keystore.password",
        "https.truststore.path", "https.mtls.enabled",
        "raft.tls.enabled", "raft.tls.keystore.path", "raft.tls.keystore.password",
        "raft.tls.truststore.path", "raft.tls.reload.interval.seconds",
        "shard.id", "shard.count", "shard.addresses"
    );

    public static final int DEFAULT_ELECTION_TIMEOUT_MIN_MS = 150;
    public static final int DEFAULT_ELECTION_TIMEOUT_MAX_MS = 300;
    public static final int DEFAULT_HEARTBEAT_INTERVAL_MS = 50;
    public static final int DEFAULT_SNAPSHOT_THRESHOLD = 10_000;
    public static final int DEFAULT_RPC_TIMEOUT_MS = 500;
    public static final int DEFAULT_HTTP_THREADS = 8;
    public static final int DEFAULT_MAX_PENDING_WRITES = 1_000;

    public final NodeId nodeId;
    public final String bindHost;
    public final int raftPort;
    public final int httpPort;
    public final List<PeerConfig> peers;
    /** Item 39 — non-voting learner nodes that receive replication but don't count toward quorum. */
    public final List<PeerConfig> learnerPeers;
    /** Optional map of peer nodeId → "host:httpPort" for HTTP redirect support. */
    public final Map<NodeId, String> peerHttpAddresses;
    public final Path dataDir;
    public final int electionTimeoutMinMs;
    public final int electionTimeoutMaxMs;
    public final int heartbeatIntervalMs;
    public final int snapshotThreshold;
    /** Byte-size threshold for snapshot triggering (issue 271). -1 means disabled; if set,
     *  a snapshot is taken when total in-memory log payload bytes exceed this value,
     *  regardless of entry count. Both thresholds trigger independently. */
    public final long snapshotThresholdBytes;
    /** Snapshot streaming rate cap in bytes/sec (item 108); 0 = unlimited. Paces
     *  InstallSnapshot chunks so a bulk transfer can't starve heartbeat traffic. */
    public final long snapshotMaxBytesPerSec;
    /** When true, the HTTP API exposes the /debug/* endpoints used by the GUI's chaos controls. */
    public final boolean debugEnabled;
    /** Per-RPC timeout for peer messages. Tunable for WAN/loaded clusters. */
    public final int rpcTimeoutMs;
    /** Optional bearer token; when set, every API endpoint except /health and /ready requires it. */
    public final String authToken;
    /**
     * Item 160 — multi-token list. When non-empty, any valid (non-expired) token in this
     * list is accepted. The legacy single {@link #authToken} is merged into this list if
     * both are set, so existing single-token deployments continue to work unchanged.
     * Configured via {@code auth.tokens=<tok1>[:<expiryMs>],<tok2>,...}.
     */
    public final List<TokenEntry> authTokens;
    /**
     * When true (and an {@link #authToken} is set), read-only requests (GET/HEAD) that
     * arrive from a loopback address are exempt from the bearer-token check (item 109),
     * so a co-located Prometheus scraper can read /metrics without embedding the token.
     * Mutations and any non-loopback request still require the token; /debug is never
     * exempt. Default false (secure by default).
     */
    public final boolean loopbackReadonlyExempt;
    /** HTTP worker pool size. */
    public final int httpThreads;
    /** Maximum in-flight (uncommitted) client writes before the API sheds load with 429. */
    public final int maxPendingWrites;
    /** Optional CORS Access-Control-Allow-Origin value; CORS headers are sent only when set. */
    public final String corsAllowedOrigin;
    /** Item 79 — comma-separated list of host:port discovery hint addresses. When peers are
     *  not configured statically, Kronos probes these addresses at startup to discover
     *  the cluster topology. */
    private final List<String> discoveryHints;
    /**
     * Issue 249 — optional group identifier for multi-raft deployments.
     * When set, persistent state (WAL, snapshots, term.meta, node.id) is stored under
     * {@code dataDir / groupId} instead of directly under {@code dataDir}. This
     * allows a single node to host multiple Raft groups without file-name collisions.
     */
    public final String groupId;
    /**
     * Issue 27 — shared cluster secret for Raft peer authentication (HMAC-SHA256).
     * Each TCP connection to the Raft port must present a valid HMAC-SHA256 handshake frame
     * before any Raft RPCs are accepted. Null (the default) disables the check.
     */
    public final String clusterSecret;

    /**
     * Item 43 — election priority for this node (0–255; higher = preferred leader).
     * When a follower with a higher priority than an incoming candidate receives a
     * RequestVote, it briefly delays its grant so the higher-priority node has time to
     * start its own election and win. Default 0 means no preference.
     */
    public final int electionPriority;

    /**
     * Item 47 — when true, the node probes peer HTTP addresses during startup to detect
     * whether WAL replay would be slower than receiving a snapshot from the leader. If
     * the local WAL is long ({@code > 2 * snapshotThreshold} estimated entries) and a
     * peer's {@code commitIndex} is ahead by more than {@code snapshotThreshold}, the
     * node boots empty and lets the leader push a snapshot. Default false.
     */
    public final boolean fastRecovery;

    /**
     * Item 54 — when true, WAL appends skip the {@code fsync} call so a write is
     * acknowledged to the client once a quorum of nodes has it in memory. Trades a
     * small crash window for significantly lower write latency. Default false.
     * Set via {@code durability.mode=quorum-memory}.
     */
    public final boolean asyncWrites;

    /**
     * Item 40 — when true, this node acts as a witness: it participates in elections
     * and log replication but does not apply payloads to a state machine. Use in
     * 2-datacenter deployments to form a quorum without storing full value data.
     * Default false.
     */
    public final boolean witnessMode;

    /**
     * Item 134 — path to a 32-byte AES-256 key file for at-rest encryption of
     * WAL payloads and snapshot bodies. Null means encryption is disabled (default).
     * When set, all new WAL records and snapshots are encrypted with AES-256-GCM;
     * existing unencrypted data is not automatically re-encrypted.
     */
    public final String encryptionKeyFile;

    /**
     * Item 42 — leader lease duration in milliseconds. When {@code > 0}, a leader that
     * has received a quorum ack within this window can serve linearizable reads locally
     * without a ReadIndex round-trip. Must be strictly less than
     * {@code election.timeout.min.ms} to be safe; a value equal to or greater than the
     * election floor is logged as a warning (unsafe but not rejected to allow correction
     * without restart). Default 0 = disabled (existing ReadIndex behavior unchanged).
     */
    public final long leaderLeaseDurationMs;

    /**
     * Item 41 — flexible Paxos write-quorum size (W). When {@code > 0}, the
     * {@code FlexibleQuorumEvaluator} is used: an entry is committable once W
     * nodes (including the leader) have it in their logs. The invariant W + R > N
     * must be satisfied at the application layer; Kronos enforces only W here.
     * Default 0 means standard majority ({@code MajorityQuorumEvaluator}).
     */
    public final int quorumWriteSize;

    /**
     * Item 129 — S3-compatible endpoint URL for snapshot archival, e.g.
     * {@code "https://s3.amazonaws.com"} or a MinIO address. Null means disabled.
     * When set, every finalized local snapshot is asynchronously uploaded to the
     * configured bucket; failures are logged but do not affect local durability.
     */
    public final String snapshotArchiveS3Endpoint;
    /** Item 129 — AWS region for S3 signature, e.g. {@code "us-east-1"}. */
    public final String snapshotArchiveS3Region;
    /** Item 129 — S3 bucket name. Required when {@link #snapshotArchiveS3Endpoint} is set. */
    public final String snapshotArchiveS3Bucket;
    /** Item 129 — object key prefix inside the bucket. Default {@code "kronos"}. */
    public final String snapshotArchiveS3Prefix;
    /** Item 129 — AWS access key ID (or S3-compatible equivalent). */
    public final String snapshotArchiveS3AccessKey;
    /** Item 129 — AWS secret access key. */
    public final String snapshotArchiveS3SecretKey;

    /**
     * Item 135 — when true, the node starts in sealed mode and rejects all API
     * calls with 503 until the correct unseal token is POSTed to
     * {@code /admin/unseal}. Protects at-rest encrypted data from a stolen disk.
     * Default false.
     */
    public final boolean sealMode;

    /**
     * Item 135 — token required to unseal. When null and {@link #sealMode} is
     * true, the node remains sealed until restarted with the token configured.
     */
    public final String unsealToken;

    /** Item 159 — when true, prefix-scoped RBAC is enforced on all API endpoints. */
    public final boolean rbacEnabled;

    /** Item 160 — default token expiry in hours (0 = no expiry). Default 720 (30 days). */
    public final int tokenExpiryDefaultHours;

    /** Item 161 — when true, OIDC/JWT tokens are accepted and verified. */
    public final boolean oidcEnabled;
    /** Item 161 — OIDC issuer URL for JWT iss claim verification. */
    public final String oidcIssuerUrl;
    /** Item 161 — JWKS endpoint URL for fetching public keys. */
    public final String oidcJwksUrl;
    /** Item 161 — expected audience in JWT aud claim. */
    public final String oidcAudience;
    /** Item 161 — JWT claim name to extract the role from. Default "roles". */
    public final String oidcRoleClaim;

    /** Item 162 — when true, HTTPS is used for the HTTP API. */
    public final boolean httpsEnabled;
    /** Item 162 — HTTPS port (default 8443). Only used when httpsEnabled=true. */
    public final int httpsPort;
    /** Item 162 — path to the JKS keystore for HTTPS. */
    public final String httpsKeystorePath;
    /** Item 162 — password for the HTTPS keystore. */
    public final String httpsKeystorePassword;
    /** Item 162 — path to the JKS truststore for mTLS client cert validation. */
    public final String httpsTruststorePath;
    /** Item 162 — when true, client certificates are required (mTLS). */
    public final boolean httpsMtlsEnabled;

    /** Item 163 — when true, TLS is enabled on the Raft peer port. */
    public final boolean raftTlsEnabled;
    /** Item 163 — path to the JKS keystore for Raft TLS. */
    public final String raftTlsKeystorePath;
    /** Item 163 — password for the Raft TLS keystore. */
    public final String raftTlsKeystorePassword;
    /** Item 163 — path to the JKS truststore for Raft TLS peer verification. */
    public final String raftTlsTruststorePath;
    /** Item 163 — interval in seconds for checking keystore changes. Default 3600. */
    public final long raftTlsReloadIntervalSeconds;

    /**
     * Item 45/118/119 — this node's shard id in a static multi-raft (sharded)
     * deployment. Each shard is an independently-deployed Raft group (its own
     * process(es), ports, and data dir — typically namespaced via {@link #groupId}).
     * {@code -1} means sharding is disabled: this node serves the entire keyspace
     * through a single Raft group, exactly as before this feature existed.
     */
    public final int shardId;
    /**
     * Total number of shards in the deployment. {@code 1} (the default) means
     * sharding is disabled. When {@code > 1}, {@link #shardId} must be set to a
     * value in {@code [0, shardCount)}.
     */
    public final int shardCount;
    /**
     * Maps shardId → the HTTP addresses ("host:port") of that shard's member
     * nodes, used to redirect a request for a key that does not belong to this
     * node's local shard to a node that can serve it. May include an entry for
     * this node's own shard (unused for routing — local requests are served
     * directly) and need not be exhaustive for shards this deployment never
     * expects to see traffic from directly.
     */
    public final Map<Integer, List<String>> shardAddresses;

    /** Item 79 — returns the discovery hint addresses (may be empty). */
    public List<String> discoveryHints() { return discoveryHints; }

    /**
     * Item 160 — returns the effective token list for bearer-token auth.
     * When {@code auth.tokens} is set, those entries are returned (the legacy
     * {@code auth.token} is already merged in during parsing). When only the
     * legacy {@code auth.token} is set, a singleton list wrapping it is returned.
     * Returns an empty list when no auth is configured.
     */
    public List<TokenEntry> authTokenList() {
        if (!authTokens.isEmpty()) {
            return authTokens;
        }
        if (authToken != null) {
            return List.of(new TokenEntry(authToken, 0L));
        }
        return List.of();
    }

    private KronosConfig(Builder b) {
        this.nodeId = Objects.requireNonNull(b.nodeId, "node.id is required");
        this.bindHost = Objects.requireNonNull(b.bindHost, "bind.host is required");
        this.raftPort = requirePort(b.raftPort, "raft.port");
        this.httpPort = requirePort(b.httpPort, "http.port");
        this.peers = Collections.unmodifiableList(new ArrayList<>(b.peers));
        this.learnerPeers = Collections.unmodifiableList(new ArrayList<>(b.learnerPeers));
        this.peerHttpAddresses = Collections.unmodifiableMap(new LinkedHashMap<>(b.peerHttpAddresses));
        this.dataDir = Objects.requireNonNull(b.dataDir, "data.dir is required");
        this.electionTimeoutMinMs = requirePositive(b.electionTimeoutMinMs, "election.timeout.min.ms");
        this.electionTimeoutMaxMs = requirePositive(b.electionTimeoutMaxMs, "election.timeout.max.ms");
        this.heartbeatIntervalMs = requirePositive(b.heartbeatIntervalMs, "heartbeat.interval.ms");
        this.snapshotThreshold = requirePositive(b.snapshotThreshold, "snapshot.threshold");
        this.snapshotThresholdBytes = b.snapshotThresholdBytes;
        this.snapshotMaxBytesPerSec = b.snapshotMaxBytesPerSec;
        this.debugEnabled = b.debugEnabled;
        this.rpcTimeoutMs = requirePositive(b.rpcTimeoutMs, "rpc.timeout.ms");
        this.authToken = b.authToken;
        this.authTokens = Collections.unmodifiableList(new ArrayList<>(b.authTokens));
        this.loopbackReadonlyExempt = b.loopbackReadonlyExempt;
        this.httpThreads = requirePositive(b.httpThreads, "http.threads");
        this.maxPendingWrites = requirePositive(b.maxPendingWrites, "max.pending.writes");
        this.corsAllowedOrigin = b.corsAllowedOrigin;
        this.discoveryHints = Collections.unmodifiableList(new ArrayList<>(b.discoveryHints));
        this.groupId       = b.groupId;
        this.clusterSecret = b.clusterSecret;
        this.fastRecovery       = b.fastRecovery;
        this.asyncWrites        = b.asyncWrites;
        this.witnessMode        = b.witnessMode;
        this.encryptionKeyFile  = b.encryptionKeyFile;
        this.leaderLeaseDurationMs = b.leaderLeaseDurationMs;
        this.quorumWriteSize    = b.quorumWriteSize;
        this.snapshotArchiveS3Endpoint  = b.snapshotArchiveS3Endpoint;
        this.snapshotArchiveS3Region    = b.snapshotArchiveS3Region != null
                                            ? b.snapshotArchiveS3Region : "us-east-1";
        this.snapshotArchiveS3Bucket    = b.snapshotArchiveS3Bucket;
        this.snapshotArchiveS3Prefix    = b.snapshotArchiveS3Prefix != null
                                            ? b.snapshotArchiveS3Prefix : "kronos";
        this.snapshotArchiveS3AccessKey = b.snapshotArchiveS3AccessKey;
        this.snapshotArchiveS3SecretKey = b.snapshotArchiveS3SecretKey;
        this.sealMode           = b.sealMode;
        this.unsealToken        = b.unsealToken;
        this.rbacEnabled              = b.rbacEnabled;
        this.tokenExpiryDefaultHours  = b.tokenExpiryDefaultHours;
        this.oidcEnabled              = b.oidcEnabled;
        this.oidcIssuerUrl            = b.oidcIssuerUrl;
        this.oidcJwksUrl              = b.oidcJwksUrl;
        this.oidcAudience             = b.oidcAudience;
        this.oidcRoleClaim            = b.oidcRoleClaim != null ? b.oidcRoleClaim : "roles";
        this.httpsEnabled             = b.httpsEnabled;
        this.httpsPort                = b.httpsPort > 0 ? b.httpsPort : 8443;
        this.httpsKeystorePath        = b.httpsKeystorePath;
        this.httpsKeystorePassword    = b.httpsKeystorePassword;
        this.httpsTruststorePath      = b.httpsTruststorePath;
        this.httpsMtlsEnabled         = b.httpsMtlsEnabled;
        this.raftTlsEnabled                = b.raftTlsEnabled;
        this.raftTlsKeystorePath           = b.raftTlsKeystorePath;
        this.raftTlsKeystorePassword       = b.raftTlsKeystorePassword;
        this.raftTlsTruststorePath         = b.raftTlsTruststorePath;
        this.raftTlsReloadIntervalSeconds  = b.raftTlsReloadIntervalSeconds > 0
                                                ? b.raftTlsReloadIntervalSeconds : 3600L;
        this.shardId       = b.shardId;
        this.shardCount    = b.shardCount > 0 ? b.shardCount : 1;
        Map<Integer, List<String>> shardAddr = new LinkedHashMap<>();
        for (Map.Entry<Integer, List<String>> e : b.shardAddresses.entrySet()) {
            shardAddr.put(e.getKey(), Collections.unmodifiableList(new ArrayList<>(e.getValue())));
        }
        this.shardAddresses = Collections.unmodifiableMap(shardAddr);
        // Sharding is opt-in: shardCount==1 (the default) reproduces today's
        // single-Raft-group behavior exactly, so existing deployments/tests that
        // never set shard.* are entirely unaffected by this validation.
        if (this.shardCount > 1 && (this.shardId < 0 || this.shardId >= this.shardCount)) {
            throw new IllegalArgumentException("shard.id (" + this.shardId
                + ") must be in [0, shard.count) when shard.count > 1; got shard.count="
                + this.shardCount);
        }
        if (b.electionPriority < 0 || b.electionPriority > 255) {
            throw new IllegalArgumentException(
                "election.priority must be 0–255, got: " + b.electionPriority);
        }
        this.electionPriority = b.electionPriority;

        if (electionTimeoutMinMs > electionTimeoutMaxMs) {
            throw new IllegalArgumentException(
                "election.timeout.min.ms (" + electionTimeoutMinMs
                    + ") must be <= election.timeout.max.ms (" + electionTimeoutMaxMs + ")");
        }
        if (heartbeatIntervalMs >= electionTimeoutMinMs) {
            throw new IllegalArgumentException(
                "heartbeat.interval.ms (" + heartbeatIntervalMs
                    + ") must be strictly less than election.timeout.min.ms ("
                    + electionTimeoutMinMs + ")");
        }
        // The RPC timeout must be less than the minimum election timeout. If not,
        // a heartbeat whose response is merely slow (within the RPC budget) can still
        // cause followers to time out and elect before the leader can retry — chronic
        // unnecessary elections under normal GC/network jitter.
        if (rpcTimeoutMs >= electionTimeoutMinMs) {
            throw new IllegalArgumentException(
                "rpc.timeout.ms (" + rpcTimeoutMs
                    + ") must be < election.timeout.min.ms (" + electionTimeoutMinMs
                    + ") — a slow heartbeat response cannot time out before followers elect");
        }
        // electionTimeoutMin should be a healthy multiple of heartbeat interval so
        // followers don't time out from a single missed heartbeat.
        if (electionTimeoutMinMs < 3 * heartbeatIntervalMs) {
            throw new IllegalArgumentException(
                "election.timeout.min.ms (" + electionTimeoutMinMs
                    + ") should be at least 3x heartbeat.interval.ms (" + heartbeatIntervalMs
                    + ") — current value risks spurious elections from a single missed heartbeat");
        }

        // Item 42 — warn when lease duration meets or exceeds the election floor.
        // A lease >= electionTimeoutMinMs is unsafe: a new leader could be elected
        // before the old lease expires, allowing two nodes to serve linearizable reads.
        // We warn rather than throw so a misconfigured node can be reconfigured online.
        if (b.leaderLeaseDurationMs > 0
                && b.leaderLeaseDurationMs >= b.electionTimeoutMinMs) {
            log.warn("leader.lease.duration.ms (%d) is >= election.timeout.min.ms (%d) — "
                + "unsafe: two leaders could both hold a valid lease simultaneously; "
                + "set a value strictly less than the election floor",
                b.leaderLeaseDurationMs, b.electionTimeoutMinMs);
        }

        // The peer set must be internally consistent: a node listed among its own
        // peers, or a duplicated peer id, inflates the computed cluster size and
        // quorum — the node would require (or count) more votes/acks than the real
        // membership justifies, which is a safety hazard, not a tuning matter.
        Set<NodeId> seen = new HashSet<>();
        for (PeerConfig peer : peers) {
            if (peer.nodeId().equals(nodeId)) {
                throw new IllegalArgumentException(
                    "peers must not include this node itself: " + nodeId.value());
            }
            if (!seen.add(peer.nodeId())) {
                throw new IllegalArgumentException(
                    "duplicate peer id in peers: " + peer.nodeId().value());
            }
        }
    }

    private static int requirePort(int v, String name) {
        if (v <= 0 || v > 65_535) {
            throw new IllegalArgumentException(name + " out of range: " + v);
        }
        return v;
    }

    private static int requirePositive(int v, String name) {
        if (v <= 0) {
            throw new IllegalArgumentException(name + " must be > 0, got " + v);
        }
        return v;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static KronosConfig fromFile(Path path) throws IOException {
        Properties props = new Properties();
        try (var in = java.nio.file.Files.newInputStream(path)) {
            props.load(in);
        }
        return fromProperties(props);
    }

    public static KronosConfig fromEnv() {
        Properties props = new Properties();
        System.getenv().forEach((k, v) -> {
            if (k.startsWith("KRONOS_")) {
                // Locale.ROOT: a default-locale toLowerCase can mangle keys on some
                // JVMs (e.g. the Turkish dotless-i), corrupting config property names.
                String key = k.substring("KRONOS_".length())
                    .toLowerCase(Locale.ROOT).replace('_', '.');
                props.setProperty(key, v);
            }
        });
        return fromProperties(props);
    }

    public static KronosConfig fromProperties(Properties p) {
        Builder b = builder()
            .nodeId(NodeId.of(required(p, "node.id")))
            .bindHost(required(p, "bind.host"))
            .raftPort(Integer.parseInt(required(p, "raft.port")))
            .httpPort(Integer.parseInt(required(p, "http.port")))
            .dataDir(Paths.get(required(p, "data.dir")))
            .electionTimeoutMinMs(intOrDefault(p, "election.timeout.min.ms", DEFAULT_ELECTION_TIMEOUT_MIN_MS))
            .electionTimeoutMaxMs(intOrDefault(p, "election.timeout.max.ms", DEFAULT_ELECTION_TIMEOUT_MAX_MS))
            .heartbeatIntervalMs(intOrDefault(p, "heartbeat.interval.ms", DEFAULT_HEARTBEAT_INTERVAL_MS))
            .snapshotThreshold(intOrDefault(p, "snapshot.threshold", DEFAULT_SNAPSHOT_THRESHOLD))
            .snapshotThresholdBytes(longOrDefault(p, "snapshot.threshold.bytes", -1L))
            .snapshotMaxBytesPerSec(longOrDefault(p, "snapshot.max.bytes.per.sec", 0L))
            .debugEnabled(Boolean.parseBoolean(p.getProperty("debug.enabled", "false").trim()))
            .rpcTimeoutMs(intOrDefault(p, "rpc.timeout.ms", DEFAULT_RPC_TIMEOUT_MS))
            .httpThreads(intOrDefault(p, "http.threads", DEFAULT_HTTP_THREADS))
            .maxPendingWrites(intOrDefault(p, "max.pending.writes", DEFAULT_MAX_PENDING_WRITES))
            .electionPriority(intOrDefault(p, "election.priority", 0));
        String token = p.getProperty("auth.token");
        if (token != null && !token.isBlank()) {
            b.authToken(token.trim());
        }
        // Item 160 — multi-token list: comma-separated entries, each optionally
        // suffixed with an expiry epoch-ms (e.g. "tok1:1893456000000,tok2").
        // If auth.token is also set it is merged as an additional never-expiring entry.
        String tokensRaw = p.getProperty("auth.tokens", "").trim();
        if (!tokensRaw.isEmpty()) {
            for (String chunk : tokensRaw.split(",")) {
                String t = chunk.trim();
                if (!t.isEmpty()) {
                    b.addAuthToken(TokenEntry.parse(t));
                }
            }
        }
        // Merge legacy auth.token into the multi-token list when both are set so that
        // authTokenList() only needs to inspect one field.
        if (token != null && !token.isBlank() && !tokensRaw.isEmpty()) {
            b.addAuthToken(new TokenEntry(token.trim(), 0L));
        }
        String cors = p.getProperty("cors.allowed.origin");
        if (cors != null && !cors.isBlank()) {
            b.corsAllowedOrigin(cors.trim());
        }
        b.loopbackReadonlyExempt(
            Boolean.parseBoolean(p.getProperty("auth.loopback.readonly.exempt", "false").trim()));

        // peers.priority: optional map nodeId→priority, e.g. "n1=10,n2=5"
        // Parsed into a temporary map; applied when peers are added below.
        Map<String, Integer> peerPriorities = new HashMap<>();
        String peersPriorityRaw = p.getProperty("peers.priority", "").trim();
        if (!peersPriorityRaw.isEmpty()) {
            for (String chunk : peersPriorityRaw.split(",")) {
                chunk = chunk.trim();
                int eq = chunk.indexOf('=');
                if (eq > 0 && eq < chunk.length() - 1) {
                    peerPriorities.put(chunk.substring(0, eq).trim(),
                        Integer.parseInt(chunk.substring(eq + 1).trim()));
                }
            }
        }

        String peersRaw = p.getProperty("peers", "").trim();
        if (!peersRaw.isEmpty()) {
            for (String chunk : peersRaw.split(",")) {
                PeerConfig pc = parsePeer(chunk.trim());
                int pri = peerPriorities.getOrDefault(pc.nodeId().value(), 0);
                b.addPeer(new PeerConfig(pc.nodeId(), pc.host(), pc.raftPort(), pri));
            }
        }
        String peersHttpRaw = p.getProperty("peers.http", "").trim();
        if (!peersHttpRaw.isEmpty()) {
            for (String chunk : peersHttpRaw.split(",")) {
                int eq = chunk.indexOf('=');
                if (eq > 0 && eq < chunk.length() - 1) {
                    b.addPeerHttpAddress(NodeId.of(chunk.substring(0, eq).trim()),
                                        chunk.substring(eq + 1).trim());
                }
            }
        }
        // Item 39 — learner (non-voting) peers: id=host:raftPort,...
        String learnerPeersRaw = p.getProperty("learner.peers", "").trim();
        if (!learnerPeersRaw.isEmpty()) {
            for (String chunk : learnerPeersRaw.split(",")) {
                PeerConfig pc = parsePeer(chunk.trim());
                b.addLearnerPeer(new PeerConfig(pc.nodeId(), pc.host(), pc.raftPort()));
            }
        }
        // Issue 249 — per-group data dir namespace
        String groupIdRaw = p.getProperty("group.id");
        if (groupIdRaw != null && !groupIdRaw.isBlank()) {
            b.groupId(groupIdRaw.trim());
        }
        // Issue 27 — cluster secret for Raft peer authentication
        String clusterSecretRaw = p.getProperty("cluster.secret");
        if (clusterSecretRaw != null && !clusterSecretRaw.isBlank()) {
            b.clusterSecret(clusterSecretRaw.trim());
        }
        // Item 79 — discovery hints
        String hintsRaw = p.getProperty("discovery.hints", "").trim();
        if (!hintsRaw.isEmpty()) {
            for (String hint : hintsRaw.split(",")) {
                String h = hint.trim();
                if (!h.isEmpty()) {
                    b.addDiscoveryHint(h);
                }
            }
        }
        b.fastRecovery(Boolean.parseBoolean(p.getProperty("fast.recovery", "false").trim()));
        b.asyncWrites("quorum-memory".equals(p.getProperty("durability.mode", "").trim()));
        b.witnessMode(Boolean.parseBoolean(p.getProperty("witness.mode", "false").trim()));
        String encKeyFile = p.getProperty("encryption.key.file");
        if (encKeyFile != null && !encKeyFile.isBlank()) {
            b.encryptionKeyFile(encKeyFile.trim());
        }
        b.leaderLeaseDurationMs(longOrDefault(p, "leader.lease.duration.ms", 0L));
        b.quorumWriteSize(intOrDefault(p, "quorum.write.size", 0));
        // Item 129 — S3 snapshot archival
        String s3Endpoint = p.getProperty("snapshot.archive.s3.endpoint");
        if (s3Endpoint != null && !s3Endpoint.isBlank()) {
            b.snapshotArchiveS3Endpoint(s3Endpoint.trim());
        }
        String s3Region = p.getProperty("snapshot.archive.s3.region");
        if (s3Region != null && !s3Region.isBlank()) {
            b.snapshotArchiveS3Region(s3Region.trim());
        }
        String s3Bucket = p.getProperty("snapshot.archive.s3.bucket");
        if (s3Bucket != null && !s3Bucket.isBlank()) {
            b.snapshotArchiveS3Bucket(s3Bucket.trim());
        }
        String s3Prefix = p.getProperty("snapshot.archive.s3.prefix");
        if (s3Prefix != null && !s3Prefix.isBlank()) {
            b.snapshotArchiveS3Prefix(s3Prefix.trim());
        }
        String s3AccessKey = p.getProperty("snapshot.archive.s3.access.key");
        if (s3AccessKey != null && !s3AccessKey.isBlank()) {
            b.snapshotArchiveS3AccessKey(s3AccessKey.trim());
        }
        String s3SecretKey = p.getProperty("snapshot.archive.s3.secret.key");
        if (s3SecretKey != null && !s3SecretKey.isBlank()) {
            b.snapshotArchiveS3SecretKey(s3SecretKey.trim());
        }
        b.sealMode(Boolean.parseBoolean(p.getProperty("seal.mode", "false").trim()));
        String unsealTokenRaw = p.getProperty("seal.unseal.token");
        if (unsealTokenRaw != null && !unsealTokenRaw.isBlank()) {
            b.unsealToken(unsealTokenRaw.trim());
        }
        b.rbacEnabled(Boolean.parseBoolean(p.getProperty("rbac.enabled", "false").trim()));
        b.tokenExpiryDefaultHours(intOrDefault(p, "token.expiry.default.hours", 720));
        b.oidcEnabled(Boolean.parseBoolean(p.getProperty("oidc.enabled", "false").trim()));
        String oidcIssuerRaw = p.getProperty("oidc.issuer.url");
        if (oidcIssuerRaw != null && !oidcIssuerRaw.isBlank()) {
            b.oidcIssuerUrl(oidcIssuerRaw.trim());
        }
        String oidcJwksRaw = p.getProperty("oidc.jwks.url");
        if (oidcJwksRaw != null && !oidcJwksRaw.isBlank()) {
            b.oidcJwksUrl(oidcJwksRaw.trim());
        }
        String oidcAudRaw = p.getProperty("oidc.audience");
        if (oidcAudRaw != null && !oidcAudRaw.isBlank()) {
            b.oidcAudience(oidcAudRaw.trim());
        }
        String oidcRoleClaimRaw = p.getProperty("oidc.role.claim");
        if (oidcRoleClaimRaw != null && !oidcRoleClaimRaw.isBlank()) {
            b.oidcRoleClaim(oidcRoleClaimRaw.trim());
        }
        b.httpsEnabled(Boolean.parseBoolean(p.getProperty("https.enabled", "false").trim()));
        b.httpsPort(intOrDefault(p, "https.port", 8443));
        String httpsKsPath = p.getProperty("https.keystore.path");
        if (httpsKsPath != null && !httpsKsPath.isBlank()) {
            b.httpsKeystorePath(httpsKsPath.trim());
        }
        String httpsKsPwd = p.getProperty("https.keystore.password");
        if (httpsKsPwd != null && !httpsKsPwd.isBlank()) {
            b.httpsKeystorePassword(httpsKsPwd.trim());
        }
        String httpsTsPath = p.getProperty("https.truststore.path");
        if (httpsTsPath != null && !httpsTsPath.isBlank()) {
            b.httpsTruststorePath(httpsTsPath.trim());
        }
        b.httpsMtlsEnabled(Boolean.parseBoolean(p.getProperty("https.mtls.enabled", "false").trim()));
        b.raftTlsEnabled(Boolean.parseBoolean(p.getProperty("raft.tls.enabled", "false").trim()));
        String raftTlsKsPath = p.getProperty("raft.tls.keystore.path");
        if (raftTlsKsPath != null && !raftTlsKsPath.isBlank()) {
            b.raftTlsKeystorePath(raftTlsKsPath.trim());
        }
        String raftTlsKsPwd = p.getProperty("raft.tls.keystore.password");
        if (raftTlsKsPwd != null && !raftTlsKsPwd.isBlank()) {
            b.raftTlsKeystorePassword(raftTlsKsPwd.trim());
        }
        String raftTlsTsPath = p.getProperty("raft.tls.truststore.path");
        if (raftTlsTsPath != null && !raftTlsTsPath.isBlank()) {
            b.raftTlsTruststorePath(raftTlsTsPath.trim());
        }
        b.raftTlsReloadIntervalSeconds(longOrDefault(p, "raft.tls.reload.interval.seconds", 3600L));
        // Item 45/118/119 (multi-raft) — static shard placement.
        b.shardId(intOrDefault(p, "shard.id", -1));
        b.shardCount(intOrDefault(p, "shard.count", 1));
        // shard.addresses format: "<shardId>=<host:port>,<host:port>;<shardId>=<host:port>,..."
        String shardAddrRaw = p.getProperty("shard.addresses", "").trim();
        if (!shardAddrRaw.isEmpty()) {
            Map<Integer, List<String>> shardAddrMap = new LinkedHashMap<>();
            for (String shardChunk : shardAddrRaw.split(";")) {
                shardChunk = shardChunk.trim();
                if (shardChunk.isEmpty()) {
                    continue;
                }
                int eq = shardChunk.indexOf('=');
                if (eq <= 0 || eq >= shardChunk.length() - 1) {
                    throw new IllegalArgumentException(
                        "shard.addresses entry must be '<shardId>=<addr>[,<addr>...]', got: " + shardChunk);
                }
                int sid = Integer.parseInt(shardChunk.substring(0, eq).trim());
                List<String> addrs = new ArrayList<>();
                for (String addr : shardChunk.substring(eq + 1).split(",")) {
                    addr = addr.trim();
                    if (!addr.isEmpty()) {
                        addrs.add(addr);
                    }
                }
                shardAddrMap.put(sid, addrs);
            }
            b.shardAddresses(shardAddrMap);
        }
        warnUnknownKeys(p);
        return b.build();
    }

    /**
     * Logs a warning for every key in {@code p} that is not a recognized Kronos
     * setting. A typo (e.g. {@code KRONOS_ELECTION_TIMEOUT_MS} instead of
     * {@code KRONOS_ELECTION_TIMEOUT_MIN_MS}) would otherwise be silently ignored
     * and the default applied, making the discrepancy invisible until production.
     */
    private static void warnUnknownKeys(Properties p) {
        for (String key : p.stringPropertyNames()) {
            if (!KNOWN_KEYS.contains(key)) {
                log.warn("unrecognized config key '%s' — typo? Known keys: %s",
                    key, KNOWN_KEYS);
            }
        }
    }

    private static PeerConfig parsePeer(String spec) {
        int eq = spec.indexOf('=');
        if (eq <= 0 || eq >= spec.length() - 1) {
            throw new IllegalArgumentException("peer must be 'nodeId=host:port', got: " + spec);
        }
        String hostPort = spec.substring(eq + 1).trim();
        String id = spec.substring(0, eq).trim();
        String host;
        String portStr;
        if (hostPort.startsWith("[")) {
            // Bracketed IPv6 literal: [addr]:port
            int close = hostPort.indexOf(']');
            if (close < 0 || close + 1 >= hostPort.length() || hostPort.charAt(close + 1) != ':') {
                throw new IllegalArgumentException("peer [ipv6]:port malformed: " + hostPort);
            }
            host = hostPort.substring(1, close).trim();
            portStr = hostPort.substring(close + 2).trim();
            if (host.isEmpty()) {
                throw new IllegalArgumentException("peer [ipv6]:port malformed: " + hostPort);
            }
        } else {
            int colon = hostPort.lastIndexOf(':');
            if (colon <= 0 || colon >= hostPort.length() - 1) {
                throw new IllegalArgumentException("peer host:port malformed: " + hostPort);
            }
            // A bare IPv6 literal has multiple colons and is ambiguous — require brackets.
            if (hostPort.indexOf(':') != colon) {
                throw new IllegalArgumentException(
                    "ambiguous IPv6 peer address, use [addr]:port form: " + hostPort);
            }
            host = hostPort.substring(0, colon).trim();
            portStr = hostPort.substring(colon + 1).trim();
        }
        int port;
        try {
            port = Integer.parseInt(portStr);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("peer port not numeric: " + hostPort, e);
        }
        return new PeerConfig(NodeId.of(id), host, port);
    }

    private static String required(Properties p, String key) {
        String v = p.getProperty(key);
        if (v == null || v.isBlank()) {
            throw new IllegalArgumentException("missing required config: " + key);
        }
        return v.trim();
    }

    private static int intOrDefault(Properties p, String key, int def) {
        String v = p.getProperty(key);
        if (v == null || v.isBlank()) {
            return def;
        }
        return Integer.parseInt(v.trim());
    }

    private static long longOrDefault(Properties p, String key, long def) {
        String v = p.getProperty(key);
        if (v == null || v.isBlank()) {
            return def;
        }
        return Long.parseLong(v.trim());
    }

    @Override
    public String toString() {
        return "KronosConfig{" + nodeId
            + " bind=" + bindHost
            + " raft=" + raftPort
            + " http=" + httpPort
            + " peers=" + peers.size()
            + " data=" + dataDir
            + '}';
    }

    public static final class Builder {
        private NodeId nodeId;
        private String bindHost = "0.0.0.0";
        private int raftPort;
        private int httpPort;
        private final List<PeerConfig> peers = new ArrayList<>();
        private final List<PeerConfig> learnerPeers = new ArrayList<>();
        private final Map<NodeId, String> peerHttpAddresses = new LinkedHashMap<>();
        private Path dataDir;
        private int electionTimeoutMinMs = DEFAULT_ELECTION_TIMEOUT_MIN_MS;
        private int electionTimeoutMaxMs = DEFAULT_ELECTION_TIMEOUT_MAX_MS;
        private int heartbeatIntervalMs = DEFAULT_HEARTBEAT_INTERVAL_MS;
        private int snapshotThreshold = DEFAULT_SNAPSHOT_THRESHOLD;
        private long snapshotThresholdBytes = -1L;
        private long snapshotMaxBytesPerSec;
        private boolean debugEnabled;
        private int rpcTimeoutMs = DEFAULT_RPC_TIMEOUT_MS;
        private String authToken;
        private final List<TokenEntry> authTokens = new ArrayList<>();
        private boolean loopbackReadonlyExempt;
        private int httpThreads = DEFAULT_HTTP_THREADS;
        private int maxPendingWrites = DEFAULT_MAX_PENDING_WRITES;
        private String corsAllowedOrigin;
        private final List<String> discoveryHints = new ArrayList<>();
        private String groupId;
        private String clusterSecret;
        private int electionPriority;
        private boolean fastRecovery;
        private boolean asyncWrites;
        private boolean witnessMode;
        private String encryptionKeyFile;
        private long leaderLeaseDurationMs;
        private int quorumWriteSize;
        private String snapshotArchiveS3Endpoint;
        private String snapshotArchiveS3Region;
        private String snapshotArchiveS3Bucket;
        private String snapshotArchiveS3Prefix;
        private String snapshotArchiveS3AccessKey;
        private String snapshotArchiveS3SecretKey;
        private boolean sealMode;
        private String unsealToken;
        private boolean rbacEnabled;
        private int tokenExpiryDefaultHours = 720;
        private boolean oidcEnabled;
        private String oidcIssuerUrl;
        private String oidcJwksUrl;
        private String oidcAudience;
        private String oidcRoleClaim;
        private boolean httpsEnabled;
        private int httpsPort = 8443;
        private String httpsKeystorePath;
        private String httpsKeystorePassword;
        private String httpsTruststorePath;
        private boolean httpsMtlsEnabled;
        private boolean raftTlsEnabled;
        private String raftTlsKeystorePath;
        private String raftTlsKeystorePassword;
        private String raftTlsTruststorePath;
        private long raftTlsReloadIntervalSeconds = 3600L;
        private int shardId = -1;
        private int shardCount = 1;
        private final Map<Integer, List<String>> shardAddresses = new LinkedHashMap<>();

        public Builder nodeId(NodeId v)               { this.nodeId = v; return this; }
        public Builder bindHost(String v)             { this.bindHost = v; return this; }
        public Builder raftPort(int v)                { this.raftPort = v; return this; }
        public Builder httpPort(int v)                { this.httpPort = v; return this; }
        public Builder dataDir(Path v)                { this.dataDir = v; return this; }
        public Builder addPeer(PeerConfig v)          { this.peers.add(v); return this; }
        public Builder peers(List<PeerConfig> v)      { this.peers.clear(); this.peers.addAll(v); return this; }
        public Builder addLearnerPeer(PeerConfig v)   { this.learnerPeers.add(v); return this; }
        public Builder addPeerHttpAddress(NodeId id, String hostPort) { this.peerHttpAddresses.put(id, hostPort); return this; }
        public Builder electionTimeoutMinMs(int v)    { this.electionTimeoutMinMs = v; return this; }
        public Builder electionTimeoutMaxMs(int v)    { this.electionTimeoutMaxMs = v; return this; }
        public Builder heartbeatIntervalMs(int v)     { this.heartbeatIntervalMs = v; return this; }
        public Builder snapshotThreshold(int v)            { this.snapshotThreshold = v; return this; }
        public Builder snapshotThresholdBytes(long v)      { this.snapshotThresholdBytes = v; return this; }
        public Builder snapshotMaxBytesPerSec(long v)      { this.snapshotMaxBytesPerSec = v; return this; }
        public Builder debugEnabled(boolean v)             { this.debugEnabled = v; return this; }
        public Builder rpcTimeoutMs(int v)            { this.rpcTimeoutMs = v; return this; }
        public Builder authToken(String v)            { this.authToken = v; return this; }
        public Builder addAuthToken(TokenEntry v)     { this.authTokens.add(v); return this; }
        public Builder loopbackReadonlyExempt(boolean v) { this.loopbackReadonlyExempt = v; return this; }
        public Builder httpThreads(int v)             { this.httpThreads = v; return this; }
        public Builder maxPendingWrites(int v)        { this.maxPendingWrites = v; return this; }
        public Builder corsAllowedOrigin(String v)    { this.corsAllowedOrigin = v; return this; }
        public Builder addDiscoveryHint(String v)     { this.discoveryHints.add(v); return this; }
        public Builder groupId(String v)              { this.groupId = v; return this; }
        public Builder clusterSecret(String v)        { this.clusterSecret = v; return this; }
        public Builder electionPriority(int v)        { this.electionPriority = v; return this; }
        public Builder fastRecovery(boolean v)        { this.fastRecovery = v; return this; }
        public Builder asyncWrites(boolean v)         { this.asyncWrites = v; return this; }
        public Builder witnessMode(boolean v)         { this.witnessMode = v; return this; }
        public Builder encryptionKeyFile(String v)    { this.encryptionKeyFile = v; return this; }
        public Builder leaderLeaseDurationMs(long v)  { this.leaderLeaseDurationMs = v; return this; }
        public Builder quorumWriteSize(int v)         { this.quorumWriteSize = v; return this; }
        public Builder snapshotArchiveS3Endpoint(String v)  { this.snapshotArchiveS3Endpoint = v; return this; }
        public Builder snapshotArchiveS3Region(String v)    { this.snapshotArchiveS3Region = v; return this; }
        public Builder snapshotArchiveS3Bucket(String v)    { this.snapshotArchiveS3Bucket = v; return this; }
        public Builder snapshotArchiveS3Prefix(String v)    { this.snapshotArchiveS3Prefix = v; return this; }
        public Builder snapshotArchiveS3AccessKey(String v) { this.snapshotArchiveS3AccessKey = v; return this; }
        public Builder snapshotArchiveS3SecretKey(String v) { this.snapshotArchiveS3SecretKey = v; return this; }
        public Builder sealMode(boolean v)            { this.sealMode = v; return this; }
        public Builder unsealToken(String v)          { this.unsealToken = v; return this; }
        public Builder rbacEnabled(boolean v)              { this.rbacEnabled = v; return this; }
        public Builder tokenExpiryDefaultHours(int v)      { this.tokenExpiryDefaultHours = v; return this; }
        public Builder oidcEnabled(boolean v)              { this.oidcEnabled = v; return this; }
        public Builder oidcIssuerUrl(String v)             { this.oidcIssuerUrl = v; return this; }
        public Builder oidcJwksUrl(String v)               { this.oidcJwksUrl = v; return this; }
        public Builder oidcAudience(String v)              { this.oidcAudience = v; return this; }
        public Builder oidcRoleClaim(String v)             { this.oidcRoleClaim = v; return this; }
        public Builder httpsEnabled(boolean v)             { this.httpsEnabled = v; return this; }
        public Builder httpsPort(int v)                    { this.httpsPort = v; return this; }
        public Builder httpsKeystorePath(String v)         { this.httpsKeystorePath = v; return this; }
        public Builder httpsKeystorePassword(String v)     { this.httpsKeystorePassword = v; return this; }
        public Builder httpsTruststorePath(String v)       { this.httpsTruststorePath = v; return this; }
        public Builder httpsMtlsEnabled(boolean v)         { this.httpsMtlsEnabled = v; return this; }
        public Builder raftTlsEnabled(boolean v)           { this.raftTlsEnabled = v; return this; }
        public Builder raftTlsKeystorePath(String v)       { this.raftTlsKeystorePath = v; return this; }
        public Builder raftTlsKeystorePassword(String v)   { this.raftTlsKeystorePassword = v; return this; }
        public Builder raftTlsTruststorePath(String v)     { this.raftTlsTruststorePath = v; return this; }
        public Builder raftTlsReloadIntervalSeconds(long v){ this.raftTlsReloadIntervalSeconds = v; return this; }
        public Builder shardId(int v)                 { this.shardId = v; return this; }
        public Builder shardCount(int v)               { this.shardCount = v; return this; }
        public Builder shardAddresses(Map<Integer, List<String>> v) {
            this.shardAddresses.clear();
            this.shardAddresses.putAll(v);
            return this;
        }

        public KronosConfig build() { return new KronosConfig(this); }
    }
}
