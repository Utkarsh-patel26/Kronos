package io.kronos.server;

import io.kronos.common.config.KronosConfig;
import io.kronos.common.config.PeerConfig;
import io.kronos.common.log.KronosLogger;
import io.kronos.common.model.LogEntry;
import io.kronos.common.model.NodeId;
import io.kronos.network.channel.NioServer;
import io.kronos.network.rpc.RpcChannel;
import io.kronos.network.rpc.RpcDispatcher;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.log.PersistentRaftLog;
import io.kronos.raft.log.RaftLog;
import io.kronos.raft.membership.PeerChannelFactory;
import io.kronos.server.http.HttpApiServer;
import io.kronos.server.kv.KvStateMachine;
import io.kronos.storage.encryption.AtRestEncryption;
import io.kronos.storage.snapshot.SnapshotManager;
import io.kronos.storage.snapshot.SnapshotMetadata;
import io.kronos.storage.wal.WriteAheadLog;

import io.kronos.raft.core.RaftRole;
import io.kronos.server.http.AdminHandler;
import io.kronos.server.http.AuditLogger;
import io.kronos.server.security.SealManager;

import java.io.IOException;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32;

/**
 * Assembles and starts the full Kronos node from a validated {@link KronosConfig}.
 *
 * Start sequence:
 * <ol>
 *   <li>Raft thread (single-threaded scheduled executor)</li>
 *   <li>KV state machine (apply snapshot if one exists on disk)</li>
 *   <li>WAL + PersistentRaftLog</li>
 *   <li>SnapshotManager</li>
 *   <li>NioServer + RpcDispatcher</li>
 *   <li>RpcChannels for every peer</li>
 *   <li>RaftNode</li>
 *   <li>HTTP API server</li>
 *   <li>JVM shutdown hook for clean teardown</li>
 * </ol>
 */
public class NodeBootstrap {

    private static final KronosLogger log = KronosLogger.forClass(NodeBootstrap.class);

    private final KronosConfig cfg;

    public NodeBootstrap(KronosConfig cfg) {
        this.cfg = cfg;
    }

    /**
     * Item 86 — starts the node and returns a {@link KronosNode} for embedded use.
     * Delegates to {@link #start()} for full wiring, with references to raft and SM.
     */
    public static KronosNode startEmbedded(KronosConfig cfg) throws IOException {
        // Captures via array trick to allow lambda reference before assignment
        KronosNode[] holder = new KronosNode[1];
        // We need a special version that returns references — use a subclass approach
        // via a collector that we pass in
        final io.kronos.server.kv.KvStateMachine[] smHolder = new io.kronos.server.kv.KvStateMachine[1];
        final io.kronos.raft.core.RaftNode[]       rnHolder = new io.kronos.raft.core.RaftNode[1];
        final Runnable[]                           stopper  = new Runnable[1];
        new NodeBootstrap(cfg) {
            @Override
            protected void onStarted(io.kronos.raft.core.RaftNode raft,
                                     io.kronos.server.kv.KvStateMachine sm,
                                     Runnable stopAction) {
                rnHolder[0] = raft;
                smHolder[0] = sm;
                stopper[0]  = stopAction;
            }
        }.start();
        holder[0] = KronosNode.of(rnHolder[0], smHolder[0], stopper[0]);
        return holder[0];
    }

    /** Called after successful startup; override to capture internal references. */
    protected void onStarted(RaftNode raft, KvStateMachine sm, Runnable stopAction) {
        // default no-op
    }

    public void start() throws IOException {
        log.info("starting node %s  raft=%d  http=%d", cfg.nodeId.value(), cfg.raftPort, cfg.httpPort);

        // 0a. Acquire an exclusive file lock on the data directory so two processes
        //     with the same config never open the same WAL concurrently — interleaved
        //     appends produce a corrupted log that individually passes CRC but forms
        //     an inconsistent index sequence.
        acquireDataDirLock();

        // 0b. Bind the node identity to the data dir. Booting with the wrong node.id
        //     over another node's data silently adopts its vote history — a double
        //     vote in the same term. Refuse to start on mismatch.
        bindNodeIdentity();

        // 0d. Item 79 — discovery hints. If no static peers are configured, probe
        //     hint addresses to discover the cluster topology.
        tryDiscoveryHints(cfg);

        // 0c. Cluster UUID (item 91) — persistent identity shared across all nodes
        //     in the same cluster so tooling can detect accidental cross-cluster
        //     connections. Generated on first boot; logged on every start.
        ensureClusterUuid();

        // 1. Raft executor — all Raft state lives here
        ScheduledExecutorService raftThread = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "raft-" + cfg.nodeId.value());
            t.setDaemon(false);
            return t;
        });

        // Issue 207 — dedicated single-threaded WAL executor so follower AppendEntries
        // fsyncs do not block the raft thread. Non-daemon so in-flight WAL writes are
        // allowed to complete during a clean shutdown before the JVM exits.
        final java.util.concurrent.ExecutorService walExecutor =
            Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "wal-" + cfg.nodeId.value());
                t.setDaemon(false);
                return t;
            });

        // Issue 249: per-group data dir namespace. When group.id is set all Raft-specific
        // persistent state lives in dataDir/groupId/, not directly in dataDir. This lets a
        // node host multiple Raft groups without file-name collisions. Null = single-group
        // backward-compatible layout.
        Path raftDataDir = cfg.groupId != null
            ? cfg.dataDir.resolve(cfg.groupId)
            : cfg.dataDir;
        if (cfg.groupId != null) {
            Files.createDirectories(raftDataDir);
        }

        // Item 47 — fast startup recovery: if WAL would be very long to replay and
        // a peer has a much higher commitIndex, boot empty and let the leader push a snapshot.
        if (cfg.fastRecovery && !cfg.peerHttpAddresses.isEmpty()) {
            long peerCommitIndex = probePeerCommitIndex(cfg);
            long walEntryCount   = estimateWalEntryCount(raftDataDir.resolve("wal"));
            if (peerCommitIndex > 0 && walEntryCount > cfg.snapshotThreshold * 2L
                    && peerCommitIndex > walEntryCount + cfg.snapshotThreshold) {
                log.info("fast recovery: WAL has ~%d entries but peer commitIndex=%d; "
                    + "booting empty to receive snapshot", walEntryCount, peerCommitIndex);
                quarantineDataDir(raftDataDir);
            }
        }

        // 2. State machine
        KvStateMachine sm = new KvStateMachine();

        // 3. Snapshot manager + WAL — restore SM from the newest VALID snapshot.
        //    A corrupt newest snapshot is quarantined and the previous generation
        //    used instead, so corruption cannot crash-loop the node.
        SnapshotManager snapManager = new SnapshotManager(raftDataDir.resolve("snapshots"));

        // Item 129 — S3-compatible snapshot archival.
        if (cfg.snapshotArchiveS3Endpoint != null && cfg.snapshotArchiveS3Bucket != null) {
            io.kronos.storage.snapshot.SnapshotArchiver archiver =
                new io.kronos.storage.snapshot.SnapshotArchiver(
                    cfg.snapshotArchiveS3Endpoint,
                    cfg.snapshotArchiveS3Region,
                    cfg.snapshotArchiveS3Bucket,
                    cfg.snapshotArchiveS3Prefix,
                    cfg.snapshotArchiveS3AccessKey,
                    cfg.snapshotArchiveS3SecretKey);
            snapManager.setArchiver(archiver);
            log.info("snapshot archival enabled: s3://%s/%s",
                cfg.snapshotArchiveS3Bucket, cfg.snapshotArchiveS3Prefix);
        }

        // Item 134 — at-rest encryption. Wire before loadLatestValidState so the
        // decryption key is available when reading any existing encrypted snapshot.
        if (cfg.encryptionKeyFile != null) {
            try {
                AtRestEncryption encryption = AtRestEncryption.fromFile(
                    java.nio.file.Path.of(cfg.encryptionKeyFile));
                snapManager.setEncryption(encryption);
                log.info("at-rest encryption enabled (key file: %s)", cfg.encryptionKeyFile);
            } catch (IOException e) {
                throw new IOException("failed to load encryption key file '"
                    + cfg.encryptionKeyFile + "': " + e.getMessage(), e);
            }
        }

        SnapshotManager.LoadedSnapshot loaded = snapManager.loadLatestValidState();

        WriteAheadLog wal = null;
        RaftLog raftLog;
        try {
            wal = new WriteAheadLog(raftDataDir.resolve("wal"));
            wal.setExecutor(walExecutor);
            if (cfg.asyncWrites) {
                wal.setAsyncWrites(true);
                log.info("durability mode: quorum-memory (WAL fsync disabled)");
            }
            // Item 134 — wire WAL encryption using the same key as the snapshot manager.
            if (cfg.encryptionKeyFile != null) {
                AtRestEncryption walEncryption = AtRestEncryption.fromFile(
                    java.nio.file.Path.of(cfg.encryptionKeyFile));
                wal.setEncryption(walEncryption);
            }
            if (loaded != null) {
                SnapshotMetadata latestSnap = loaded.meta();
                sm.installSnapshot(loaded.state());
                sm.onSnapshotInstalled(latestSnap.lastIncludedIndex().value());
                LogEntry snapBase = new LogEntry(
                    latestSnap.lastIncludedTerm(),
                    latestSnap.lastIncludedIndex(),
                    new byte[0]);
                raftLog = new PersistentRaftLog(wal, snapBase);
                log.info("restored snapshot at index %d", latestSnap.lastIncludedIndex().value());
            } else {
                raftLog = new PersistentRaftLog(wal);
            }
        } catch (RuntimeException ex) {
            // WAL gap, CRC corruption, or other unrecoverable storage inconsistency.
            // Close the partially-opened WAL before quarantining (Windows holds file
            // locks that prevent directory renames with open channels).
            if (wal != null) {
                try { wal.close(); } catch (IOException closeEx) { /* best effort */ }
            }
            log.warn("storage inconsistency during recovery — quarantining data dir and "
                + "booting empty to rejoin cluster via snapshot: %s", ex.getMessage());
            quarantineDataDir(raftDataDir);
            wal = new WriteAheadLog(raftDataDir.resolve("wal"));
            wal.setExecutor(walExecutor);
            // Item 134: re-apply encryption to the fresh WAL after quarantine.
            if (cfg.encryptionKeyFile != null) {
                try {
                    wal.setEncryption(AtRestEncryption.fromFile(
                        java.nio.file.Path.of(cfg.encryptionKeyFile)));
                } catch (IOException encEx) {
                    log.warn("failed to re-apply encryption to fresh WAL after quarantine: %s",
                        encEx.getMessage());
                }
            }
            sm = new KvStateMachine();
            raftLog = new PersistentRaftLog(wal);
            loaded = null; // no snapshot in the fresh dir
        }

        // 4. Network layer
        RpcDispatcher rpcDispatcher = new RpcDispatcher(raftThread);
        NioServer nioServer = new NioServer(cfg.bindHost, cfg.raftPort, rpcDispatcher::dispatch);
        rpcDispatcher.setWriter(nioServer::enqueueWrite);
        // Item 27: configure cluster secret for Raft peer authentication.
        if (cfg.clusterSecret != null) {
            nioServer.setClusterSecret(cfg.clusterSecret);
        }

        // Item 163 (wired) — Raft peer TLS with hot rotation. Must be installed on
        // nioServer BEFORE the selector thread starts (below, step 8) and on every
        // RpcChannel BEFORE connect() is called (step 9) — otherwise an inbound
        // connection accepted (or outbound connection initiated) in the window
        // before this ran would silently be plaintext.
        io.kronos.network.tls.TlsContextProvider tlsProvider = null;
        if (cfg.raftTlsEnabled && cfg.raftTlsKeystorePath != null) {
            try {
                tlsProvider = new io.kronos.network.tls.TlsContextProvider(
                    cfg.raftTlsKeystorePath, cfg.raftTlsKeystorePassword,
                    cfg.raftTlsTruststorePath, cfg.raftTlsReloadIntervalSeconds);
                nioServer.setTlsContextProvider(tlsProvider);
                log.info("Raft TLS hot-reload provider installed (keystore=%s, mutualTls=%s, reload=%ds)",
                    cfg.raftTlsKeystorePath, tlsProvider.isMutualTls(), cfg.raftTlsReloadIntervalSeconds);
            } catch (Exception e) {
                throw new IOException("failed to initialize Raft TLS: " + e.getMessage(), e);
            }
        }
        final io.kronos.network.tls.TlsContextProvider tlsProviderRef = tlsProvider;

        // 5. Outbound RPC channels (one per peer)
        Map<NodeId, RpcChannel> rpcChannels = new HashMap<>();
        for (PeerConfig peer : cfg.peers) {
            RpcChannel ch = new RpcChannel(peer.nodeId(), peer.host(), peer.raftPort(), nioServer,
                raftThread, cfg.rpcTimeoutMs);
            if (cfg.clusterSecret != null) {
                ch.setClusterSecret(cfg.clusterSecret);
            }
            if (tlsProviderRef != null) {
                ch.setTlsContextProvider(tlsProviderRef);
            }
            rpcChannels.put(peer.nodeId(), ch);
        }
        // Item 39 — outbound RPC channels for learner (non-voting) nodes
        for (PeerConfig lc : cfg.learnerPeers) {
            RpcChannel ch = new RpcChannel(lc.nodeId(), lc.host(), lc.raftPort(), nioServer,
                raftThread, cfg.rpcTimeoutMs);
            if (cfg.clusterSecret != null) {
                ch.setClusterSecret(cfg.clusterSecret);
            }
            if (tlsProviderRef != null) {
                ch.setTlsContextProvider(tlsProviderRef);
            }
            rpcChannels.put(lc.nodeId(), ch);
        }

        // 6. RaftNode
        List<NodeId> peerIds = cfg.peers.stream()
            .map(PeerConfig::nodeId)
            .toList();

        RaftNode raftNode = new RaftNode(
            cfg.nodeId, peerIds, rpcChannels, rpcDispatcher,
            raftLog, raftDataDir,
            cfg.electionTimeoutMinMs, cfg.electionTimeoutMaxMs,
            cfg.heartbeatIntervalMs,
            raftThread,
            sm, snapManager, cfg.snapshotThreshold, cfg.snapshotThresholdBytes);
        raftNode.setSnapshotThrottleBytesPerSec(cfg.snapshotMaxBytesPerSec);
        // Item 42 — leader lease: when configured, the leader can serve linearizable reads
        // without a ReadIndex round-trip while the lease window is valid.
        if (cfg.leaderLeaseDurationMs > 0) {
            raftNode.setLeaderLeaseDurationMs(cfg.leaderLeaseDurationMs);
            log.info("leader lease reads enabled: %d ms window", cfg.leaderLeaseDurationMs);
        }
        if (cfg.clusterSecret != null) {
            raftNode.setClusterSecret(cfg.clusterSecret);
        }
        // Item 39 — register learner IDs with RaftNode so they receive replication
        // but are excluded from quorum and cannot initiate elections.
        if (!cfg.learnerPeers.isEmpty()) {
            List<NodeId> learnerNodeIds = cfg.learnerPeers.stream()
                .map(PeerConfig::nodeId)
                .toList();
            raftNode.setLearnerIds(learnerNodeIds);
        }
        // Item 32 — factory so RaftNode can create outbound channels for dynamically added peers.
        final NioServer nioServerRef = nioServer;
        final long rpcTimeoutMs = cfg.rpcTimeoutMs;
        final String clusterSecret = cfg.clusterSecret;
        PeerChannelFactory factory = (nodeId, host, raftPort) -> {
            RpcChannel ch = new RpcChannel(nodeId, host, raftPort, nioServerRef,
                raftThread, rpcTimeoutMs);
            if (clusterSecret != null) {
                ch.setClusterSecret(clusterSecret);
            }
            if (tlsProviderRef != null) {
                ch.setTlsContextProvider(tlsProviderRef);
            }
            return ch;
        };
        raftNode.setPeerChannelFactory(factory);
        if (cfg.witnessMode) {
            raftNode.setWitnessMode(true);
            log.info("witness mode enabled: node %s will not apply state-machine commands",
                cfg.nodeId.value());
        }
        // Item 41 — flexible Paxos write-quorum override.
        if (cfg.quorumWriteSize > 0) {
            raftNode.setFlexibleQuorum(cfg.quorumWriteSize);
            log.info("flexible quorum enabled: write quorum size = %d", cfg.quorumWriteSize);
        }

        // 6b. Audit logger (item 81)
        AuditLogger.init(cfg.dataDir, cfg.nodeId.value());

        // 7. Register RPC handlers and arm the election timer BEFORE the NIO
        //    selector starts, so no incoming frame can arrive before handlers exist.
        raftNode.start();

        // 8. Start NIO selector loop in its own thread
        Thread nioThread = new Thread(nioServer, "nio-" + cfg.nodeId.value());
        nioThread.setDaemon(false);
        nioThread.start();

        // 9. Connect outbound channels (async — they retry on failure)
        for (RpcChannel ch : rpcChannels.values()) {
            ch.connect();
        }

        // 10. HTTP API. When debug is enabled, expose a kill action that tears
        //     down Raft + network + HTTP so the rest of the cluster re-elects.
        //     The holder lets the kill action reference the server that owns it.
        HttpApiServer[] httpHolder = new HttpApiServer[1];
        io.kronos.server.binary.BinaryProtocolServer[] binaryHolder = new io.kronos.server.binary.BinaryProtocolServer[1];
        Runnable killAction = () -> {
            log.warn("debug kill requested for node %s", cfg.nodeId.value());
            raftNode.stop();
            nioServer.stop();
            httpHolder[0].stop();
            if (binaryHolder[0] != null) {
                binaryHolder[0].stop();
            }
            // The WAL executor is a NON-daemon thread; if it is left running the JVM
            // never exits, so docker's `restart: unless-stopped` never revives the node
            // and the cluster stays a member short. Shut it down (crash simulation —
            // no need to drain) so all non-daemon threads terminate and the process exits.
            walExecutor.shutdownNow();
        };
        HttpApiServer httpApi = new HttpApiServer(
            raftNode, sm, cfg.peers, cfg.peerHttpAddresses,
            cfg.bindHost, cfg.httpPort,
            cfg.debugEnabled, killAction,
            cfg.httpThreads, cfg.authToken, cfg.corsAllowedOrigin, cfg.maxPendingWrites,
            nioServer, cfg.loopbackReadonlyExempt,
            cfg.authTokenList());
        httpHolder[0] = httpApi;
        // Item 135 — seal mode: install the manager before starting so the first
        // request (even during the start() call) is subject to the seal check.
        if (cfg.sealMode) {
            SealManager sealMgr = new SealManager(true, cfg.unsealToken);
            httpApi.setSealManager(sealMgr);
            log.info("node %s started in SEALED mode — POST /admin/unseal to begin serving",
                cfg.nodeId.value());
        }
        // Item 159 — prefix-scoped RBAC
        if (cfg.rbacEnabled) {
            io.kronos.server.auth.RbacManager rbacMgr = new io.kronos.server.auth.RbacManager(sm);
            httpApi.setRbacManager(rbacMgr);
            log.info("RBAC enabled for node %s", cfg.nodeId.value());
        }
        // Item 160 — token lifecycle manager: only activate when some static auth is
        // already configured so that auth-free clusters are not accidentally locked out.
        if (cfg.authToken != null || !cfg.authTokenList().isEmpty()) {
            io.kronos.server.auth.TokenManager tokenMgr =
                new io.kronos.server.auth.TokenManager(sm, raftNode);
            httpApi.setTokenManager(tokenMgr);
        }
        // Item 161 — OIDC/JWT integration
        if (cfg.oidcEnabled && cfg.oidcJwksUrl != null) {
            try {
                io.kronos.server.auth.JwtVerifier jv = new io.kronos.server.auth.JwtVerifier(
                    cfg.oidcJwksUrl, cfg.oidcIssuerUrl, cfg.oidcAudience, cfg.oidcRoleClaim);
                httpApi.setJwtVerifier(jv);
                log.info("OIDC/JWT verification enabled, issuer=%s", cfg.oidcIssuerUrl);
            } catch (Exception e) {
                log.warn("OIDC/JWT setup failed: %s", e.getMessage());
            }
        }
        // Item 162 — mTLS
        if (cfg.httpsMtlsEnabled) {
            httpApi.setMtlsEnabled(true);
            log.info("mTLS client identity enabled for node %s", cfg.nodeId.value());
        }
        // Item 163 (wired) — Raft peer TLS is installed earlier (step 4, above the
        // outbound RPC channel loop) so nioServer and every RpcChannel have it
        // before accepting/initiating any connection.
        // Item 45/118/119 (multi-raft, wired) — when shard.count > 1, this process
        // hosts exactly one shard's Raft group (raftNode/sm above, already bootstrapped
        // as a normal single-Raft-group node). The MultiRaftCoordinator + ShardRouter
        // let the HTTP layer recognize which requests belong to this node's shard
        // (served locally, unchanged) versus a different shard (307-redirected to one
        // of that shard's configured addresses). See ShardedKeysHandler.
        if (cfg.shardCount > 1) {
            io.kronos.server.sharding.ShardRouter router = new io.kronos.server.sharding.ShardRouter();
            router.configureHashSharding(cfg.shardCount);
            io.kronos.server.sharding.MultiRaftCoordinator coordinator =
                new io.kronos.server.sharding.MultiRaftCoordinator(cfg.nodeId, router);
            coordinator.registerShard(cfg.shardId, raftNode, sm);
            httpApi.enableMultiRaft(coordinator, cfg.shardAddresses);
            log.info("multi-raft enabled: node %s serves shard %d/%d",
                cfg.nodeId.value(), cfg.shardId, cfg.shardCount);
        }

        httpApi.start();

        io.kronos.server.binary.BinaryProtocolServer binaryServer = new io.kronos.server.binary.BinaryProtocolServer(
            cfg.bindHost, cfg.raftPort + 10, raftNode, sm
        );
        binaryServer.start();
        binaryHolder[0] = binaryServer;

        log.info("node %s ready  http=:%d binary=:%d", cfg.nodeId.value(), cfg.httpPort, cfg.raftPort + 10);

        // Notify embedded callers (item 86). stopper tears down everything cleanly.
        final KvStateMachine smFinal   = sm;
        final RaftNode       raftFinal = raftNode;
        Runnable stopAction = () -> {
            binaryServer.stop();
            httpApi.stop();
            raftFinal.stop();
            nioServer.stop();
        };
        onStarted(raftFinal, smFinal, stopAction);

        // 10a. Config hot-reload (item 77) — watch the config file for changes and
        //      apply runtime-safe settings without restarting the node.  Only started
        //      when a config file path is available via system property kronos.config.
        startConfigHotReload(raftNode);

        // 10b-extra. Item 71 — Webhook delivery daemon
        new WebhookDelivery(raftNode, sm).start();

        // 10b-extra. Item 173 — Clock skew monitor
        startClockMonitor(cfg, raftNode);

        // 10b-extra. Item 143 — Ephemeral key expiry task
        final KvStateMachine smEph = sm;
        raftThread.scheduleAtFixedRate(() -> {
            try {
                if (raftNode.role() == RaftRole.LEADER) {
                    List<String> sessionIds = smEph.keys("sys/sessions/", null, 1000);
                    for (String sid : sessionIds) {
                        byte[] val = smEph.get(sid);
                        if (val == null) {
                            String sessionId = sid.substring("sys/sessions/".length());
                            Set<String> bound = smEph.getSessionKeys(sessionId);
                            if (bound != null && !bound.isEmpty()) {
                                List<io.kronos.server.kv.CommandEncoder.BatchOp> ops =
                                    new ArrayList<>();
                                for (String k : bound) {
                                    ops.add(io.kronos.server.kv.CommandEncoder.BatchOp.delete(k));
                                }
                                try {
                                    raftNode.appendCommand(
                                        io.kronos.server.kv.CommandEncoder.encodeBatch(ops));
                                    smEph.removeSession(sessionId);
                                } catch (Exception e) {
                                    break;
                                }
                            }
                        }
                    }
                }
            } catch (Exception e) {
                log.warn("ephemeral key expiry task error: %s", e.getMessage());
            }
        }, 5, 5, TimeUnit.SECONDS);

        // 10b. Item 136 — TTL expiry task. Only the leader proposes DELETEs so
        //      followers don't double-delete; the delete is replicated normally.
        final KvStateMachine smRef = sm;
        raftThread.scheduleAtFixedRate(() -> {
            try {
                if (raftNode.role() == RaftRole.LEADER) {
                    List<String> expired = smRef.expiredKeys(System.currentTimeMillis());
                    int count = 0;
                    for (String key : expired) {
                        if (count >= 100) {
                            break; // cap per second to avoid thundering herd
                        }
                        try {
                            raftNode.appendCommand(io.kronos.server.kv.CommandEncoder.encodeDelete(key));
                            count++;
                        } catch (Exception e) {
                            // NotLeaderException or similar — stop proposing
                            break;
                        }
                    }
                }
            } catch (Exception e) {
                log.warn("TTL expiry task error: %s", e.getMessage());
            }
        }, 1, 1, TimeUnit.SECONDS);

        // 10c. Item 144 — client session expiry task. Only the leader proposes
        //      SESSION_EXPIRE so followers never double-expire; expiry is replicated.
        raftThread.scheduleAtFixedRate(() -> {
            try {
                if (raftNode.role() == RaftRole.LEADER) {
                    List<String> expired = smRef.expiredSessions(System.currentTimeMillis());
                    int count = 0;
                    for (String sessionId : expired) {
                        if (count >= 100) {
                            break; // cap per invocation to avoid thundering herd
                        }
                        try {
                            raftNode.appendCommand(
                                io.kronos.server.kv.CommandEncoder.encodeSessionExpire(sessionId));
                            count++;
                        } catch (Exception e) {
                            // NotLeaderException or similar — stop proposing
                            break;
                        }
                    }
                }
            } catch (Exception e) {
                log.warn("session expiry task error: %s", e.getMessage());
            }
        }, 5, 5, TimeUnit.SECONDS);

        // 10d. Item 170 — scheduled snapshots
        long snapshotIntervalMs = readLongEnv("kronos.snapshot.interval.ms",
            "KRONOS_SNAPSHOT_INTERVAL_MS", 0L);
        if (snapshotIntervalMs > 0) {
            final long intervalMs = snapshotIntervalMs;
            Thread snapshotScheduler = new Thread(() -> {
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        Thread.sleep(intervalMs);
                        raftNode.triggerSnapshot();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    } catch (Exception e) {
                        log.warn("scheduled snapshot error: %s", e.getMessage());
                    }
                }
            }, "snapshot-scheduler-" + cfg.nodeId.value());
            snapshotScheduler.setDaemon(true);
            snapshotScheduler.start();
        }

        // 10d. Item 125 — background integrity scrubber
        Runnable scrubTask = () -> {
            AdminHandler.setScrubRunning();
            boolean hadErrors = false;
            Path walDir      = cfg.dataDir.resolve("wal");
            Path snapDir     = cfg.dataDir.resolve("snapshots");
            // Scrub WAL segments
            try (DirectoryStream<Path> ds = Files.newDirectoryStream(walDir, "*.wal")) {
                List<Path> segs = new ArrayList<>();
                for (Path p : ds) segs.add(p);
                segs.sort(java.util.Comparator.naturalOrder());
                for (Path seg : segs) {
                    if (scrubWalSegment(seg)) {
                        hadErrors = true;
                    }
                }
            } catch (IOException e) {
                log.warn("integrity scrubber WAL scan error: %s", e.getMessage());
            }
            // Scrub snapshot files
            try (DirectoryStream<Path> ds = Files.newDirectoryStream(snapDir, "*.snap")) {
                for (Path snap : ds) {
                    if (scrubSnapshot(snap)) {
                        hadErrors = true;
                    }
                }
            } catch (IOException e) {
                log.warn("integrity scrubber snapshot scan error: %s", e.getMessage());
            }
            AdminHandler.recordScrubResult(hadErrors);
        };
        AdminHandler.setScrubTrigger(scrubTask);
        // Schedule periodic scrub every hour
        Thread scrubThread = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    Thread.sleep(3_600_000L); // 1 hour
                    scrubTask.run();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    log.warn("integrity scrubber error: %s", e.getMessage());
                }
            }
        }, "integrity-scrubber-" + cfg.nodeId.value());
        scrubThread.setDaemon(true);
        scrubThread.start();

        // Capture final references for the shutdown hook (wal may have been
        // reassigned in the quarantine catch block above).
        final WriteAheadLog walRef = wal;

        // 11. Shutdown hook. Stop HTTP FIRST (drain in-flight client requests while
        //     raft can still commit them), then raft, then NIO, then the WAL —
        //     the reverse order would leave accepted requests doomed to time out.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("shutting down node %s", cfg.nodeId.value());
            httpApi.stop();
            raftNode.stop();
            nioServer.stop();
            // Drain the WAL executor before closing so in-flight fsyncs are not torn.
            walExecutor.shutdown();
            try {
                if (!walExecutor.awaitTermination(2, TimeUnit.SECONDS)) {
                    walExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                walExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }
            try { walRef.close(); } catch (IOException ex) { log.warn("WAL close error: %s", ex.getMessage()); }
        }, "shutdown-" + cfg.nodeId.value()));
    }

    /**
     * Item 47 — probes the first reachable peer HTTP address and returns its
     * {@code commitIndex}. Uses 3-second timeouts so the probe does not stall startup.
     * Returns 0 if no peer responds or the field cannot be parsed.
     */
    private static long probePeerCommitIndex(KronosConfig cfg) {
        java.net.http.HttpClient hc = java.net.http.HttpClient.newBuilder()
            .connectTimeout(java.time.Duration.ofSeconds(3))
            .build();
        for (String addr : cfg.peerHttpAddresses.values()) {
            String base = addr.startsWith("http") ? addr : "http://" + addr;
            try {
                java.net.http.HttpRequest req = java.net.http.HttpRequest.newBuilder()
                    .uri(java.net.URI.create(base + "/cluster"))
                    .timeout(java.time.Duration.ofSeconds(3))
                    .GET()
                    .build();
                java.net.http.HttpResponse<String> resp = hc.send(req,
                    java.net.http.HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() == 200) {
                    String body = resp.body();
                    int idx = body.indexOf("\"commitIndex\":");
                    if (idx >= 0) {
                        int start = idx + "\"commitIndex\":".length();
                        while (start < body.length() && body.charAt(start) == ' ') {
                            start++;
                        }
                        int end = start;
                        while (end < body.length() && Character.isDigit(body.charAt(end))) {
                            end++;
                        }
                        if (end > start) {
                            return Long.parseLong(body.substring(start, end));
                        }
                    }
                }
            } catch (Exception e) {
                log.warn("fast recovery probe: peer %s unreachable: %s", addr, e.getMessage());
            }
        }
        return 0L;
    }

    /**
     * Item 47 — estimates WAL entry count by dividing total segment bytes by a
     * conservative average record size (100 bytes). Returns 0 if the directory
     * does not exist or cannot be listed.
     */
    private static long estimateWalEntryCount(Path walDir) {
        if (!Files.exists(walDir)) {
            return 0L;
        }
        long totalBytes = 0L;
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(walDir, "*.wal")) {
            for (Path seg : ds) {
                try {
                    totalBytes += Files.size(seg);
                } catch (IOException e) {
                    // best-effort
                }
            }
        } catch (IOException e) {
            return 0L;
        }
        return totalBytes / 100L;
    }

    /** Reads a long from a system property or env var, returning a default if absent. */
    private static long readLongEnv(String prop, String env, long def) {
        String v = System.getProperty(prop);
        if (v == null || v.isBlank()) {
            v = System.getenv(env);
        }
        if (v == null || v.isBlank()) {
            return def;
        }
        try {
            return Long.parseLong(v.trim());
        } catch (NumberFormatException e) {
            return def;
        }
    }

    /**
     * Item 125 — Scrubs a single WAL segment file, verifying each record's CRC.
     * Returns true if any error was found.
     */
    private boolean scrubWalSegment(Path seg) {
        boolean hadErrors = false;
        try {
            byte[] bytes = Files.readAllBytes(seg);
            if (bytes.length < 32) {
                return false; // too short to have records
            }
            // Validate magic (first 8 bytes)
            long magic = java.nio.ByteBuffer.wrap(bytes, 0, 8).getLong();
            if (magic != 0x4B524F4E4F530000L) {
                log.warn("WAL segment %s has invalid magic %x", seg.getFileName(), magic);
                AdminHandler.incrementScrubErrors();
                return true;
            }
            int pos = 32; // skip header
            while (pos + 24 <= bytes.length) {
                int recLen = java.nio.ByteBuffer.wrap(bytes, pos, 4).getInt();
                if (recLen <= 0 || pos + recLen > bytes.length) {
                    break; // torn tail
                }
                // Record: [4 recLen][8 term][8 index][4 pLen][payload][4 CRC]
                if (recLen < 25) {
                    break;
                }
                int pLen = java.nio.ByteBuffer.wrap(bytes, pos + 20, 4).getInt();
                if (pLen < 0 || pos + 24 + pLen + 4 > bytes.length) {
                    break;
                }
                // Compute CRC32 over term+index+payload (20 + pLen bytes)
                CRC32 crc = new CRC32();
                crc.update(bytes, pos + 4, 16 + pLen); // term(8)+index(8)+payload
                long computed = crc.getValue();
                long stored = java.nio.ByteBuffer.wrap(bytes, pos + 24 + pLen, 4).getInt() & 0xFFFFFFFFL;
                if (computed != stored) {
                    log.warn("WAL segment %s CRC mismatch at offset %d (computed=%x stored=%x)",
                        seg.getFileName(), pos, computed, stored);
                    AdminHandler.incrementScrubErrors();
                    hadErrors = true;
                }
                pos += recLen;
            }
        } catch (IOException e) {
            log.warn("WAL segment %s scrub error: %s", seg.getFileName(), e.getMessage());
            AdminHandler.incrementScrubErrors();
            hadErrors = true;
        }
        return hadErrors;
    }

    /**
     * Item 125 — Scrubs a snapshot file, verifying magic and CRC.
     * Returns true if any error was found.
     */
    private boolean scrubSnapshot(Path snap) {
        try {
            byte[] bytes = Files.readAllBytes(snap);
            if (bytes.length < 52) {
                return false;
            }
            // Header: 8B magic + 8B index + 8B term + 8B bodyLen + 8B createdAt + 8B reserved = 48B
            long magic = java.nio.ByteBuffer.wrap(bytes, 0, 8).getLong();
            if (magic != 0x534E415053484F54L) {
                log.warn("snapshot %s has invalid magic %x", snap.getFileName(), magic);
                AdminHandler.incrementScrubErrors();
                return true;
            }
            long bodyLen = java.nio.ByteBuffer.wrap(bytes, 24, 8).getLong();
            if (bodyLen < 0 || 48 + bodyLen + 4 > bytes.length) {
                log.warn("snapshot %s has invalid bodyLen %d", snap.getFileName(), bodyLen);
                AdminHandler.incrementScrubErrors();
                return true;
            }
            // CRC32 over header (48B) + body
            CRC32 crc = new CRC32();
            crc.update(bytes, 0, (int)(48 + bodyLen));
            long computed = crc.getValue();
            long stored = java.nio.ByteBuffer.wrap(bytes, (int)(48 + bodyLen), 4).getInt() & 0xFFFFFFFFL;
            if (computed != stored) {
                log.warn("snapshot %s CRC mismatch (computed=%x stored=%x)",
                    snap.getFileName(), computed, stored);
                AdminHandler.incrementScrubErrors();
                return true;
            }
        } catch (IOException e) {
            log.warn("snapshot %s scrub error: %s", snap.getFileName(), e.getMessage());
            AdminHandler.incrementScrubErrors();
            return true;
        }
        return false;
    }

    /**
     * Acquires an exclusive {@link FileLock} on {@code <dataDir>/LOCK} for the
     * lifetime of this process. A second Kronos process pointing at the same data
     * directory (systemd double-start, Docker restart racing a hung old instance)
     * is refused at startup with a clear error rather than silently interleaving
     * WAL writes and producing an inconsistent log.
     */
    @SuppressWarnings("resource") // intentionally held for process lifetime
    private void acquireDataDirLock() throws IOException {
        java.nio.file.Path dir = cfg.dataDir;
        java.nio.file.Files.createDirectories(dir);
        java.nio.file.Path lockFile = dir.resolve("LOCK");
        try {
            // Channel is intentionally never closed — JVM releases the lock on exit.
            @SuppressWarnings("unused")
            java.nio.channels.FileChannel lockCh =
                java.nio.channels.FileChannel.open(lockFile,
                    java.nio.file.StandardOpenOption.WRITE,
                    java.nio.file.StandardOpenOption.CREATE);
            FileLock lock = lockCh.tryLock();
            if (lock == null) {
                throw new IllegalStateException("data dir " + dir
                    + " is locked by another Kronos process — refusing to start");
            }
        } catch (OverlappingFileLockException e) {
            throw new IllegalStateException("data dir " + dir
                + " is locked by this JVM (already running?) — refusing to start", e);
        }
    }

    /**
     * Renames the current data directory to a timestamped quarantine directory
     * alongside it, then creates a fresh empty data directory at the original path.
     * The node will boot empty and rejoin the cluster via snapshot install from the
     * leader, recovering all committed data automatically.
     */
    private static void quarantineDataDir(Path dataDir) throws IOException {
        Path parent = dataDir.getParent();
        if (parent == null) {
            parent = Path.of(".");
        }
        String quarantineName = dataDir.getFileName() + ".quarantine." + System.currentTimeMillis();
        Path quarantine = parent.resolve(quarantineName);
        try {
            Files.move(dataDir, quarantine);
            log.warn("quarantined corrupt data dir to %s — booting empty", quarantine);
        } catch (IOException e) {
            // Rename failed (e.g. cross-device). Wipe the subdirs we own and start fresh.
            log.warn("could not rename data dir (quarantine failed: %s) — wiping wal and snapshots",
                e.getMessage());
            deleteTreeQuietly(dataDir.resolve("wal"));
            deleteTreeQuietly(dataDir.resolve("snapshots"));
            Files.deleteIfExists(dataDir.resolve("term.meta"));
            Files.deleteIfExists(dataDir.resolve("term.meta.tmp"));
        }
        Files.createDirectories(dataDir);
    }

    private static void deleteTreeQuietly(Path root) {
        if (!Files.exists(root)) {
            return;
        }
        try (var stream = Files.walk(root)) {
            stream.sorted(java.util.Comparator.reverseOrder())
                  .forEach(p -> { try { Files.delete(p); } catch (IOException ignored) { /* best effort */ } });
        } catch (IOException ignored) {
            // best-effort tree deletion
        }
    }

    /**
     * Item 91 — Cluster UUID. Generates a UUID on first boot, persists it to
     * {@code <dataDir>/cluster.uuid}, and logs it. Subsequent boots read and log
     * the same UUID so operators can verify all nodes belong to the same cluster.
     */
    private void ensureClusterUuid() throws IOException {
        java.nio.file.Path dir  = cfg.dataDir;
        java.nio.file.Files.createDirectories(dir);
        java.nio.file.Path file = dir.resolve("cluster.uuid");
        String uuid;
        if (java.nio.file.Files.exists(file)) {
            uuid = java.nio.file.Files.readString(file, java.nio.charset.StandardCharsets.UTF_8).trim();
        } else {
            uuid = UUID.randomUUID().toString();
            java.nio.file.Files.writeString(file, uuid, java.nio.charset.StandardCharsets.UTF_8);
        }
        log.info("cluster uuid %s", uuid);
    }

    /**
     * Item 77 — Config hot-reload. If the system property {@code kronos.config} names
     * a readable file, a daemon thread polls it every 30 seconds and applies any
     * runtime-safe changes: {@code snapshot.max.bytes.per.sec} via
     * {@link RaftNode#setSnapshotThrottleBytesPerSec}. Other settings require a
     * restart and are ignored silently (logged at DEBUG). The thread is a daemon so
     * it does not prevent JVM shutdown.
     */
    private void startConfigHotReload(RaftNode raftNode) {
        String configPath = System.getProperty("kronos.config");
        if (configPath == null || configPath.isEmpty()) {
            // Also try reading from env variable fallback
            configPath = System.getenv("KRONOS_CONFIG");
        }
        if (configPath == null || configPath.isEmpty()) {
            return; // no config file path available
        }
        java.nio.file.Path configFile = java.nio.file.Path.of(configPath);
        if (!java.nio.file.Files.isReadable(configFile)) {
            return;
        }
        java.nio.file.Path finalConfigFile = configFile;
        Thread hotReload = new Thread(() -> {
            FileTime lastSeen = null;
            try {
                lastSeen = java.nio.file.Files.getLastModifiedTime(finalConfigFile);
            } catch (IOException e) {
                log.warn("config hot-reload: cannot read mtime of %s — disabled", finalConfigFile);
                return;
            }
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    Thread.sleep(30_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                try {
                    FileTime current = java.nio.file.Files.getLastModifiedTime(finalConfigFile);
                    if (!current.equals(lastSeen)) {
                        lastSeen = current;
                        log.info("config file changed — reloading runtime-safe settings");
                        applyHotReloadedConfig(finalConfigFile, raftNode);
                    }
                } catch (IOException e) {
                    log.warn("config hot-reload: error reading %s: %s", finalConfigFile, e.getMessage());
                }
            }
        }, "config-reload-" + cfg.nodeId.value());
        hotReload.setDaemon(true);
        hotReload.start();
    }

    /**
     * Applies runtime-safe config changes from a re-read config file.
     * Currently: {@code snapshot.max.bytes.per.sec} — the only field exposed
     * via a setter on {@link RaftNode}.
     */
    private void applyHotReloadedConfig(java.nio.file.Path configFile, RaftNode raftNode) {
        try {
            KronosConfig newCfg = KronosConfig.fromFile(configFile);
            if (newCfg.snapshotMaxBytesPerSec != cfg.snapshotMaxBytesPerSec) {
                log.info("hot-reload: snapshotMaxBytesPerSec %d → %d",
                    cfg.snapshotMaxBytesPerSec, newCfg.snapshotMaxBytesPerSec);
                raftNode.setSnapshotThrottleBytesPerSec(newCfg.snapshotMaxBytesPerSec);
            }
        } catch (Exception e) {
            log.warn("config hot-reload: failed to parse config: %s", e.getMessage());
        }
    }

    /**
     * Item 173 — starts a daemon thread that polls each peer's /health endpoint
     * every 10 seconds to detect clock skew.
     */
    private static void startClockMonitor(KronosConfig cfg, RaftNode raftNode) {
        if (cfg.peerHttpAddresses.isEmpty()) {
            return;
        }
        java.net.http.HttpClient hc = java.net.http.HttpClient.newBuilder()
            .connectTimeout(java.time.Duration.ofSeconds(3))
            .build();
        long alarmMs = Long.getLong("kronos.clock.skew.alarm.ms", 5_000L);

        Thread t = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    Thread.sleep(10_000L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                for (Map.Entry<io.kronos.common.model.NodeId, String> entry
                        : cfg.peerHttpAddresses.entrySet()) {
                    String addr = entry.getValue();
                    String peerId = entry.getKey().value();
                    String baseUrl = addr.startsWith("http") ? addr : "http://" + addr;
                    try {
                        long before = System.currentTimeMillis();
                        java.net.http.HttpRequest req = java.net.http.HttpRequest.newBuilder()
                            .uri(java.net.URI.create(baseUrl + "/health"))
                            .timeout(java.time.Duration.ofSeconds(3))
                            .GET()
                            .build();
                        java.net.http.HttpResponse<Void> resp = hc.send(req,
                            java.net.http.HttpResponse.BodyHandlers.discarding());
                        long after = System.currentTimeMillis();
                        String serverTimeStr = resp.headers().firstValue("X-Server-Time").orElse(null);
                        if (serverTimeStr != null) {
                            long serverTime = Long.parseLong(serverTimeStr);
                            // approximate: midpoint of round-trip
                            long localMid = (before + after) / 2;
                            long offset   = serverTime - localMid;
                            io.kronos.server.http.ClockSkewState.recordOffset(peerId, offset);
                            if (Math.abs(offset) > alarmMs) {
                                log.warn("clock skew alarm: peer %s offset %dms exceeds %dms",
                                    peerId, offset, alarmMs);
                            }
                        }
                    } catch (Exception e) {
                        log.warn("clock monitor: peer %s error: %s", peerId, e.getMessage());
                    }
                }
            }
        }, "clock-monitor-" + cfg.nodeId.value());
        t.setDaemon(true);
        t.start();
    }

    /**
     * Item 79 — Cluster bootstrap discovery hint. Logs discovered peer info when
     * no static peers are configured but discovery hints are provided.
     */
    private static void tryDiscoveryHints(KronosConfig cfg) {
        if (!cfg.peers.isEmpty() || cfg.discoveryHints().isEmpty()) {
            return;
        }
        java.net.http.HttpClient hc = java.net.http.HttpClient.newBuilder()
            .connectTimeout(java.time.Duration.ofSeconds(3))
            .build();
        for (String hint : cfg.discoveryHints()) {
            try {
                java.net.http.HttpRequest req = java.net.http.HttpRequest.newBuilder()
                    .uri(java.net.URI.create("http://" + hint + "/cluster"))
                    .timeout(java.time.Duration.ofSeconds(3))
                    .GET()
                    .build();
                java.net.http.HttpResponse<String> resp = hc.send(req,
                    java.net.http.HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() == 200) {
                    log.info("discovery hint %s: cluster response: %s",
                        hint, resp.body().substring(0, Math.min(200, resp.body().length())));
                    break;
                }
            } catch (Exception e) {
                log.warn("discovery hint %s failed: %s", hint, e.getMessage());
            }
        }
    }

    /**
     * Persists this node's id in {@code <dataDir>/node.id} on first boot and refuses
     * to start when a later boot supplies a different id over the same data dir.
     */
    private void bindNodeIdentity() throws IOException {
        java.nio.file.Path dir = cfg.dataDir;
        java.nio.file.Files.createDirectories(dir);
        java.nio.file.Path idFile = dir.resolve("node.id");
        if (java.nio.file.Files.exists(idFile)) {
            String owner = java.nio.file.Files.readString(idFile,
                java.nio.charset.StandardCharsets.UTF_8).trim();
            if (!owner.equals(cfg.nodeId.value())) {
                throw new IllegalStateException("data dir " + dir + " belongs to node '"
                    + owner + "' but this node is configured as '" + cfg.nodeId.value()
                    + "' — refusing to adopt another node's vote history");
            }
        } else {
            java.nio.file.Files.writeString(idFile, cfg.nodeId.value(),
                java.nio.charset.StandardCharsets.UTF_8);
        }
    }
}
