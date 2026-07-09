package io.kronos.raft.core;

import io.kronos.common.log.KronosLogger;
import io.kronos.common.metrics.Counter;
import io.kronos.common.metrics.Histogram;
import io.kronos.common.metrics.MetricsRegistry;
import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;
import io.kronos.common.model.Term;
import io.kronos.common.util.HybridLogicalClock;
import io.kronos.network.codec.AppendEntriesCodec;
import io.kronos.network.codec.InstallSnapshotCodec;
import io.kronos.network.codec.RequestVoteCodec;
import io.kronos.network.codec.TimeoutNowCodec;
import io.kronos.network.rpc.message.TimeoutNowRequest;
import io.kronos.network.rpc.message.TimeoutNowResponse;
import io.kronos.network.protocol.Frame;
import io.kronos.network.protocol.MessageType;
import io.kronos.network.rpc.RpcChannel;
import io.kronos.network.rpc.RpcDispatcher;
import io.kronos.network.rpc.RpcHandler;
import io.kronos.network.rpc.message.AppendEntriesRequest;
import io.kronos.network.rpc.message.AppendEntriesResponse;
import io.kronos.network.rpc.message.InstallSnapshotRequest;
import io.kronos.network.rpc.message.InstallSnapshotResponse;
import io.kronos.network.rpc.message.RequestVoteRequest;
import io.kronos.network.rpc.message.RequestVoteResponse;
import io.kronos.raft.election.ElectionTimer;
import io.kronos.raft.election.FlexibleQuorumEvaluator;
import io.kronos.raft.election.MajorityQuorumEvaluator;
import io.kronos.raft.election.QuorumEvaluator;
import io.kronos.raft.election.VoteTracker;
import io.kronos.raft.log.RaftLog;
import io.kronos.raft.membership.ConfigChangeCommand;
import io.kronos.raft.membership.JointConsensusConfigChange;
import io.kronos.raft.membership.PeerChannelFactory;
import io.kronos.storage.snapshot.SnapshotManager;
import io.kronos.storage.snapshot.SnapshotMetadata;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.*;
import java.util.concurrent.*;

import static io.kronos.raft.core.RaftRole.*;
import static java.nio.file.StandardOpenOption.*;

/**
 * Core Raft state machine. All mutable state is owned by this class and
 * MUST only be read or written from the single raft thread passed at
 * construction. The only exceptions are the volatile accessors used by tests
 * and monitoring — those are safe to read from any thread.
 */
public final class RaftNode {

    private static final KronosLogger log = KronosLogger.forClass(RaftNode.class);

    private static final int MAX_BATCH_SIZE = 100;

    /** Per-entry on-wire overhead in an AppendEntries body: term(8)+index(8)+payloadLen(4). */
    private static final int ENTRY_HEADER_BYTES = 20;

    /**
     * Cap on the cumulative size of one AppendEntries batch. Kept well below the
     * network frame limit (64 MiB) so the encoded request always fits; without a byte
     * budget a batch of large entries would overflow the frame and replication to that
     * follower would fail every round, stalling commits. A single entry that alone
     * exceeds this budget is still sent on its own (it fits within the frame limit).
     */
    private static final long MAX_BATCH_BYTES = 8L * 1024 * 1024;

    /**
     * Conservative upper bound on AppendEntries framing overhead (header fields +
     * per-entry term/index/pLen fields, not counting the payload itself).
     * term(8)+leaderId(2+64)+prevLogIndex(8)+prevLogTerm(8)+count(4)+leaderCommit(8)
     * + entry header(20) = 122 bytes; 512 gives headroom for long node IDs.
     */
    private static final int APPEND_ENTRIES_OVERHEAD = 512;

    /** Snapshot streaming chunk size — keeps each InstallSnapshot frame small. */
    private static final int SNAPSHOT_CHUNK_BYTES = 256 * 1024;

    /** Per-RPC timeout for snapshot chunks — larger than the default since a chunk
     *  is far bigger than a heartbeat and must not abort-and-restart under load. */
    private static final long SNAPSHOT_RPC_TIMEOUT_MS = 5_000;

    /** How long a linearizable-read leadership confirmation waits for a quorum of acks. */
    private static final long READ_CONFIRM_TIMEOUT_MS = 1000;

    /** Maximum concurrent pending read confirmations. Beyond this the leader sheds load
     *  with a NotLeaderException rather than accumulating unbounded state on the raft thread
     *  or spending O(reads × acks) in checkReadConfirmations per replication response. */
    private static final int MAX_PENDING_READS = 512;

    /** How long an uncommitted client write may stay pending before its future is
     *  failed. Without an expiry, a write whose HTTP caller has long since timed out
     *  keeps its future (and start-time entry) in pendingCommits until either commit
     *  or leadership loss — under a persistent minority partition, forever. */
    private static final long PENDING_COMMIT_TTL_NANOS = TimeUnit.SECONDS.toNanos(30);

    /**
     * Maximum entries applied in a single {@link #applyCommitted} invocation.
     * After a snapshot install or a leader catching up a lagging follower, the
     * commit index may jump by thousands in one step; without a cap the raft thread
     * stalls on apply for the entire duration, blocking heartbeats and RPCs.
     * If entries remain after the cap, {@link #applyCommitted} re-submits itself
     * so the raft thread can service other tasks between batches.
     */
    private static final int MAX_APPLY_BATCH = 256;

    /** Magic prefix of term.meta so corruption/foreign files are detected, not decoded. */
    private static final long TERM_META_MAGIC = 0x4B524F4E5445524DL; // "KRONTERM"

    /** Commit-latency histogram buckets, milliseconds. */
    /**
     * Magic int written at the start of a membership-wrapped snapshot envelope (Issue 245).
     * Distinguishes a wrapped snapshot (includes voter set) from a legacy bare SM snapshot.
     */
    private static final int RAFT_SNAP_MAGIC = 0x52414654; // "RAFT"

    private static final double[] COMMIT_LATENCY_BUCKETS_MS =
        {1, 5, 10, 25, 50, 100, 250, 500, 1000};

    private static final String METRIC_TAG_NODE = "node";

    // Persistent state — written to disk before responding to any RPC
    private volatile Term   currentTerm = Term.ZERO;
    private volatile NodeId votedFor    = null;

    // Last term/votedFor/commitIndex successfully written to term.meta. Persist is
    // skipped when the new state equals the persisted state — avoids redundant
    // fsyncs during election churn (e.g. a flood of rising-term RequestVotes).
    private Term     persistedTerm        = null; // null → not yet persisted (first boot)
    private NodeId   persistedVotedFor    = null;
    private LogIndex persistedCommitIndex = LogIndex.ZERO;

    /** How many entries must be applied before we persist commitIndex to term.meta. */
    private static final int COMMIT_INDEX_PERSIST_INTERVAL = 500;
    /** Running count of applied entries since last persist; selector-thread only. */
    private int applyCount = 0;

    // Volatile Raft state
    private volatile RaftRole role          = FOLLOWER;
    private volatile NodeId   currentLeader = null;
    private volatile LogIndex commitIndex   = LogIndex.ZERO;
    private volatile LogIndex lastApplied   = LogIndex.ZERO;

    // Leader-only state, reset on every election win.
    // ConcurrentHashMap so the HTTP thread can read snapshots safely.
    private final ConcurrentMap<NodeId, LogIndex> nextIndex  = new ConcurrentHashMap<>();
    private final ConcurrentMap<NodeId, LogIndex> matchIndex = new ConcurrentHashMap<>();
    // Issue 248 — per-follower send cursor, distinct from nextIndex/matchIndex.
    // nextIndex is the ack-confirmed "first entry the follower still needs" — updated
    // only on explicit success or failure responses. sendCursor is the optimistic
    // "next index we will send" and may be ahead of nextIndex when pipelining is in
    // flight. Decoupling them prevents a failed-batch back-up from corrupting the send
    // position relative to in-flight batches. Raft-thread only.
    private final Map<NodeId, LogIndex> sendCursor = new HashMap<>();
    // Last time we heard from each peer (epoch ms). Updated on every successful replication.
    // Wall-clock — for monitoring display only; never used for correctness decisions.
    private final ConcurrentMap<NodeId, Long> peerLastSeen = new ConcurrentHashMap<>();
    // Monotonic (System.nanoTime) bookkeeping per peer, raft-thread only. Correctness
    // decisions (ReadIndex freshness, CheckQuorum) use these, never wall-clock, so an
    // NTP step can neither fake a fresh ack nor expire a real one.
    // peerAckedSendNanos: the SEND time of the newest request this peer has acked —
    // a read registered before that send time is proven linearizable by the ack.
    private final Map<NodeId, Long> peerAckedSendNanos = new HashMap<>();
    // peerAckArrivalNanos: when the newest ack ARRIVED — used by CheckQuorum.
    private final Map<NodeId, Long> peerAckArrivalNanos = new HashMap<>();
    /** Item 117 — per-peer RTT samples in nanoseconds (raft-thread only, last 20 acks). */
    private final Map<NodeId, ArrayDeque<Long>> peerRttSamplesNs = new HashMap<>();
    /** Item 117 — the auto-tuned election floor in ms; 0 = use the configured floor. Volatile for metrics read. */
    private volatile int autotunedElectionMinMs = 0;
    /** Item 117 — P95 RTT across all peers in milliseconds, for the metric. */
    private volatile double p95RttMs = 0.0;
    // When this node last won an election (nanos) — CheckQuorum grace period anchor.
    private long leaderSinceNanos;
    // Monotonic time of the last leader heartbeat / AppendEntries we recognised.
    // Used for leader-stickiness: refuse to vote if a healthy leader contacted us recently.
    private long lastLeaderContactNanos;
    // Monotonically increasing id of the current PreVote round (item 7). Pre-vote
    // responses carry the round they belong to so a slow response from a superseded
    // round cannot trigger a real election. Raft-thread only.
    private long preVoteRound;
    // Peers currently receiving a chunked snapshot — normal AppendEntries is paused for them.
    // Raft-thread only.
    private final Set<NodeId> snapshotInFlight = new HashSet<>();

    // Item 43 — priority-based election delay.
    // Followers with a higher election priority than an incoming candidate briefly delay
    // their vote grant so a higher-priority node has time to start its own election and
    // win the tie. The delay is (ourPriority - candidatePriority) * PRIORITY_DELAY_PER_UNIT_MS,
    // clamped to [0, PRIORITY_DELAY_MAX_MS]. If during the delay our own election timer
    // fires we start our own election and the scheduled grant becomes a no-op.
    // Raft-thread only.
    private static final long PRIORITY_DELAY_PER_UNIT_MS = 20L;
    private static final long PRIORITY_DELAY_MAX_MS      = 100L;
    /** This node's own election priority (0 = no preference). */
    private int myElectionPriority;
    /** Known peer priorities by node id. Missing entries default to 0. */
    private final Map<NodeId, Integer> peerElectionPriorities = new HashMap<>();
    // Peers with an AppendEntries RPC in flight. Prevents the heartbeat loop from
    // sending duplicate identical batches every 50 ms while waiting for a response:
    // with a 500 ms RPC timeout a single batch can be duplicated 10× — 10× bandwidth
    // and CPU waste, plus unbounded queue growth on a slow follower's write queue.
    private final Set<NodeId> appendInFlight = new HashSet<>();
    /** Item 113 — per-follower AIMD replication window (entry count).
     * Grows +1 per successful AppendEntries ack, halves on timeout or rejection. Floor 1.
     * ConcurrentHashMap so HTTP monitoring threads can read it safely. */
    private final ConcurrentHashMap<NodeId, Integer> peerWindow = new ConcurrentHashMap<>();

    // Pending client writes — keyed by (term, index): the term validates the commit
    // belongs to the same leadership term as the append, preventing a future that was
    // registered under an old term from being completed by a new entry at the same
    // index in a new term (which can happen if leadership transfer or re-election lands
    // a new entry at the same log slot without calling failPendingCommits first).
    private final Map<LogIndex, CompletableFuture<CommitResult>> pendingCommits = new HashMap<>();
    // The term under which each pending commit was appended. Validated on completion.
    private final Map<LogIndex, Term> pendingCommitTerms = new HashMap<>();
    // Start time (nanos) per pending client write, for commit-latency measurement.
    private final Map<LogIndex, Long> pendingStartNanos = new HashMap<>();
    // Apply results captured for indices that have a pending client future.
    private final Map<LogIndex, Object> pendingResults = new HashMap<>();

    // Issue 207 — leader-side WAL group commit: accumulate entries arriving in the same
    // raft-thread task-queue "slot" and flush them with a single appendAll() + one fsync.
    // Raft-thread only; these fields are untouched while role != LEADER.
    private final List<LogEntry>                              pendingBatch         = new ArrayList<>();
    private final List<CompletableFuture<CommitResult>>       pendingBatchFutures  = new ArrayList<>();
    private final List<Long>                                  pendingBatchNanos    = new ArrayList<>();
    private boolean                                           batchFlushScheduled  = false;

    // Pending linearizable-read confirmations — completed once a quorum of peers
    // has acknowledged a heartbeat issued after the read arrived. Raft-thread only.
    private final List<ReadConfirmation> pendingReads = new ArrayList<>();

    // ReadIndex new-leader safety barrier (Raft dissertation §6.4, Figure-8 rule).
    // A freshly elected leader's inherited commitIndex is NOT a safe read bound: by
    // Leader Completeness the leader holds every committed entry, but it has not yet
    // *marked* committed any entry it could not have committed itself, so a prior-term
    // write that was acked to a client may sit in this leader's log ABOVE commitIndex,
    // invisible to a read served off the inherited frontier. The canonical fix is a
    // leader no-op entry, but contract #1 forbids it (tests assert absolute indices).
    // Instead we refuse linearizable reads until this leader has committed an entry of
    // its OWN term — at which point everything before it is committed too, making
    // commitIndex a safe read bound. Set true on the first current-term commit in
    // advanceCommitIndex; reset false on every transition into the LEADER role.
    // Raft-thread only; volatile so HTTP/test threads may observe it.
    private volatile boolean leaderCommittedCurrentTerm;

    /**
     * Whether this node is itself a voting member of the current configuration.
     * True at startup (every node starts as a voter) and can be flipped to false when
     * a committed membership change removes this node from the cluster.
     *
     * <p>When false a node acting as leader MUST step down: it cannot include its own
     * last-log-index in the commit majority and it should not serve linearizable reads.
     * The {@code confirmLeadership} single-node-cluster shortcut (empty peers) is only
     * valid when this flag is true; otherwise the node has been removed and must refuse.
     */
    private volatile boolean selfIsVoter = true;

    // True while this follower is assembling a chunked snapshot from the leader.
    // The election timer is suppressed during assembly: if a disk stall takes longer
    // than the election floor (~150ms) between chunks, the follower would time out,
    // start an election, bump its term, and abort the entire transfer — a catch-up
    // livelock for large snapshots. Instead, receiving ANY snapshot chunk resets the
    // timer and a per-transfer overall deadline guards against a frozen leader.
    private boolean assemblingSnapshot;

    private final RaftLog                  raftLog;
    private final StateMachine             stateMachine;
    private final ElectionTimer            electionTimer;
    private final RpcDispatcher            rpcDispatcher;
    /**
     * Item 32 — mutable: add/remove peers as membership changes are committed.
     * Written only on the raft thread; reads from HTTP threads are safe because
     * ConcurrentHashMap provides thread-safe iteration and lookup.
     */
    private final ConcurrentMap<NodeId, RpcChannel>  rpcChannels;
    /**
     * Item 32 — mutable peer list (replication targets). All mutations on raft thread.
     * Safe to read from HTTP/monitoring threads under the "read volatile caches" contract.
     */
    private final List<NodeId>             peers;
    /**
     * The set of nodes that participate in quorum decisions (elections and commit
     * majority). Item 32: mutable to support committed membership changes.
     * All mutations are raft-thread-only; quorum evaluator is rebuilt on each change.
     */
    private final Set<NodeId>              voters;
    /**
     * Item 39 — nodes that receive replication but don't vote or count toward quorum.
     * Initialized once in the constructor from config; never mutated after that
     * (learner promotion is out of scope). Raft-thread-only for writes; reads from
     * the raft thread are safe because the list is never mutated.
     */
    private final List<NodeId>             learnerIds;
    /**
     * Pluggable quorum evaluator. Defaults to {@link MajorityQuorumEvaluator} (single
     * configuration). Replace with a joint-consensus evaluator during a membership
     * transition without touching the commit-advance logic.
     */
    private QuorumEvaluator                quorumEvaluator;

    /**
     * Item 41 — flexible Paxos write-quorum size. 0 = standard majority.
     * When &gt; 0, {@link #buildQuorumEvaluator} uses {@link FlexibleQuorumEvaluator}.
     * Set via {@link #setFlexibleQuorum} before {@link #start()}.
     */
    private int quorumWriteSize = 0;
    /**
     * Issue 247 — config changes committed from a prior term that have not yet been
     * activated on the leader side because {@code leaderCommittedCurrentTerm} is still
     * false. Only non-empty on a leader that won the election before committing a
     * current-term entry; the new leader cannot yet guarantee Figure-8 safety.
     * Drained in order the moment the barrier lifts. Raft-thread only.
     */
    private List<ConfigChangeCommand.Decoded> deferredConfigChanges = new ArrayList<>();

    // -----------------------------------------------------------------------
    // Item 111 — Joint consensus state
    // -----------------------------------------------------------------------

    /**
     * True while a CONFIG_JOINT_START has been committed but CONFIG_JOINT_END has not.
     * During this window the {@link #quorumEvaluator} is a {@link io.kronos.raft.election.JointConsensusQuorumEvaluator}.
     */
    private boolean inJointConsensus = false;

    /** C_old voter set captured at JOINT_START; used to rehydrate the evaluator after crashes. */
    private Set<NodeId> jointOldVoters = null;

    /** C_new voter set captured at JOINT_START; becomes the permanent set after JOINT_END. */
    private Set<NodeId> jointNewVoters = null;

    private final NodeId                   myId;
    private final Path                     dataDir;
    private final int                      heartbeatIntervalMs;
    private final int                      electionTimeoutMinMs;
    private final int                      electionTimeoutMaxMs;
    private final ScheduledExecutorService raftThread;
    // Issue 27/206: when set, Raft peer connections require HMAC auth and snapshot
    // transfers include an HMAC of the snapshot body for integrity verification.
    private volatile String                clusterSecret;
    /** Item 32 — factory for creating outbound channels to dynamically added peers. */
    private volatile PeerChannelFactory    channelFactory;

    // Snapshot support — both null if this node does not participate in snapshotting
    private final SnapshotManager snapshotManager;
    private final int             snapshotThreshold;
    /** Byte-size threshold (-1 = disabled). Triggers a snapshot when in-memory log payload
     *  bytes exceed this value, independently of the entry-count threshold. */
    private final long            snapshotThresholdBytes;
    /**
     * Snapshot streaming rate cap in bytes/sec (item 108); 0 = unlimited. When set, the
     * leader paces InstallSnapshot chunks so a large transfer cannot saturate the NIC and
     * starve heartbeat/vote traffic on the same link. Settable (default unlimited) so the
     * many RaftNode constructors stay unchanged; configured once before {@link #start()}.
     */
    private volatile long         snapshotMaxBytesPerSec;

    // Item 42 — leader lease: the last time (System.nanoTime) a quorum acked a
    // replication/heartbeat while this node was leader. Reset to 0 on stepdown.
    // Raft-thread only (written in advanceCommitIndex; read in confirmLeadership).
    private long lastQuorumAckNanos = 0L;
    // Nanosecond form of the configured lease duration; 0 = disabled.
    // Set via setLeaderLeaseDurationMs() before start().
    private long leaderLeaseDurationNs = 0L;

    // Item 88 — Raft state transition tracing
    private volatile boolean traceEnabled = Boolean.getBoolean("kronos.raft.trace");
    private final KronosLogger traceLog;

    // Observability (Phase 8) — per-node metrics registry.
    private final MetricsRegistry metrics;
    private final Counter   electionsTotal;
    private final Counter   leaderChangesTotal;
    private final Counter   entriesCommittedTotal;
    private final Counter   rpcsSentTotal;
    private final Counter   snapshotInstallTotal;
    private final Counter   snapshotSendFailuresTotal;
    private final Histogram commitLatencyMs;
    /** Item 121 — Hybrid Logical Clock; ticked on each state-machine apply. */
    private final HybridLogicalClock hlc = new HybridLogicalClock();

    private ScheduledFuture<?> heartbeatFuture;
    private ScheduledFuture<?> livenessFuture;
    // Dedicated single-thread scheduler for liveness pings (Issue 267). Heartbeats
    // scheduled on the raft thread are blocked whenever a WAL fsync stalls — common
    // under disk pressure — causing followers to time out and start spurious elections.
    // The liveness lane runs independently: it reads only volatile/immutable state and
    // sends empty AppendEntries so followers' election timers are continuously reset
    // regardless of how long the raft thread is occupied with I/O.
    private ScheduledExecutorService heartbeatLane;
    private volatile int  cachedLogSize;
    private volatile long cachedLogSizeBytes;
    // Last-log-entry info kept volatile so the heartbeat lane can build correct
    // AppendEntries prev fields without touching the raft-thread-only RaftLog.
    private volatile LogIndex cachedLastLogIndex = LogIndex.ZERO;
    private volatile Term     cachedLastLogTerm  = Term.ZERO;
    // Consecutive snapshot-chunk failures per peer. After SNAPSHOT_FAILURE_THRESHOLD
    // consecutive failures the leader backs off geometrically (skips heartbeat cycles)
    // rather than re-streaming the entire snapshot on every heartbeat. Cleared on success.
    private final Map<NodeId, Integer> snapshotFailureCount = new HashMap<>();
    // Backoff cycles remaining for each peer — decremented on each heartbeat, replication
    // resumes (and potentially snapshots) once it reaches 0.
    private final Map<NodeId, Integer> snapshotBackoffCycles = new HashMap<>();
    // How many bytes the follower has durably assembled. On a transient failure the
    // leader resumes streaming from this offset so the whole transfer is not restarted.
    private final Map<NodeId, Long> snapshotResumeOffset = new HashMap<>();
    private static final int SNAPSHOT_FAILURE_THRESHOLD = 3;
    private static final int SNAPSHOT_BACKOFF_MAX_CYCLES = 20; // ~1 s at 50ms heartbeat
    // Item 40 — when true this node is a witness: it participates in elections and
    // log replication but skips state-machine apply and local snapshots.
    private volatile boolean witnessMode;
    // True after a WAL append fails with an I/O error; cleared on the next success.
    private volatile boolean storageDegraded;
    // Consecutive local snapshot-save failures. After each failure the next attempt
    // is delayed by 2^failures heartbeat-apply cycles so a full snapshot dir does not
    // re-serialize the entire store on every apply batch.
    private int snapshotLocalFailures;
    // Apply-batch countdown before the next local snapshot attempt is permitted.
    private int snapshotRetryCountdown;
    // Background executor for snapshot persistence — the write+fsync of a large
    // snapshot must not stall heartbeats on the raft thread. Null when this node
    // has no snapshot support.
    private final ExecutorService snapshotWriter;
    // Raft-thread only: a local snapshot save is running on snapshotWriter.
    private boolean snapshotSaveInFlight;
    // Rate limiting for repeated per-peer failure warnings (item: log storms).
    private static final long WARN_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(5);
    private final ConcurrentMap<String, Long> lastWarnNanos = new ConcurrentHashMap<>();

    // -----------------------------------------------------------------------
    // Construction
    // -----------------------------------------------------------------------

    /** Convenience constructor — uses a no-op state machine, no snapshot support. */
    public RaftNode(NodeId myId,
                    List<NodeId> peers,
                    Map<NodeId, RpcChannel> rpcChannels,
                    RpcDispatcher rpcDispatcher,
                    RaftLog raftLog,
                    Path dataDir,
                    int electionTimeoutMinMs,
                    int electionTimeoutMaxMs,
                    int heartbeatIntervalMs,
                    ScheduledExecutorService raftThread) {
        this(myId, peers, rpcChannels, rpcDispatcher, raftLog, dataDir,
             electionTimeoutMinMs, electionTimeoutMaxMs, heartbeatIntervalMs,
             raftThread, (idx, cmd) -> {});
    }

    /** Full constructor with custom state machine, no snapshot support. */
    public RaftNode(NodeId myId,
                    List<NodeId> peers,
                    Map<NodeId, RpcChannel> rpcChannels,
                    RpcDispatcher rpcDispatcher,
                    RaftLog raftLog,
                    Path dataDir,
                    int electionTimeoutMinMs,
                    int electionTimeoutMaxMs,
                    int heartbeatIntervalMs,
                    ScheduledExecutorService raftThread,
                    StateMachine stateMachine) {
        this(myId, peers, rpcChannels, rpcDispatcher, raftLog, dataDir,
             electionTimeoutMinMs, electionTimeoutMaxMs, heartbeatIntervalMs,
             raftThread, stateMachine, null, 0, -1L);
    }

    /** Full constructor with snapshot support. */
    public RaftNode(NodeId myId,
                    List<NodeId> peers,
                    Map<NodeId, RpcChannel> rpcChannels,
                    RpcDispatcher rpcDispatcher,
                    RaftLog raftLog,
                    Path dataDir,
                    int electionTimeoutMinMs,
                    int electionTimeoutMaxMs,
                    int heartbeatIntervalMs,
                    ScheduledExecutorService raftThread,
                    StateMachine stateMachine,
                    SnapshotManager snapshotManager,
                    int snapshotThreshold,
                    long snapshotThresholdBytes) {
        this.myId               = myId;
        this.traceLog           = KronosLogger.named("raft.trace." + myId.value());
        // Item 32 — if a membership.meta file exists (written after committed config changes),
        // restore the voter set from it. This overrides the static config-file peer list so
        // dynamically added/removed nodes survive a node restart.
        Set<NodeId> savedVoters = loadMembership(dataDir);
        if (savedVoters != null && !savedVoters.isEmpty()) {
            this.selfIsVoter = savedVoters.contains(myId);
            savedVoters.remove(myId);
            this.peers  = new ArrayList<>(savedVoters);
            this.voters = savedVoters;
            log.info("node %s loaded %d voters (selfIsVoter=%s) from membership.meta", myId.value(), voters.size(), selfIsVoter);
        } else {
            this.peers  = new ArrayList<>(peers);
            this.peers.remove(myId);
            this.voters = new HashSet<>(this.peers);
            this.selfIsVoter = true;
        }
        this.learnerIds         = new ArrayList<>();
        this.quorumEvaluator    = new MajorityQuorumEvaluator(this.voters, myId); // may be overridden by setFlexibleQuorum
        this.rpcChannels        = new ConcurrentHashMap<>(rpcChannels);
        this.rpcDispatcher      = rpcDispatcher;
        this.raftLog            = raftLog;
        this.stateMachine       = stateMachine;
        this.dataDir            = dataDir;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
        this.electionTimeoutMinMs = electionTimeoutMinMs;
        this.electionTimeoutMaxMs = electionTimeoutMaxMs;
        this.raftThread         = raftThread;
        this.snapshotManager    = snapshotManager;
        this.snapshotThreshold  = snapshotThreshold;
        this.snapshotThresholdBytes = snapshotThresholdBytes;
        this.snapshotWriter     = snapshotManager == null ? null
            : Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "snapshot-writer-" + myId.value());
                t.setDaemon(true);
                return t;
            });

        this.metrics = new MetricsRegistry();
        String nodeVal = myId.value();
        this.electionsTotal        = metrics.counter("raft_elections_total", METRIC_TAG_NODE, nodeVal);
        this.leaderChangesTotal    = metrics.counter("raft_leader_changes_total", METRIC_TAG_NODE, nodeVal);
        this.entriesCommittedTotal = metrics.counter("raft_entries_committed_total", METRIC_TAG_NODE, nodeVal);
        this.rpcsSentTotal         = metrics.counter("raft_rpcs_sent_total", METRIC_TAG_NODE, nodeVal);
        this.snapshotInstallTotal     = metrics.counter("raft_snapshot_install_total", METRIC_TAG_NODE, nodeVal);
        this.snapshotSendFailuresTotal = metrics.counter("raft_snapshot_send_failures_total", METRIC_TAG_NODE, nodeVal);
        this.commitLatencyMs       = metrics.histogram(
            "raft_commit_latency_ms", COMMIT_LATENCY_BUCKETS_MS, METRIC_TAG_NODE, nodeVal);

        this.electionTimer = new ElectionTimer(
            electionTimeoutMinMs, electionTimeoutMaxMs, () -> myElectionPriority, raftThread, this::onElectionTimeout);

        this.heartbeatLane = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "raft-liveness-" + myId.value());
            t.setDaemon(true);
            return t;
        });

        loadPersistedState();

        // If the log has a snapshot base, advance lastApplied/commitIndex accordingly
        // so we don't try to re-apply already-snapshotted entries on startup.
        LogIndex snapIdx = raftLog.snapshotIndex();
        if (snapIdx.value() > 0) {
            if (lastApplied.compareTo(snapIdx) < 0) {
                lastApplied = snapIdx;
            }
            if (commitIndex.compareTo(snapIdx) < 0) {
                commitIndex = snapIdx;
            }
        }
        cachedLogSize      = raftLog.size();
        cachedLogSizeBytes = raftLog.sizeBytes();
        cachedLastLogIndex = raftLog.lastEntry().index();
        cachedLastLogTerm  = raftLog.lastEntry().term();
    }

    // -----------------------------------------------------------------------
    // Lifecycle
    // -----------------------------------------------------------------------

    /**
     * Configures the snapshot streaming rate cap in bytes/sec (item 108); 0 or negative
     * means unlimited. Call before {@link #start()}. Used by the leader to pace
     * InstallSnapshot chunks so a bulk transfer doesn't starve liveness traffic.
     */
    public void setSnapshotThrottleBytesPerSec(long bytesPerSec) {
        this.snapshotMaxBytesPerSec = Math.max(0, bytesPerSec);
    }

    /**
     * Item 42 — configure the leader lease duration. When {@code > 0} ms, a leader
     * that received a quorum ack within this window can confirm linearizable reads
     * locally without a ReadIndex round-trip. Safe only when the duration is strictly
     * less than {@code electionTimeoutMinMs}. Default 0 = disabled.
     * Must be called before {@link #start()}.
     */
    public void setLeaderLeaseDurationMs(long ms) {
        this.leaderLeaseDurationNs = ms > 0 ? TimeUnit.MILLISECONDS.toNanos(ms) : 0L;
    }

    /** Issue 27/206: set the shared cluster secret for snapshot HMAC authentication. */
    public void setClusterSecret(String secret) {
        this.clusterSecret = secret;
    }

    /** Item 32 — register the factory used to create channels for dynamically added peers. */
    public void setPeerChannelFactory(PeerChannelFactory factory) {
        this.channelFactory = factory;
    }

    /**
     * Item 39 — register the learner (non-voting) node IDs and their RPC channels.
     * Must be called before {@link #start()}. The provided ids must NOT overlap with
     * the voter peer set; the rpcChannels map must already contain entries for each id.
     * Learners receive all AppendEntries and snapshot traffic but are never counted in
     * quorum decisions, and may not initiate elections.
     */
    public void setLearnerIds(List<NodeId> ids) {
        this.learnerIds.clear();
        this.learnerIds.addAll(ids);
    }

    /** Item 40 — enable witness mode: participate in consensus but skip SM apply. */
    public void setWitnessMode(boolean witness) {
        this.witnessMode = witness;
    }

    /**
     * Item 43 — configure election priorities. Call before {@link #start()}.
     *
     * @param myPriority    this node's own priority (0–255; higher = preferred leader)
     * @param peerPriorities map from peer {@link NodeId} to its priority (0–255)
     */
    public void setElectionPriorities(int myPriority, Map<NodeId, Integer> peerPriorities) {
        this.myElectionPriority = myPriority;
        this.peerElectionPriorities.clear();
        this.peerElectionPriorities.putAll(peerPriorities);
    }

    /**
     * Notify this node that a committed configuration change has removed it from
     * the voter set. The next time this node acts as leader it will step down:
     * it cannot count its own log in the commit majority and must not serve reads.
     * Pass {@code true} to restore voting membership (e.g. when reverting a change).
     *
     * <p>Must be called on the raft thread (from within a config-change apply callback).
     */
    /**
     * Replace the quorum evaluator used by {@link #advanceCommitIndex}.
     * The default is {@link MajorityQuorumEvaluator}; pass a joint-consensus evaluator
     * during a membership transition and restore the majority evaluator once the new
     * configuration is committed. Must be called on the raft thread.
     */
    public void setQuorumEvaluator(QuorumEvaluator evaluator) {
        this.quorumEvaluator = Objects.requireNonNull(evaluator);
    }

    /**
     * Item 41 — enable flexible Paxos by configuring the write-quorum size.
     * Must be called before {@link #start()}. Rebuilds the current evaluator
     * so membership-change rebuilds also use the new size.
     */
    public void setFlexibleQuorum(int writeSize) {
        this.quorumWriteSize = writeSize;
        this.quorumEvaluator = buildQuorumEvaluator(this.voters);
    }

    /** Constructs the appropriate quorum evaluator for the given voter set. */
    private QuorumEvaluator buildQuorumEvaluator(Set<NodeId> voterSet) {
        return quorumWriteSize > 0
            ? new FlexibleQuorumEvaluator(voterSet, quorumWriteSize, myId)
            : new MajorityQuorumEvaluator(voterSet, myId);
    }

    public void setSelfIsVoter(boolean isVoter) {
        this.selfIsVoter = isVoter;
        if (!isVoter && role == LEADER) {
            log.info("node %s removed from voter set — stepping down as leader", myId.value());
            transitionTo(FOLLOWER);
        }
    }

    /** Item 88 — enable or disable Raft state transition tracing. */
    public void setTraceEnabled(boolean enabled) { this.traceEnabled = enabled; }

    /** Item 88 — returns whether Raft state transition tracing is currently enabled. */
    public boolean isTraceEnabled() { return traceEnabled; }

    /** Item 88 — emits a structured JSON trace event when tracing is enabled. */
    private void trace(String json) {
        if (traceEnabled) {
            traceLog.info("{0}", json);
        }
    }

    public void start() {
        rpcDispatcher.register(MessageType.REQUEST_VOTE_REQUEST, new RpcHandler() {
            @Override public byte[] handle(byte[] body) { return handle(body, null); }
            @Override public byte[] handle(byte[] body, String authenticatedPeerId) {
                RequestVoteRequest req = RequestVoteCodec.decodeRequest(body);
                if (authenticatedPeerId != null && !authenticatedPeerId.equals(req.candidateId().value())) {
                    log.warn("security: node %s rejected REQUEST_VOTE from %s claiming to be %s — identity mismatch",
                        myId.value(), authenticatedPeerId, req.candidateId().value());
                    return RequestVoteCodec.encodeResponse(new RequestVoteResponse(currentTerm, false));
                }
                return RequestVoteCodec.encodeResponse(handleRequestVote(req));
            }
        });
        rpcDispatcher.register(MessageType.PRE_VOTE_REQUEST, new RpcHandler() {
            @Override public byte[] handle(byte[] body) { return handle(body, null); }
            @Override public byte[] handle(byte[] body, String authenticatedPeerId) {
                RequestVoteRequest req = RequestVoteCodec.decodeRequest(body);
                if (authenticatedPeerId != null && !authenticatedPeerId.equals(req.candidateId().value())) {
                    log.warn("security: node %s rejected PRE_VOTE from %s claiming to be %s — identity mismatch",
                        myId.value(), authenticatedPeerId, req.candidateId().value());
                    return RequestVoteCodec.encodeResponse(new RequestVoteResponse(currentTerm, false));
                }
                return RequestVoteCodec.encodeResponse(handlePreVote(req));
            }
        });
        // Issue 207 + 287: async WAL fsync combined with body identity validation.
        rpcDispatcher.register(MessageType.APPEND_ENTRIES_REQUEST, new RpcHandler() {
            @Override public byte[] handle(byte[] body) { return handle(body, null); }
            @Override public byte[] handle(byte[] body, String authenticatedPeerId) {
                AppendEntriesRequest req = AppendEntriesCodec.decodeRequest(body);
                if (authenticatedPeerId != null && !authenticatedPeerId.equals(req.leaderId().value())) {
                    log.warn("security: node %s rejected APPEND_ENTRIES from %s claiming to be %s — identity mismatch",
                        myId.value(), authenticatedPeerId, req.leaderId().value());
                    return AppendEntriesCodec.encodeResponse(new AppendEntriesResponse(currentTerm, false, LogIndex.ZERO));
                }
                return AppendEntriesCodec.encodeResponse(handleAppendEntries(req));
            }
            @Override public CompletableFuture<byte[]> handleAsync(byte[] body, String authenticatedPeerId) {
                AppendEntriesRequest preCheck = AppendEntriesCodec.decodeRequest(body);
                if (authenticatedPeerId != null && !authenticatedPeerId.equals(preCheck.leaderId().value())) {
                    log.warn("security: node %s rejected APPEND_ENTRIES from %s claiming to be %s — identity mismatch",
                        myId.value(), authenticatedPeerId, preCheck.leaderId().value());
                    return CompletableFuture.completedFuture(AppendEntriesCodec.encodeResponse(
                        new AppendEntriesResponse(currentTerm, false, LogIndex.ZERO)));
                }
                return handleAppendEntriesAsync(body);
            }
        });
        rpcDispatcher.register(MessageType.INSTALL_SNAPSHOT_REQUEST, new RpcHandler() {
            @Override public byte[] handle(byte[] body) { return handle(body, null); }
            @Override public byte[] handle(byte[] body, String authenticatedPeerId) {
                InstallSnapshotRequest req = InstallSnapshotCodec.decodeRequest(body);
                if (authenticatedPeerId != null && !authenticatedPeerId.equals(req.leaderId().value())) {
                    log.warn("security: node %s rejected INSTALL_SNAPSHOT from %s claiming to be %s — identity mismatch",
                        myId.value(), authenticatedPeerId, req.leaderId().value());
                    return InstallSnapshotCodec.encodeResponse(new InstallSnapshotResponse(currentTerm, false));
                }
                return InstallSnapshotCodec.encodeResponse(handleInstallSnapshot(req));
            }
        });
        // Item 33 — leadership transfer
        rpcDispatcher.register(MessageType.TIMEOUT_NOW_REQUEST, new RpcHandler() {
            @Override public byte[] handle(byte[] body) { return handle(body, null); }
            @Override public byte[] handle(byte[] body, String authenticatedPeerId) {
                TimeoutNowRequest req = io.kronos.network.codec.TimeoutNowCodec.decodeRequest(body);
                if (authenticatedPeerId != null && !authenticatedPeerId.equals(req.leaderId().value())) {
                    log.warn("security: node %s rejected TIMEOUT_NOW from %s claiming to be %s — identity mismatch",
                        myId.value(), authenticatedPeerId, req.leaderId().value());
                    return io.kronos.network.codec.TimeoutNowCodec.encodeResponse(new TimeoutNowResponse(currentTerm, false));
                }
                return io.kronos.network.codec.TimeoutNowCodec.encodeResponse(handleTimeoutNow(req));
            }
        });
        // If we persisted a commitIndex before the crash, apply any buffered WAL entries
        // up to that index now. Without this, a new leader would never advance commitIndex
        // for prior-term entries on an idle cluster (contract #1 forbids a no-op entry),
        // and linearizable reads would silently return stale data.
        if (lastApplied.compareTo(commitIndex) < 0) {
            raftThread.execute(this::applyCommitted);
        }
        electionTimer.reset();
        log.info("node %s started (term=%d, role=%s, commitIndex=%d, lastApplied=%d)",
            myId.value(), currentTerm.value(), role, commitIndex.value(), lastApplied.value());
    }

    public void stop() {
        electionTimer.stop();
        stopHeartbeating();
        heartbeatLane.shutdown();
        if (snapshotWriter != null) {
            snapshotWriter.shutdown();
        }
        // Use shutdown() (no interrupt) so in-flight WAL fsyncs are not aborted:
        // FileChannel is interruptible — shutdownNow() would trigger
        // ClosedByInterruptException and leave the last record torn on disk even though
        // it was acked to the leader. Only escalate to shutdownNow() after the grace window.
        raftThread.shutdown();
        try {
            if (!raftThread.awaitTermination(2, TimeUnit.SECONDS)) {
                raftThread.shutdownNow();
            }
        } catch (InterruptedException e) {
            raftThread.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    // -----------------------------------------------------------------------
    // Client write API — safe to call from any thread
    // -----------------------------------------------------------------------

    /**
     * Appends a command to the log and returns a future that completes with
     * the committed log index once a majority has acknowledged it.
     * Fails with {@link NotLeaderException} if this node is not the leader.
     */
    public CompletableFuture<LogIndex> appendCommand(byte[] command) {
        return appendCommandWithResult(command).thenApply(CommitResult::index);
    }

    /**
     * As {@link #appendCommand} but the future also carries the state machine's
     * apply result (e.g. CAS swap outcome) so the API layer can report it.
     *
     * <p>Issue 207 — WAL group commit: instead of fsyncing once per command, each call
     * adds the entry to a pending batch. A single "flush" task is scheduled (only once
     * per batch) that calls {@code appendAll()} — one fsync for all concurrent commands.
     * Under load this coalesces many client writes into a single disk write, reducing
     * latency/IOPS at the cost of one raft-thread reschedule.
     */
    public CompletableFuture<CommitResult> appendCommandWithResult(byte[] command) {
        CompletableFuture<CommitResult> future = new CompletableFuture<>();
        try {
            raftThread.execute(() -> {
                if (role != LEADER) {
                    future.completeExceptionally(new NotLeaderException(currentLeader));
                    return;
                }
                // Pre-assign the log index for this entry by counting buffered-but-not-yet-
                // flushed entries. The log's own lastEntry won't include them yet.
                LogIndex newIndex = LogIndex.of(
                    raftLog.lastEntry().index().value() + 1 + pendingBatch.size());
                LogEntry entry = new LogEntry(currentTerm, newIndex, command);
                pendingBatch.add(entry);
                pendingBatchFutures.add(future);
                pendingBatchNanos.add(System.nanoTime());

                if (!batchFlushScheduled) {
                    batchFlushScheduled = true;
                    // Schedule the flush as a new raft-thread task (not inline). Any other
                    // appendCommandWithResult tasks already queued will run BEFORE this flush
                    // because the executor is FIFO within a single thread. Only tasks
                    // submitted to the executor after this point will miss this batch.
                    raftThread.execute(this::flushPendingBatch);
                }
            });
        } catch (RejectedExecutionException e) {
            future.completeExceptionally(new NotLeaderException(currentLeader));
        }
        return future;
    }

    /** Issue 207: flush all accumulated pending-batch entries in a single appendAll() + fsync. */
    private void flushPendingBatch() {
        batchFlushScheduled = false;
        if (pendingBatch.isEmpty()) {
            return;
        }
        if (role != LEADER) {
            // Leadership lost between enqueue and flush — fail all.
            RuntimeException ex = new NotLeaderException(currentLeader);
            for (CompletableFuture<CommitResult> f : pendingBatchFutures) {
                f.completeExceptionally(ex);
            }
            pendingBatch.clear();
            pendingBatchFutures.clear();
            pendingBatchNanos.clear();
            return;
        }
        // Snapshot the batch so we can clear the staging lists before any async work.
        List<LogEntry> batch    = new ArrayList<>(pendingBatch);
        List<CompletableFuture<CommitResult>> futures = new ArrayList<>(pendingBatchFutures);
        List<Long>  nanos       = new ArrayList<>(pendingBatchNanos);
        pendingBatch.clear();
        pendingBatchFutures.clear();
        pendingBatchNanos.clear();

        try {
            raftLog.appendAll(batch);
            LogEntry last = batch.get(batch.size() - 1);
            cachedLogSize      = raftLog.size();
            cachedLogSizeBytes = raftLog.sizeBytes();
            cachedLastLogIndex = last.index();
            cachedLastLogTerm  = last.term();
            storageDegraded = false;
            for (int i = 0; i < batch.size(); i++) {
                LogIndex idx = batch.get(i).index();
                pendingCommits.put(idx, futures.get(i));
                pendingCommitTerms.put(idx, currentTerm);
                pendingStartNanos.put(idx, nanos.get(i));
            }
            for (NodeId peer : peers) {
                replicateTo(peer);
            }
            // Item 39 — also replicate to learners (non-voting, not counted in quorum)
            for (NodeId learner : learnerIds) {
                replicateTo(learner);
            }
            advanceCommitIndex();
        } catch (RuntimeException e) {
            if (e instanceof UncheckedIOException) {
                storageDegraded = true;
            }
            for (CompletableFuture<CommitResult> f : futures) {
                if (!f.isDone()) {
                    f.completeExceptionally(e);
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Item 33 — leadership transfer
    // -----------------------------------------------------------------------

    /**
     * Initiate a graceful leadership transfer to the specified target peer.
     *
     * <p>The leader:
     * <ol>
     *   <li>Catches up the target (sends a final AppendEntries to minimize log lag).</li>
     *   <li>Sends a {@code TIMEOUT_NOW} RPC to the target.</li>
     *   <li>Steps down to FOLLOWER immediately after sending (stops accepting writes).</li>
     * </ol>
     *
     * <p>Must be called on the raft thread.
     *
     * @return a future that completes with {@code true} when the transfer RPC was sent,
     *         or fails if the node is not leader or the target is unknown.
     */
    public CompletableFuture<Boolean> transferLeadership(NodeId target) {
        CompletableFuture<Boolean> result = new CompletableFuture<>();
        try {
            raftThread.execute(() -> {
                if (role != LEADER) {
                    result.completeExceptionally(new NotLeaderException(currentLeader));
                    return;
                }
                RpcChannel channel = rpcChannels.get(target);
                if (channel == null) {
                    result.completeExceptionally(
                        new IllegalArgumentException("unknown peer: " + target.value()));
                    return;
                }
                // Catch up the target before transferring.
                replicateTo(target);

                TimeoutNowRequest req = new TimeoutNowRequest(currentTerm, myId);
                rpcsSentTotal.increment();
                channel.send(
                        MessageType.TIMEOUT_NOW_REQUEST,
                        TimeoutNowCodec.encodeRequest(req),
                        frame -> TimeoutNowCodec.decodeResponse(frame.body()))
                    .thenAcceptAsync(resp -> {
                        if (resp.term().compareTo(currentTerm) > 0) {
                            raftThread.execute(() -> {
                                currentTerm = resp.term();
                                votedFor    = null;
                                persistTermAndVote();
                                transitionTo(FOLLOWER);
                            });
                        }
                        result.complete(resp.success());
                    }, raftThread)
                    .exceptionally(ex -> {
                        result.completeExceptionally(ex);
                        return null;
                    });

                // Step down immediately so no new writes are accepted while the target is
                // campaigning. The cluster will elect a new leader within one election timeout.
                log.info("node %s initiating leadership transfer to %s", myId.value(), target.value());
                transitionTo(FOLLOWER);
            });
        } catch (RejectedExecutionException e) {
            result.completeExceptionally(new NotLeaderException(currentLeader));
        }
        return result;
    }

    /**
     * Item 33: handle a TimeoutNow request from a leader requesting a graceful
     * leadership transfer. The follower bypasses PreVote and immediately starts a
     * real election, without waiting for the election timeout to fire.
     */
    TimeoutNowResponse handleTimeoutNow(TimeoutNowRequest req) {
        if (req.term().compareTo(currentTerm) < 0) {
            return new TimeoutNowResponse(currentTerm, false);
        }
        if (req.term().compareTo(currentTerm) > 0) {
            currentTerm = req.term();
            votedFor    = null;
            persistTermAndVote();
            transitionTo(FOLLOWER);
        }
        if (role != FOLLOWER) {
            return new TimeoutNowResponse(currentTerm, false);
        }
        // Check that our log is up-to-date with the leader before accepting the transfer.
        // If we're lagging, the campaign would likely fail — refuse rather than waste a term.
        LogIndex myLastIndex = raftLog.lastEntry().index();
        if (myLastIndex.compareTo(commitIndex) < 0) {
            log.info("node %s declining TimeoutNow from %s — log not caught up (lastIndex=%d, commitIndex=%d)",
                myId.value(), req.leaderId().value(), myLastIndex.value(), commitIndex.value());
            return new TimeoutNowResponse(currentTerm, false);
        }
        log.info("node %s accepting TimeoutNow from %s — starting immediate election",
            myId.value(), req.leaderId().value());
        // Start election immediately, bypassing PreVote (the leader's endorsement is sufficient).
        beginElection();
        return new TimeoutNowResponse(currentTerm, true);
    }

    // -----------------------------------------------------------------------
    // Role transitions — every role change goes through here
    // -----------------------------------------------------------------------

    private void transitionTo(RaftRole newRole) {
        if (role == newRole) {
            return;
        }
        log.info("event=ROLE_TRANSITION node=%s from=%s to=%s term=%d",
            myId.value(), role, newRole, currentTerm.value());
        role = newRole;

        switch (newRole) {
            case FOLLOWER  -> {
                electionTimer.reset();
                currentLeader = null;
                stopHeartbeating();
                appendInFlight.clear();
                snapshotInFlight.clear();
                assemblingSnapshot = false;
                failPendingCommits();
                failReadConfirmations();
                lastQuorumAckNanos = 0L; // Item 42: invalidate any active leader lease
            }
            case CANDIDATE -> startElection();
            case LEADER    -> {
                leaderChangesTotal.increment();
                electionTimer.stop();
                initializeLeaderState();
                startHeartbeating();
                trace("{\"event\":\"LEADER_ELECTED\",\"term\":" + currentTerm.value() + "}");
            }
        }
    }

    // -----------------------------------------------------------------------
    // Election
    // -----------------------------------------------------------------------

    private void onElectionTimeout() {
        if (role == LEADER) {
            return;
        }
        if (!selfIsVoter) {
            electionTimer.stop();
            return;
        }
        // Suppress elections while a chunked snapshot is being assembled: a disk stall
        // between chunks can exceed the election floor and cause the follower to disrupt
        // the leader mid-transfer, aborting the snapshot and restarting from offset 0 —
        // a catch-up livelock for large snapshots. The leader's ongoing chunk stream
        // continuously resets the timer; the guard here is a belt-and-suspenders backstop.
        if (assemblingSnapshot) {
            electionTimer.reset();
            return;
        }
        // Wrap the whole body so a transient persist failure does not permanently
        // disarm the timer — without this, a single IOE leaves the node as a silent
        // CANDIDATE forever (can never elect again), eventually making the cluster
        // permanently leaderless with healthy nodes.
        try {
            // PreVote (item 7): before disrupting the cluster by bumping our term, first
            // check that a quorum WOULD elect us. A node partitioned from the leader keeps
            // timing out but its pre-votes are denied by the majority side (which still
            // hears the leader), so its term never inflates and the leader survives the heal.
            startPreVote();
        } catch (RuntimeException e) {
            log.warn("election attempt failed: %s — re-arming timer", e.getMessage());
            electionTimer.reset();
        }
    }

    /**
     * Phase 1 of an election: ask peers whether they would grant a vote at {@code term+1}
     * WITHOUT bumping any term or recording any vote. Only a granted quorum advances to a
     * real {@link #startElection()}. A single-node cluster skips straight to the election.
     */
    private void startPreVote() {
        electionTimer.reset(); // re-arm: if the pre-vote round fails we try again later

        // Single-node cluster: nothing to ask, go straight to a real election (which wins
        // immediately). Mirrors startElection's own single-node fast path.
        if (peers.isEmpty()) {
            beginElection();
            return;
        }

        long round = ++preVoteRound;
        // The hypothetical term we'd run at — never assigned to currentTerm here.
        Term      preVoteTerm = currentTerm.increment();
        LogEntry  lastEntry   = raftLog.lastEntry();
        VoteTracker tracker   = new VoteTracker(voters.size() + 1);
        tracker.recordVote(myId, true); // we'd always pre-vote for ourselves

        log.info("node %s starting pre-vote for term %d (round %d)",
            myId.value(), preVoteTerm.value(), round);

        for (NodeId peer : peers) {
            RpcChannel channel = rpcChannels.get(peer);
            if (channel == null) {
                continue;
            }
            RequestVoteRequest req = new RequestVoteRequest(
                preVoteTerm, myId, lastEntry.index(), lastEntry.term());
            rpcsSentTotal.increment();
            channel.send(
                    MessageType.PRE_VOTE_REQUEST,
                    RequestVoteCodec.encodeRequest(req),
                    frame -> RequestVoteCodec.decodeResponse(frame.body()))
                .thenAcceptAsync(
                    resp -> onPreVoteResponse(peer, resp, tracker, round), raftThread)
                .exceptionally(ex -> {
                    warnThrottled("prevote-" + peer.value(),
                        "pre-vote rpc to %s failed: %s", peer.value(), ex.getMessage());
                    return null;
                });
        }
    }

    private void onPreVoteResponse(NodeId peer, RequestVoteResponse resp,
                                   VoteTracker tracker, long round) {
        // A higher term anywhere means we are behind — adopt it and stay a follower.
        // (Pre-vote responses carry the responder's real currentTerm.)
        if (resp.term().compareTo(currentTerm) > 0) {
            currentTerm = resp.term();
            votedFor    = null;
            persistTermAndVote();
            transitionTo(FOLLOWER);
            return;
        }
        // Discard responses from a superseded round, or once we are no longer eligible.
        if (round != preVoteRound || role == LEADER) {
            return;
        }
        tracker.recordVote(peer, resp.voteGranted());
        if (tracker.hasWon()) {
            // A quorum would vote for us — now run the real election (bumps the term once).
            log.info("node %s won pre-vote round %d — starting real election", myId.value(), round);
            beginElection();
        }
    }

    /**
     * Runs a real election, bumping the term exactly once. If we are not already a
     * CANDIDATE the role transition fires {@link #startElection()} via its switch;
     * if we already are (a prior election round that didn't win), call it directly,
     * since the transition would be a no-op.
     */
    private void beginElection() {
        if (role != CANDIDATE) {
            transitionTo(CANDIDATE);
        } else {
            startElection();
        }
    }

    /**
     * Answers a pre-vote: would we grant a real vote at the candidate's hypothetical term?
     * Crucially this mutates NO persistent state — no term bump, no recorded vote, no timer
     * reset — so a pre-vote can never by itself change the cluster's term or depose a leader.
     */
    RequestVoteResponse handlePreVote(RequestVoteRequest req) {
        // Item 39 — learners are never candidates; reject their pre-vote requests.
        if (learnerIds.contains(req.candidateId())) {
            return new RequestVoteResponse(currentTerm, false);
        }
        // Candidate is behind us — deny and surface our term so it catches up.
        if (req.term().compareTo(currentTerm) < 0) {
            return new RequestVoteResponse(currentTerm, false);
        }
        // Leader stickiness: if a healthy leader contacted us within the election floor,
        // refuse to help anyone start an election. This is the property that neutralises a
        // partitioned node — the majority that still hears the leader denies its pre-votes.
        long electionMinNs = TimeUnit.MILLISECONDS.toNanos(electionTimer.minMs());
        if (lastLeaderContactNanos > 0
                && System.nanoTime() - lastLeaderContactNanos < electionMinNs) {
            return new RequestVoteResponse(currentTerm, false);
        }
        boolean logOk = isLogUpToDate(req.lastLogTerm(), req.lastLogIndex());
        return new RequestVoteResponse(currentTerm, logOk);
    }

    private void startElection() {
        electionsTotal.increment();
        currentTerm = currentTerm.increment();
        votedFor    = myId;
        persistTermAndVote();

        log.info("node %s starting election for term %d", myId.value(), currentTerm.value());
        trace("{\"event\":\"ELECTION_START\",\"term\":" + currentTerm.value() + "}");
        electionTimer.reset();

        VoteTracker tracker = new VoteTracker(voters.size() + 1);
        tracker.recordVote(myId, true);

        if (tracker.hasWon()) {
            transitionTo(LEADER);
            return;
        }

        LogEntry lastEntry    = raftLog.lastEntry();
        Term     electionTerm = currentTerm;

        for (NodeId peer : peers) {
            RpcChannel channel = rpcChannels.get(peer);
            if (channel == null) {
                continue;
            }

            RequestVoteRequest req = new RequestVoteRequest(
                currentTerm, myId, lastEntry.index(), lastEntry.term());

            rpcsSentTotal.increment();
            channel.send(
                    MessageType.REQUEST_VOTE_REQUEST,
                    RequestVoteCodec.encodeRequest(req),
                    frame -> RequestVoteCodec.decodeResponse(frame.body()))
                .thenAcceptAsync(
                    resp -> onVoteResponse(peer, resp, tracker, electionTerm), raftThread)
                .exceptionally(ex -> {
                    warnThrottled("vote-" + peer.value(),
                        "vote rpc to %s failed: %s", peer.value(), ex.getMessage());
                    return null;
                });
        }
    }

    private void onVoteResponse(NodeId peer, RequestVoteResponse resp,
                                VoteTracker tracker, Term electionTerm) {
        if (resp.term().compareTo(currentTerm) > 0) {
            currentTerm = resp.term();
            votedFor    = null;
            persistTermAndVote();
            transitionTo(FOLLOWER);
            return;
        }
        if (role != CANDIDATE || !currentTerm.equals(electionTerm)) {
            return;
        }

        tracker.recordVote(peer, resp.voteGranted());
        if (tracker.hasWon()) {
            transitionTo(LEADER);
        }
    }

    // -----------------------------------------------------------------------
    // Incoming RPCs — called on the raft thread via RpcDispatcher
    // -----------------------------------------------------------------------

    RequestVoteResponse handleRequestVote(RequestVoteRequest req) {
        // Item 39 — learners are never candidates; reject their vote requests outright.
        if (learnerIds.contains(req.candidateId())) {
            return new RequestVoteResponse(currentTerm, false);
        }

        if (req.term().compareTo(currentTerm) < 0) {
            return new RequestVoteResponse(currentTerm, false);
        }

        // Leader stickiness: if we heard from a healthy leader recently (within the
        // minimum election timeout), suppress this vote to avoid deposing a live
        // leader due to asymmetric network partitions or a briefly flapping link.
        // A leadership-transfer request (future item 33) would bypass this.
        if (req.term().compareTo(currentTerm) <= 0) {
            long electionMinNs = TimeUnit.MILLISECONDS.toNanos(
                electionTimer.minMs());
            if (lastLeaderContactNanos > 0
                    && System.nanoTime() - lastLeaderContactNanos < electionMinNs) {
                return new RequestVoteResponse(currentTerm, false);
            }
        }

        // Defer persistence until the vote decision is made so a term bump and a
        // grant land in ONE atomic term.meta write. Persisting the bump first and
        // the grant second opens a crash window where the node restarts with the
        // new term but no recorded vote — free to vote again in the same term.
        boolean termChanged = false;
        if (req.term().compareTo(currentTerm) > 0) {
            long oldTerm = currentTerm.value();
            currentTerm = req.term();
            votedFor    = null;
            termChanged = true;
            trace("{\"event\":\"STEP_DOWN\",\"oldTerm\":" + oldTerm
                + ",\"newTerm\":" + currentTerm.value() + "}");
            if (role != FOLLOWER) {
                transitionTo(FOLLOWER);
            }
        }

        boolean logOk   = isLogUpToDate(req.lastLogTerm(), req.lastLogIndex());
        boolean canVote = (votedFor == null || votedFor.equals(req.candidateId())) && logOk;

        if (canVote) {
            // Item 43 — priority-based election delay.
            // If we have a strictly higher priority than the candidate, briefly delay the
            // grant so a higher-priority node (ourselves or a peer) has time to start its
            // own election and win. The delay is proportional to the priority gap, capped at
            // PRIORITY_DELAY_MAX_MS. We only delay when we are still a FOLLOWER — if our own
            // election timer fires first we will start a PreVote/election and the scheduled
            // grant becomes a no-op (re-checks role == FOLLOWER before committing the vote).
            int candidatePriority = peerElectionPriorities.getOrDefault(req.candidateId(), 0);
            int priorityGap = myElectionPriority - candidatePriority;
            if (priorityGap > 0 && role == FOLLOWER) {
                long delayMs = Math.min(priorityGap * PRIORITY_DELAY_PER_UNIT_MS,
                                        PRIORITY_DELAY_MAX_MS);
                Term   capturedTerm    = currentTerm;
                NodeId candidateId     = req.candidateId();
                boolean capturedTermChg = termChanged;
                log.info("node %s delaying vote for lower-priority candidate %s by %d ms "
                    + "(myPriority=%d, candidatePriority=%d)",
                    myId.value(), candidateId.value(), delayMs, myElectionPriority,
                    candidatePriority);
                raftThread.schedule(() -> {
                    if (role != FOLLOWER || !currentTerm.equals(capturedTerm)) {
                        return;
                    }
                    boolean stillCanVote =
                        (votedFor == null || votedFor.equals(candidateId))
                        && isLogUpToDate(req.lastLogTerm(), req.lastLogIndex());
                    if (!stillCanVote) {
                        if (capturedTermChg) {
                            persistTermAndVote();
                        }
                        return;
                    }
                    votedFor = candidateId;
                    persistTermAndVote();
                    electionTimer.reset();
                    trace("{\"event\":\"VOTE_GRANTED\",\"candidate\":\"" + candidateId.value()
                        + "\",\"term\":" + currentTerm.value()
                        + ",\"delayed\":true}");
                    log.info("node %s granted delayed vote to %s (term %d)",
                        myId.value(), candidateId.value(), currentTerm.value());
                }, delayMs, TimeUnit.MILLISECONDS);
                if (termChanged) {
                    persistTermAndVote();
                }
                return new RequestVoteResponse(currentTerm, false);
            }

            votedFor = req.candidateId();
            persistTermAndVote();
            electionTimer.reset();
            trace("{\"event\":\"VOTE_GRANTED\",\"candidate\":\"" + req.candidateId().value()
                + "\",\"term\":" + currentTerm.value() + "}");
            return new RequestVoteResponse(currentTerm, true);
        }
        if (termChanged) {
            persistTermAndVote();
        }
        return new RequestVoteResponse(currentTerm, false);
    }

    /**
     * Issue 207 — async AppendEntries handler. Runs all in-memory Raft state work on
     * the raft thread synchronously, then offloads the WAL fsync via
     * {@link io.kronos.raft.log.RaftLog#appendAllAsync}. The returned future
     * completes (on the WAL executor thread) with the encoded response only after
     * the fsync succeeds, satisfying the persist-before-respond contract without
     * blocking the raft thread during the disk write.
     */
    CompletableFuture<byte[]> handleAppendEntriesAsync(byte[] body) {
        AppendEntriesRequest req = AppendEntriesCodec.decodeRequest(body);

        if (req.term().compareTo(currentTerm) < 0) {
            return CompletableFuture.completedFuture(AppendEntriesCodec.encodeResponse(
                new AppendEntriesResponse(currentTerm, false, raftLog.lastEntry().index())));
        }
        if (req.term().compareTo(currentTerm) > 0) {
            currentTerm = req.term();
            votedFor    = null;
            persistTermAndVote();
        }
        if (role == LEADER && req.term().equals(currentTerm)) {
            log.warn("node %s IMPOSSIBLE: received AppendEntries in own term %d while LEADER — split-brain",
                myId.value(), currentTerm.value());
        }
        if (role != FOLLOWER) {
            transitionTo(FOLLOWER);
        }
        currentLeader = req.leaderId();
        lastLeaderContactNanos = System.nanoTime();
        electionTimer.reset();

        LogIndex prevIdx = req.prevLogIndex();
        LogIndex snapIdx = raftLog.snapshotIndex();
        if (prevIdx.value() > raftLog.lastEntry().index().value()) {
            return CompletableFuture.completedFuture(AppendEntriesCodec.encodeResponse(
                new AppendEntriesResponse(currentTerm, false, raftLog.lastEntry().index())));
        }
        if (prevIdx.value() > 0 && prevIdx.value() >= snapIdx.value()) {
            LogEntry prevEntry = raftLog.entryAt(prevIdx);
            if (!prevEntry.term().equals(req.prevLogTerm())) {
                Term conflictTerm = prevEntry.term();
                return CompletableFuture.completedFuture(AppendEntriesCodec.encodeResponse(
                    new AppendEntriesResponse(currentTerm, false, raftLog.lastEntry().index(),
                        conflictTerm, firstIndexOfTerm(prevIdx, conflictTerm, snapIdx))));
            }
        }

        List<LogEntry> toAppend = new ArrayList<>();
        for (LogEntry incoming : req.entries()) {
            if (!toAppend.isEmpty()) { toAppend.add(incoming); continue; }
            if (incoming.index().value() <= snapIdx.value()) continue;
            LogIndex lastIdx = raftLog.lastEntry().index();
            if (incoming.index().value() <= lastIdx.value()) {
                LogEntry existing = raftLog.entryAt(incoming.index());
                if (!existing.term().equals(incoming.term())) {
                    if (incoming.index().compareTo(commitIndex) <= 0) {
                        log.warn("node %s REFUSING truncation at committed index %d",
                            myId.value(), incoming.index().value());
                        return CompletableFuture.completedFuture(AppendEntriesCodec.encodeResponse(
                            new AppendEntriesResponse(currentTerm, false, raftLog.lastEntry().index())));
                    }
                    raftLog.truncateFrom(incoming.index());
                    toAppend.add(incoming);
                }
            } else {
                toAppend.add(incoming);
            }
        }

        final List<LogEntry> newEntries     = List.copyOf(toAppend);
        final int numRequestEntries         = req.entries().size();
        final LogIndex prevLogIndex         = req.prevLogIndex();
        final LogIndex leaderCommit         = req.leaderCommit();
        final Term capturedTerm             = currentTerm;

        return raftLog.appendAllAsync(newEntries).thenApplyAsync(ignored -> {
            cachedLogSize      = raftLog.size();
            cachedLogSizeBytes = raftLog.sizeBytes();
            LogEntry last      = raftLog.lastEntry();
            cachedLastLogIndex = last.index();
            cachedLastLogTerm  = last.term();
            if (leaderCommit.compareTo(commitIndex) > 0) {
                LogIndex myLast    = raftLog.lastEntry().index();
                LogIndex newCommit = leaderCommit.compareTo(myLast) < 0 ? leaderCommit : myLast;
                if (newCommit.compareTo(commitIndex) > 0) {
                    commitIndex = newCommit;
                    applyCommitted();
                }
            }
            return AppendEntriesCodec.encodeResponse(
                new AppendEntriesResponse(capturedTerm, true, prevLogIndex.plus(numRequestEntries)));
        }, raftThread).exceptionally(ex -> {
            log.warn("node %s async WAL persist failed for AppendEntries: %s",
                myId.value(), ex.getMessage());
            return AppendEntriesCodec.encodeResponse(
                new AppendEntriesResponse(currentTerm, false, raftLog.lastEntry().index()));
        });
    }

    AppendEntriesResponse handleAppendEntries(AppendEntriesRequest req) {
        // Rule 1: reject stale leader
        if (req.term().compareTo(currentTerm) < 0) {
            return new AppendEntriesResponse(currentTerm, false, raftLog.lastEntry().index());
        }

        // Rule 2: update term, recognize leader, reset election timer
        if (req.term().compareTo(currentTerm) > 0) {
            currentTerm = req.term();
            votedFor    = null;
            persistTermAndVote();
        }
        if (role == LEADER && req.term().equals(currentTerm)) {
            // Two leaders in the same term is an impossible state under correct Raft.
            // It can happen due to disk corruption (item 90), cloned data dirs (item 92),
            // or future membership-change bugs. Log loudly before stepping down so the
            // divergence is visible rather than silently absorbed.
            log.warn("node %s IMPOSSIBLE: received AppendEntries in own term %d while LEADER "
                    + "— another leader exists; stepping down (possible split-brain)",
                myId.value(), currentTerm.value());
        }
        if (role != FOLLOWER) {
            transitionTo(FOLLOWER);
        }
        currentLeader = req.leaderId();
        lastLeaderContactNanos = System.nanoTime();
        electionTimer.reset();

        // Rule 3: prevLog consistency check
        LogIndex prevIdx  = req.prevLogIndex();
        LogIndex snapIdx  = raftLog.snapshotIndex();
        if (prevIdx.value() > raftLog.lastEntry().index().value()) {
            return new AppendEntriesResponse(currentTerm, false, raftLog.lastEntry().index());
        }
        if (prevIdx.value() > 0 && prevIdx.value() >= snapIdx.value()) {
            // prevIdx is at or after the snapshot boundary — perform term check
            LogEntry prevEntry = raftLog.entryAt(prevIdx);
            if (!prevEntry.term().equals(req.prevLogTerm())) {
                // Fast backup: report the conflicting term and the first index we hold
                // for it, so the leader can skip the whole term in one round-trip.
                Term conflictTerm = prevEntry.term();
                return new AppendEntriesResponse(currentTerm, false,
                    raftLog.lastEntry().index(),
                    conflictTerm, firstIndexOfTerm(prevIdx, conflictTerm, snapIdx));
            }
        }
        // if prevIdx < snapIdx the entry is covered by the snapshot; skip term check

        // Rule 4: append entries, truncating any conflicts first. New entries are
        // collected and appended as ONE batch — a single WAL fsync instead of one
        // per entry (the dominant replication throughput limiter).
        List<LogEntry> toAppend = new ArrayList<>();
        for (LogEntry incoming : req.entries()) {
            // Once we have started collecting new entries, everything after is new too
            // (entries arrive in strictly increasing index order).
            if (!toAppend.isEmpty()) {
                toAppend.add(incoming);
                continue;
            }
            // Skip entries already covered by our snapshot
            if (incoming.index().value() <= snapIdx.value()) {
                continue;
            }

            LogIndex lastIdx = raftLog.lastEntry().index();
            if (incoming.index().value() <= lastIdx.value()) {
                LogEntry existing = raftLog.entryAt(incoming.index());
                if (!existing.term().equals(incoming.term())) {
                    // A conflict at or below commitIndex is impossible under Raft's
                    // safety guarantees — committed entries are immutable. If it ever
                    // happens (disk corruption, a buggy or forged leader), truncating
                    // would silently rewrite committed, possibly already-applied state.
                    // Refuse instead and surface the divergence loudly.
                    if (incoming.index().compareTo(commitIndex) <= 0) {
                        log.warn("node %s REFUSING truncation at committed index %d "
                                + "(commitIndex=%d, existing term %d vs incoming %d) — "
                                + "log divergence below the commit point",
                            myId.value(), incoming.index().value(), commitIndex.value(),
                            existing.term().value(), incoming.term().value());
                        return new AppendEntriesResponse(currentTerm, false,
                            raftLog.lastEntry().index());
                    }
                    log.info("node %s truncating log from index %d (conflict at term %d vs %d)",
                        myId.value(), incoming.index().value(),
                        existing.term().value(), incoming.term().value());
                    raftLog.truncateFrom(incoming.index());
                    toAppend.add(incoming);
                }
                // else: already have a matching entry — skip
            } else {
                toAppend.add(incoming);
            }
        }
        if (!toAppend.isEmpty()) {
            raftLog.appendAll(toAppend);
        }
        cachedLogSize      = raftLog.size();
        cachedLogSizeBytes = raftLog.sizeBytes();
        LogEntry lastAfterAppend = raftLog.lastEntry();
        cachedLastLogIndex = lastAfterAppend.index();
        cachedLastLogTerm  = lastAfterAppend.term();

        // Rule 5: advance commitIndex
        if (req.leaderCommit().compareTo(commitIndex) > 0) {
            LogIndex myLast    = raftLog.lastEntry().index();
            LogIndex newCommit = req.leaderCommit().compareTo(myLast) < 0
                ? req.leaderCommit() : myLast;
            if (newCommit.compareTo(commitIndex) > 0) {
                commitIndex = newCommit;
                applyCommitted();
            }
        }

        // Report the highest index this follower now agrees with the leader on:
        // prevLogIndex + the number of entries in THIS request. Returning the
        // follower's own lastEntry() index would be unsafe — if the follower has
        // extra trailing entries beyond this batch (e.g. uncommitted entries from a
        // previous leader that were never examined), the leader would over-count
        // replication and could commit an entry that is not truly on a majority.
        LogIndex matchedIndex = req.prevLogIndex().plus(req.entries().size());
        return new AppendEntriesResponse(currentTerm, true, matchedIndex);
    }

    InstallSnapshotResponse handleInstallSnapshot(InstallSnapshotRequest req) {
        // Reject stale snapshots
        if (req.term().compareTo(currentTerm) < 0) {
            return new InstallSnapshotResponse(currentTerm, false);
        }
        if (req.term().compareTo(currentTerm) > 0) {
            currentTerm = req.term();
            votedFor    = null;
            persistTermAndVote();
        }
        if (role != FOLLOWER) {
            transitionTo(FOLLOWER);
        }
        currentLeader = req.leaderId();
        lastLeaderContactNanos = System.nanoTime();
        electionTimer.reset();

        if (snapshotManager == null) {
            return new InstallSnapshotResponse(currentTerm, false);
        }

        try {
            // Chunks arrive in offset order (the leader sends them sequentially,
            // waiting for each ack). offset 0 starts a fresh assembly file.
            snapshotManager.writeChunk(req.offset(), req.data());
            // Mark assembly in progress so the election timer is suppressed between
            // chunks: a disk stall longer than the election floor would otherwise time
            // out the follower, start an election, and abort the whole transfer.
            assemblingSnapshot = !req.done();

            if (req.done()) {
                // Never regress: if this snapshot's last index is at or below the
                // highest committed/applied index, it carries no new state. Guard against
                // max(commitIndex, lastApplied): with the bounded apply loop, lastApplied
                // may lag commitIndex, so the regression guard must use the higher water
                // mark to prevent a stale snapshot from rolling commitIndex backward below
                // a value we have already reported to the cluster.
                LogIndex highWaterMark =
                    commitIndex.compareTo(lastApplied) >= 0 ? commitIndex : lastApplied;
                if (req.lastIncludedIndex().compareTo(highWaterMark) <= 0) {
                    snapshotManager.abortChunked();
                    return new InstallSnapshotResponse(currentTerm, true, 0L);
                }

                SnapshotMetadata meta = snapshotManager.finalizeChunked(
                    req.lastIncludedIndex(), req.lastIncludedTerm());

                // Issue 206: verify the snapshot HMAC (if provided) before touching the SM.
                byte[] receivedHmac = req.snapshotHmac();
                String secret = clusterSecret;
                if (secret != null && receivedHmac != null && receivedHmac.length > 0) {
                    try {
                        byte[] expectedHmac = computeFileHmac(meta.path(), secret);
                        if (!constantTimeEquals(expectedHmac, receivedHmac)) {
                            snapshotManager.abortChunked();
                            log.warn("node %s snapshot HMAC verification failed from %s — rejecting",
                                myId.value(), req.leaderId().value());
                            return new InstallSnapshotResponse(currentTerm, false, 0L);
                        }
                    } catch (Exception e) {
                        log.warn("node %s snapshot HMAC computation failed from %s — rejecting: %s",
                            myId.value(), req.leaderId().value(), e.getMessage());
                        snapshotManager.abortChunked();
                        return new InstallSnapshotResponse(currentTerm, false, 0L);
                    }
                } else if (secret != null && (receivedHmac == null || receivedHmac.length == 0)) {
                    log.warn("node %s received snapshot without HMAC from %s — cluster.secret is configured",
                        myId.value(), req.leaderId().value());
                }

                // Load the snapshot bytes from disk *before* touching the state machine
                // or the log. Both loadState and resetToSnapshot can throw I/O errors;
                // if either does, the SM is still at its old state and indices are
                // unchanged, so the follower remains consistent and the leader can retry.
                byte[] rawSnapshot = (stateMachine instanceof SnapshotableStateMachine)
                    ? snapshotManager.loadState(meta)
                    : null;

                // Issue 245: unwrap a membership envelope if present. Legacy snapshots
                // (pre-245, no magic header) pass through unchanged for backward compat.
                byte[] newState = rawSnapshot;
                if (rawSnapshot != null) {
                    UnwrappedSnapshot unwrapped = tryUnwrapSnapshot(rawSnapshot);
                    if (unwrapped != null) {
                        selfIsVoter = unwrapped.voters().contains(myId);
                        Set<NodeId> otherVoters = new HashSet<>(unwrapped.voters());
                        otherVoters.remove(myId);

                        for (NodeId v : otherVoters) {
                            if (!voters.contains(v)) {
                                voters.add(v);
                                log.info("node %s snapshot install: added voter %s", myId.value(), v.value());
                            }
                        }
                        voters.removeIf(v -> {
                            if (!otherVoters.contains(v)) {
                                log.info("node %s snapshot install: removed voter %s", myId.value(), v.value());
                                return true;
                            }
                            return false;
                        });
                        quorumEvaluator = buildQuorumEvaluator(voters);
                        persistMembership();
                        newState = unwrapped.smBytes();
                    }
                }

                // Compact the WAL to the new snapshot boundary — fallible I/O, but the
                // SM has not yet been mutated so a failure here is safe to propagate.
                raftLog.resetToSnapshot(req.lastIncludedIndex(), req.lastIncludedTerm());
                cachedLogSize      = raftLog.size();
                cachedLogSizeBytes = raftLog.sizeBytes();
                cachedLastLogIndex = raftLog.lastEntry().index();
                cachedLastLogTerm  = raftLog.lastEntry().term();

                // All fallible I/O is done. The memory mutations below are no-throw, so
                // the install is now effectively atomic from the raft thread's view.
                commitIndex = req.lastIncludedIndex();
                lastApplied = req.lastIncludedIndex();
                if (newState != null) {
                    SnapshotableStateMachine ssm = (SnapshotableStateMachine) stateMachine;
                    ssm.installSnapshot(newState);
                    ssm.onSnapshotInstalled(req.lastIncludedIndex().value());
                }
                snapshotInstallTotal.increment();
                log.info("node %s installed snapshot at index %d",
                    myId.value(), req.lastIncludedIndex().value());
            }
            // Report how many bytes we have accumulated so the leader can resume from
            // this offset on a transient failure instead of always restarting from 0.
            return new InstallSnapshotResponse(currentTerm, true,
                snapshotManager.assembledBytes());
        } catch (Exception e) {
            assemblingSnapshot = false; // assembly failed, allow elections again
            log.warn("InstallSnapshot failed: %s", e.getMessage());
            // Include the assembled size even on failure: if the error occurred after
            // the chunk was durably written, the leader can resume rather than restart.
            return new InstallSnapshotResponse(currentTerm, false,
                snapshotManager.assembledBytes());
        }
    }

    // -----------------------------------------------------------------------
    // Log currency check
    // -----------------------------------------------------------------------

    /** First index this node holds for {@code term}, scanning back from {@code from}. */
    private LogIndex firstIndexOfTerm(LogIndex from, Term term, LogIndex snapIdx) {
        LogIndex first = from;
        while (first.value() - 1 > snapIdx.value()
                && raftLog.entryAt(first.decrement()).term().equals(term)) {
            first = first.decrement();
        }
        return first;
    }

    private boolean isLogUpToDate(Term candidateLastTerm, LogIndex candidateLastIndex) {
        LogEntry myLast = raftLog.lastEntry();
        if (candidateLastTerm.compareTo(myLast.term()) != 0) {
            return candidateLastTerm.compareTo(myLast.term()) > 0;
        }
        return candidateLastIndex.compareTo(myLast.index()) >= 0;
    }

    // -----------------------------------------------------------------------
    // Leader duties
    // -----------------------------------------------------------------------

    private void initializeLeaderState() {
        LogIndex nextIdx = raftLog.lastEntry().index().increment();
        nextIndex.clear();
        matchIndex.clear();
        sendCursor.clear();
        for (NodeId peer : peers) {
            nextIndex.put(peer, nextIdx);
            matchIndex.put(peer, LogIndex.ZERO);
            sendCursor.put(peer, nextIdx);
        }
        // Item 39 — initialize replication state for learners (not in quorum)
        for (NodeId learner : learnerIds) {
            nextIndex.put(learner, nextIdx);
            matchIndex.put(learner, LogIndex.ZERO);
            sendCursor.put(learner, nextIdx);
        }
        // Acks from a previous stint as leader must not satisfy this term's
        // ReadIndex confirmations or CheckQuorum windows.
        peerAckedSendNanos.clear();
        peerAckArrivalNanos.clear();
        snapshotFailureCount.clear();
        snapshotBackoffCycles.clear();
        snapshotResumeOffset.clear();
        currentLeader    = myId;
        leaderSinceNanos = System.nanoTime();
        // This term's read barrier is not yet satisfied: no current-term entry committed.
        leaderCommittedCurrentTerm = false;
        // Issue 247: reset deferred config changes on each new leadership term.
        deferredConfigChanges = new ArrayList<>();
        log.info("node %s became leader for term %d", myId.value(), currentTerm.value());
    }

    private void startHeartbeating() {
        // Fixed DELAY, not fixed rate: after a GC/fsync stall, fixed-rate fires every
        // missed round back-to-back, flooding peers exactly when the node is struggling.
        heartbeatFuture = raftThread.scheduleWithFixedDelay(
            this::sendHeartbeats, 0, heartbeatIntervalMs, TimeUnit.MILLISECONDS);
        // Liveness pinger (Issue 267): a separate lane that sends empty AppendEntries
        // using only volatile state, so follower election timers are reset even when the
        // raft thread is blocked on a WAL fsync. Duplicate AEs are harmless — a follower
        // that receives both the ping and the real heartbeat simply applies the second one
        // without side-effects (it already recognises the leader).
        livenessFuture = heartbeatLane.scheduleWithFixedDelay(
            this::sendLivenessPings, 0, heartbeatIntervalMs, TimeUnit.MILLISECONDS);
    }

    private void stopHeartbeating() {
        if (heartbeatFuture != null) {
            heartbeatFuture.cancel(false);
            heartbeatFuture = null;
        }
        if (livenessFuture != null) {
            livenessFuture.cancel(false);
            livenessFuture = null;
        }
    }

    /**
     * Liveness ping sent from the dedicated {@link #heartbeatLane} (Issue 267).
     * Reads ONLY volatile/immutable/thread-safe state so it never races with the
     * raft thread. The sole purpose is to ensure follower election timers are reset
     * even when the raft thread is blocked on a WAL fsync. Followers recognise the
     * leader (reset their timer) on the first field checks in handleAppendEntries —
     * before any log consistency work — so even a "failed" consistency reply still
     * prevents a spurious election.
     *
     * <p>Responses carrying a higher term are processed on the raft thread to keep
     * all term/role mutation on its owning thread.
     */
    private void sendLivenessPings() {
        if (role != LEADER) {
            return; // volatile read
        }
        Term     term     = currentTerm;         // volatile
        LogIndex lastIdx  = cachedLastLogIndex;  // volatile
        Term     lastTerm = cachedLastLogTerm;   // volatile
        LogIndex ci       = commitIndex;         // volatile
        for (NodeId peer : peers) {              // immutable
            RpcChannel channel = rpcChannels.get(peer); // immutable map
            if (channel == null) {
                continue;
            }
            AppendEntriesRequest req = new AppendEntriesRequest(
                term, myId, lastIdx, lastTerm, List.of(), ci);
            rpcsSentTotal.increment(); // atomic counter, safe from any thread
            channel.send(
                    MessageType.APPEND_ENTRIES_REQUEST,
                    AppendEntriesCodec.encodeRequest(req),
                    frame -> AppendEntriesCodec.decodeResponse(frame.body()))
                .thenAcceptAsync(resp -> {
                    // Step down if we discover a higher term. This is the only
                    // mutation and it must run on the raft thread.
                    if (resp.term().compareTo(currentTerm) > 0) {
                        raftThread.execute(() -> {
                            if (resp.term().compareTo(currentTerm) > 0) {
                                currentTerm = resp.term();
                                votedFor    = null;
                                persistTermAndVote();
                                transitionTo(FOLLOWER);
                            }
                        });
                    }
                }, raftThread)
                .exceptionally(ex -> null); // ping failures are ignored
        }
    }

    private void sendHeartbeats() {
        // This runs via scheduleAtFixedRate: if it ever throws, the executor
        // silently cancels all future executions and the leader stops sending
        // heartbeats, triggering needless elections. Never let an exception escape.
        try {
            if (role != LEADER) {
                stopHeartbeating();
                return;
            }
            if (checkQuorumLost()) {
                log.warn("node %s lost contact with a quorum — stepping down (CheckQuorum)",
                    myId.value());
                transitionTo(FOLLOWER);
                return;
            }
            expirePendingCommits();
            for (NodeId peer : peers) {
                replicateTo(peer);
            }
            // Item 39 — also replicate to learners (non-voting, not counted in quorum)
            for (NodeId learner : learnerIds) {
                replicateTo(learner);
            }
        } catch (RuntimeException e) {
            log.warn("heartbeat round failed: %s", e.getMessage());
        }
    }

    /**
     * CheckQuorum: a leader that has not heard an ack from a quorum within an
     * election timeout has almost certainly been partitioned away and a new leader
     * elected on the other side. Stepping down proactively stops it from accepting
     * doomed writes and from serving ReadIndex confirmations off stale acks.
     * A grace period of one election timeout after winning lets the first acks arrive.
     */
    private boolean checkQuorumLost() {
        if (peers.isEmpty()) {
            return false; // single-node cluster is always its own quorum
        }
        long now        = System.nanoTime();
        long windowNs   = TimeUnit.MILLISECONDS.toNanos(electionTimeoutMaxMs);
        if (now - leaderSinceNanos <= windowNs) {
            return false;
        }
        int reachable = 1; // self
        for (NodeId peer : peers) {
            Long ack = peerAckArrivalNanos.get(peer);
            if (ack != null && now - ack <= windowNs) {
                reachable++;
            }
        }
        int quorum = (voters.size() + 1) / 2 + 1;
        return reachable < quorum;
    }

    /** Fail pending client writes that have outlived {@link #PENDING_COMMIT_TTL_NANOS}. */
    private void expirePendingCommits() {
        if (pendingCommits.isEmpty()) {
            return;
        }
        long now = System.nanoTime();
        Iterator<Map.Entry<LogIndex, CompletableFuture<CommitResult>>> it =
            pendingCommits.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<LogIndex, CompletableFuture<CommitResult>> e = it.next();
            Long start = pendingStartNanos.get(e.getKey());
            if (start != null && now - start > PENDING_COMMIT_TTL_NANOS) {
                it.remove();
                pendingCommitTerms.remove(e.getKey());
                pendingStartNanos.remove(e.getKey());
                pendingResults.remove(e.getKey());
                e.getValue().completeExceptionally(new TimeoutException(
                    "entry " + e.getKey().value() + " not committed within "
                        + TimeUnit.NANOSECONDS.toSeconds(PENDING_COMMIT_TTL_NANOS) + "s"));
            }
        }
    }

    // -----------------------------------------------------------------------
    // Replication
    // -----------------------------------------------------------------------

    private void replicateTo(NodeId peer) {
        RpcChannel channel = rpcChannels.get(peer);
        if (channel == null) {
            return;
        }

        // A chunked snapshot transfer to this peer is in progress — don't interleave
        // AppendEntries (which would race with the follower's snapshot assembly).
        if (snapshotInFlight.contains(peer)) {
            return;
        }
        // An AppendEntries is already in flight to this peer; skip to avoid sending
        // duplicate batches every heartbeat tick while waiting for the response.
        if (appendInFlight.contains(peer)) {
            return;
        }

        // Use sendCursor (Issue 248): the optimistic send position, decoupled from the
        // ack-confirmed nextIndex. On success we advance both; on failure we reset
        // sendCursor to nextIndex so the retry sends exactly what the follower needs.
        LogIndex next = sendCursor.getOrDefault(peer,
            nextIndex.getOrDefault(peer, raftLog.lastEntry().index().increment()));

        LogIndex leaderLast = raftLog.lastEntry().index();
        if (next.compareTo(leaderLast.increment()) > 0) {
            next = leaderLast.increment();
            sendCursor.put(peer, next);
        }

        // If the peer needs entries that have been compacted into our snapshot, send it —
        // unless we are in a failure-backoff window for this peer (disk-full, network error,
        // repeated CRC failure). Decrement the countdown on each heartbeat cycle.
        LogIndex snapIdx = raftLog.snapshotIndex();
        if (snapshotManager != null && snapIdx.value() > 0 && next.value() <= snapIdx.value()) {
            Integer remaining = snapshotBackoffCycles.get(peer);
            if (remaining != null && remaining > 0) {
                snapshotBackoffCycles.put(peer, remaining - 1);
                return; // skip this heartbeat for the troubled peer
            }
            sendSnapshotTo(peer);
            return;
        }

        LogIndex prevIdx = new LogIndex(next.value() - 1);
        LogEntry prev    = raftLog.entryAt(prevIdx);

        int window = peerWindow.getOrDefault(peer, MAX_BATCH_SIZE);
        List<LogEntry> batch = limitBatchBytes(raftLog.entriesFrom(next, window));

        Term capturedTerm = currentTerm;

        AppendEntriesRequest req = new AppendEntriesRequest(
            capturedTerm, myId, prev.index(), prev.term(), batch, commitIndex);

        appendInFlight.add(peer);
        rpcsSentTotal.increment();
        long sendNanos = System.nanoTime();
        channel.send(
                MessageType.APPEND_ENTRIES_REQUEST,
                AppendEntriesCodec.encodeRequest(req),
                frame -> AppendEntriesCodec.decodeResponse(frame.body()))
            .thenAcceptAsync(resp -> onReplicationResponse(peer, resp, capturedTerm, sendNanos),
                raftThread)
            .exceptionally(ex -> {
                // Throttled: during a partition this fires every heartbeat per peer —
                // hundreds of identical lines per second without rate limiting.
                warnThrottled("repl-" + peer.value(),
                    "replication to %s failed: %s", peer.value(), ex.getMessage());
                raftThread.execute(() -> {
                    appendInFlight.remove(peer);
                    peerWindow.compute(peer, (k, w) -> Math.max((w == null ? MAX_BATCH_SIZE : w) / 2, 1));
                });
                return null;
            });
    }

    /**
     * Trims a candidate batch so its encoded size stays under {@link #MAX_BATCH_BYTES},
     * guaranteeing the AppendEntries frame fits within the protocol limit. Always keeps
     * at least the first entry so replication can still make progress on a single large
     * entry.
     *
     * <p>If even a single entry would exceed {@link Frame#MAX_BODY_LEN} once framed
     * (including AppendEntries header overhead), it is dropped and an error is logged —
     * sending it would produce an unencodeable frame that permanently stalls replication
     * for all subsequent entries.
     */
    private List<LogEntry> limitBatchBytes(List<LogEntry> entries) {
        if (entries.isEmpty()) {
            return entries;
        }
        // Enforce the absolute frame-size ceiling on the lead entry.
        LogEntry first = entries.get(0);
        long firstSize = (long) first.payloadLength() + ENTRY_HEADER_BYTES + APPEND_ENTRIES_OVERHEAD;
        if (firstSize > Frame.MAX_BODY_LEN) {
            log.error("entry at index %d (%d bytes) exceeds frame limit (%d) — dropping to"
                + " prevent permanent replication stall",
                first.index().value(), first.payloadLength(), Frame.MAX_BODY_LEN);
            return entries.size() == 1 ? List.of() : limitBatchBytes(entries.subList(1, entries.size()));
        }
        if (entries.size() == 1) {
            return entries;
        }
        long total = 0;
        int count = 0;
        for (LogEntry e : entries) {
            long size = (long) e.payloadLength() + ENTRY_HEADER_BYTES;
            if (count > 0 && total + size > MAX_BATCH_BYTES) {
                break;
            }
            total += size;
            count++;
        }
        return count == entries.size() ? entries : entries.subList(0, count);
    }

    private void sendSnapshotTo(NodeId peer) {
        if (snapshotInFlight.contains(peer)) {
            return; // already streaming to this peer
        }

        SnapshotMetadata snap;
        long totalSize;
        try {
            snap = snapshotManager.latestSnapshot();
            if (snap == null) {
                return;
            }
            totalSize = snapshotManager.rawSize(snap);
        } catch (Exception e) {
            log.warn("failed to read snapshot metadata for %s: %s", peer.value(), e.getMessage());
            return;
        }

        snapshotInFlight.add(peer);
        // Resume from the offset the follower reported it has assembled, if any.
        // Avoids restarting the entire transfer after a transient chunk failure.
        long resumeOffset = snapshotResumeOffset.getOrDefault(peer, 0L);
        if (resumeOffset >= totalSize) {
            resumeOffset = 0; // stale resume hint (snapshot rotated) — start fresh
            snapshotResumeOffset.remove(peer);
        }
        // Issue 206: pre-compute the snapshot HMAC so we can include it in the final chunk.
        byte[] snapHmac = null;
        String secret = clusterSecret;
        if (secret != null) {
            try {
                snapHmac = computeFileHmac(snap.path(), secret);
            } catch (Exception e) {
                log.warn("failed to compute snapshot HMAC for %s: %s", peer.value(), e.getMessage());
                // Proceed without HMAC — follower will log a warning but not reject.
            }
        }
        streamSnapshotChunk(peer, snap, totalSize, resumeOffset, currentTerm, snapHmac);
    }

    /**
     * Send one snapshot chunk and, on a successful ack, recurse to send the next.
     * The chunks are streamed sequentially so the follower assembles them in order.
     * Each chunk is read from the snapshot file on demand — the whole snapshot is
     * never materialized in heap, so several lagging followers cost no extra memory.
     */
    private void streamSnapshotChunk(NodeId peer, SnapshotMetadata snap,
                                     long totalSize, long offset, Term capturedTerm,
                                     byte[] snapshotHmac) {
        RpcChannel channel = rpcChannels.get(peer);
        if (channel == null) {
            snapshotInFlight.remove(peer);
            return;
        }

        byte[] chunk;
        try {
            chunk = snapshotManager.readChunk(snap, offset, SNAPSHOT_CHUNK_BYTES);
        } catch (IOException e) {
            // Snapshot file vanished (replaced by a newer one) or disk error — abandon;
            // a later heartbeat restarts the transfer from the current latest snapshot.
            log.warn("failed to read snapshot chunk for %s: %s", peer.value(), e.getMessage());
            snapshotInFlight.remove(peer);
            return;
        }
        long end = offset + chunk.length;
        boolean done = end >= totalSize;

        // Issue 206: include the pre-computed HMAC only in the final chunk so the
        // follower can verify integrity of the complete assembled snapshot file.
        InstallSnapshotRequest req = new InstallSnapshotRequest(
            capturedTerm, myId,
            snap.lastIncludedIndex(), snap.lastIncludedTerm(),
            (int) offset, chunk, done, done ? snapshotHmac : null);

        rpcsSentTotal.increment();
        long sendNanos = System.nanoTime();
        channel.send(
                MessageType.INSTALL_SNAPSHOT_REQUEST,
                InstallSnapshotCodec.encodeRequest(req),
                frame -> InstallSnapshotCodec.decodeResponse(frame.body()),
                SNAPSHOT_RPC_TIMEOUT_MS)
            .thenAcceptAsync(
                resp -> onSnapshotChunkResponse(peer, resp, capturedTerm, snap, totalSize,
                    end, done, sendNanos, snapshotHmac),
                raftThread)
            .exceptionally(ex -> {
                warnThrottled("snap-" + peer.value(),
                    "snapshot chunk to %s failed: %s", peer.value(), ex.getMessage());
                raftThread.execute(() -> snapshotInFlight.remove(peer));
                return null;
            });
    }

    private void onSnapshotChunkResponse(NodeId peer, InstallSnapshotResponse resp,
                                         Term reqTerm, SnapshotMetadata snap,
                                         long totalSize, long nextOffset, boolean wasFinal,
                                         long sendNanos, byte[] snapshotHmac) {
        if (resp.term().compareTo(currentTerm) > 0) {
            currentTerm = resp.term();
            votedFor    = null;
            persistTermAndVote();
            snapshotInFlight.remove(peer);
            transitionTo(FOLLOWER);
            return;
        }
        if (role != LEADER || !currentTerm.equals(reqTerm)) {
            snapshotInFlight.remove(peer);
            return;
        }

        if (!resp.success()) {
            snapshotInFlight.remove(peer);
            snapshotSendFailuresTotal.increment();
            // Store the follower's assembled offset so the next retry can resume from
            // there instead of restarting the whole transfer.
            if (resp.assembledBytes() > 0) {
                snapshotResumeOffset.put(peer, resp.assembledBytes());
            }
            int failures = snapshotFailureCount.merge(peer, 1, Integer::sum);
            if (failures >= SNAPSHOT_FAILURE_THRESHOLD) {
                // Back off exponentially: skip a number of heartbeat cycles proportional
                // to the failure count so a follower with a full or broken disk doesn't
                // cause the leader to re-stream a 1 GiB snapshot on every heartbeat.
                int backoff = Math.min(failures * 2, SNAPSHOT_BACKOFF_MAX_CYCLES);
                snapshotBackoffCycles.put(peer, backoff);
                log.warn("snapshot install to %s failed %d consecutive times — backing off %d heartbeat cycles",
                    peer.value(), failures, backoff);
            } else {
                log.warn("snapshot install to %s rejected (failure %d); will retry (resume at byte %d)",
                    peer.value(), failures, resp.assembledBytes());
            }
            return;
        }

        // Every successful chunk ack proves the follower still recognises this leader in
        // this term — count it for ReadIndex/CheckQuorum freshness, not just the final one.
        recordPeerAck(peer, sendNanos);
        checkReadConfirmations();

        if (wasFinal) {
            snapshotInFlight.remove(peer);
            snapshotFailureCount.remove(peer);
            snapshotBackoffCycles.remove(peer);
            snapshotResumeOffset.remove(peer);
            LogIndex snapIdx = snap.lastIncludedIndex();
            // Apply the same monotonic-max guard used in onReplicationResponse: a stale
            // snapshot-ack (e.g. from a transfer initiated before normal replication
            // caught up) must not regress matchIndex and stall commit advancement.
            LogIndex curMatch = matchIndex.getOrDefault(peer, LogIndex.ZERO);
            if (snapIdx.compareTo(curMatch) > 0) {
                LogIndex newNext = snapIdx.increment();
                matchIndex.put(peer, snapIdx);
                nextIndex.put(peer, newNext);
                // Advance sendCursor to match so replicateTo doesn't fall below the
                // snapshot boundary and re-trigger snapshot streaming (Issue 248).
                LogIndex curCursor = sendCursor.getOrDefault(peer, newNext);
                if (newNext.compareTo(curCursor) > 0) {
                    sendCursor.put(peer, newNext);
                }
            }
            advanceCommitIndex();
            // Resume normal replication if the peer still trails the log.
            LogIndex confirmedNext = nextIndex.getOrDefault(peer, LogIndex.ONE);
            if (confirmedNext.compareTo(raftLog.lastEntry().index()) <= 0) {
                replicateTo(peer);
            }
        } else {
            // Throttle (item 108): pace the next chunk so streaming stays under the
            // configured bytes/sec budget and cannot starve heartbeats on the same link.
            long delayMs = snapshotChunkPacingDelayMs(sendNanos);
            if (delayMs <= 0) {
                streamSnapshotChunk(peer, snap, totalSize, nextOffset, reqTerm, snapshotHmac);
            } else {
                try {
                    raftThread.schedule(() -> {
                        // Re-check on the raft thread: leadership/term may have changed
                        // during the pacing delay, and the transfer may have been aborted.
                        if (role == LEADER && currentTerm.equals(reqTerm)
                                && snapshotInFlight.contains(peer)) {
                            streamSnapshotChunk(peer, snap, totalSize, nextOffset, reqTerm, snapshotHmac);
                        }
                    }, delayMs, TimeUnit.MILLISECONDS);
                } catch (RejectedExecutionException ignored) {
                    snapshotInFlight.remove(peer); // scheduler shutting down
                }
            }
        }
    }

    /**
     * Pacing delay (ms) to wait before sending the next snapshot chunk so streaming honors
     * {@link #snapshotMaxBytesPerSec}. Returns 0 when unlimited or when enough time has
     * already elapsed since the previous chunk was sent (e.g. a slow RTT already paced us).
     */
    long snapshotChunkPacingDelayMs(long lastChunkSendNanos) {
        long rate = snapshotMaxBytesPerSec;
        if (rate <= 0) {
            return 0; // unlimited
        }
        long requiredIntervalMs = (long) SNAPSHOT_CHUNK_BYTES * 1000L / rate;
        long elapsedMs = (System.nanoTime() - lastChunkSendNanos) / 1_000_000L;
        long delay = requiredIntervalMs - elapsedMs;
        return Math.max(0, delay);
    }

    private void onReplicationResponse(NodeId peer, AppendEntriesResponse resp,
                                       Term reqTerm, long sendNanos) {
        appendInFlight.remove(peer);
        if (resp.term().compareTo(currentTerm) > 0) {
            currentTerm = resp.term();
            votedFor    = null;
            persistTermAndVote();
            transitionTo(FOLLOWER);
            return;
        }

        if (role != LEADER || !currentTerm.equals(reqTerm)) {
            return;
        }

        if (resp.success()) {
            recordPeerAck(peer, sendNanos);
            checkReadConfirmations();
            LogIndex newMatch = resp.matchIndex();
            // Clamp to our own last index. matchIndex is follower-reported; a value
            // beyond the leader's log (corrupt response, divergent follower) would
            // poison advanceCommitIndex into dereferencing a nonexistent entry.
            LogIndex leaderLast = raftLog.lastEntry().index();
            if (newMatch.compareTo(leaderLast) > 0) {
                log.warn("peer %s reported matchIndex %d beyond leader last %d — clamping",
                    peer.value(), newMatch.value(), leaderLast.value());
                newMatch = leaderLast;
            }
            LogIndex curMatch = matchIndex.getOrDefault(peer, LogIndex.ZERO);
            if (newMatch.compareTo(curMatch) > 0) {
                matchIndex.put(peer, newMatch);
                nextIndex.put(peer, newMatch.increment());
                // Keep sendCursor at least as far as the confirmed nextIndex so a
                // successful ack never causes the cursor to fall behind (Issue 248).
                LogIndex confirmedNext = newMatch.increment();
                LogIndex curCursor = sendCursor.getOrDefault(peer, confirmedNext);
                if (confirmedNext.compareTo(curCursor) > 0) {
                    sendCursor.put(peer, confirmedNext);
                }
            }
            advanceCommitIndex();
            peerWindow.compute(peer, (k, w) -> Math.min((w == null ? MAX_BATCH_SIZE : w) + 1, MAX_BATCH_SIZE));

            LogIndex peerNext = sendCursor.getOrDefault(peer, raftLog.lastEntry().index().increment());
            if (peerNext.compareTo(raftLog.lastEntry().index()) <= 0) {
                replicateTo(peer);
            }
        } else {
            LogIndex current = nextIndex.getOrDefault(peer, LogIndex.ONE);
            if (resp.conflictTerm().value() > 0) {
                // Fast backup: jump past the follower's whole conflicting term instead
                // of stepping back one index per round-trip.
                LogIndex lastOfTerm = lastIndexOfTerm(resp.conflictTerm());
                LogIndex target = lastOfTerm != null
                    ? lastOfTerm.increment()          // we share that term up to here
                    : resp.conflictFirstIndex();      // we never had that term — skip it all
                if (target.value() < 1) {
                    target = LogIndex.ONE;
                }
                // Always make progress even if the hint is useless.
                if (target.compareTo(current) >= 0) {
                    target = current.value() > 1 ? current.decrement() : LogIndex.ONE;
                }
                nextIndex.put(peer, target);
            } else {
                LogIndex hint = resp.matchIndex().increment();
                if (hint.compareTo(current) < 0) {
                    nextIndex.put(peer, hint);
                } else if (current.value() > 1) {
                    nextIndex.put(peer, current.decrement());
                }
            }
            // Reset sendCursor to match the updated nextIndex on failure so the retry
            // sends precisely what the follower needs without an optimistic overshoot.
            sendCursor.put(peer, nextIndex.getOrDefault(peer, LogIndex.ONE));
            peerWindow.compute(peer, (k, w) -> Math.max((w == null ? MAX_BATCH_SIZE : w) / 2, 1));
            replicateTo(peer);
        }
    }

    /** Last index in our log whose entry has {@code term}, or null if none (above the snapshot). */
    private LogIndex lastIndexOfTerm(Term term) {
        LogIndex snapIdx = raftLog.snapshotIndex();
        for (LogIndex i = raftLog.lastEntry().index();
             i.value() > snapIdx.value(); i = i.decrement()) {
            Term t = raftLog.entryAt(i).term();
            if (t.equals(term)) {
                return i;
            }
            if (t.compareTo(term) < 0) {
                return null; // terms decrease monotonically going back — not present
            }
        }
        return null;
    }

    /** Log a warning for {@code key} at most once per {@link #WARN_INTERVAL_NANOS}. */
    private void warnThrottled(String key, String fmt, Object... args) {
        long now = System.nanoTime();
        Long prev = lastWarnNanos.get(key);
        if (prev == null || now - prev >= WARN_INTERVAL_NANOS) {
            lastWarnNanos.put(key, now);
            log.warn(fmt, args);
        }
    }

    /**
     * Records a successful ack from a peer: wall-clock for monitoring, and the
     * monotonic send/arrival times that ReadIndex and CheckQuorum decide on.
     */
    private void recordPeerAck(NodeId peer, long sendNanos) {
        // Item 117 — capture RTT sample before updating the stored send time.
        long rttNs = System.nanoTime() - sendNanos;
        if (rttNs > 0) {
            ArrayDeque<Long> samples = peerRttSamplesNs.computeIfAbsent(peer, k -> new ArrayDeque<>(20));
            samples.addLast(rttNs);
            while (samples.size() > 20) {
                samples.pollFirst();
            }
            adjustElectionTimeout();
        }
        peerLastSeen.put(peer, System.currentTimeMillis());
        Long prevSent = peerAckedSendNanos.get(peer);
        if (prevSent == null || sendNanos - prevSent > 0) {
            peerAckedSendNanos.put(peer, sendNanos);
        }
        peerAckArrivalNanos.put(peer, System.nanoTime());
    }

    /** Item 117 — recompute P95 RTT across all peers and auto-tune the election min timeout. */
    private void adjustElectionTimeout() {
        // Collect all samples across all peers.
        List<Long> allSamples = new ArrayList<>();
        for (ArrayDeque<Long> samples : peerRttSamplesNs.values()) {
            allSamples.addAll(samples);
        }
        if (allSamples.size() < 3) {
            return; // not enough data yet
        }
        allSamples.sort(null);
        // P95: index = ceil(0.95 * N) - 1
        int p95Idx = Math.max(0, (int) Math.ceil(0.95 * allSamples.size()) - 1);
        long p95Ns = allSamples.get(p95Idx);
        double p95Ms = p95Ns / 1_000_000.0;
        this.p95RttMs = p95Ms;

        // Recommended minimum = max(configured floor, 4× P95 RTT) — gives 4x headroom.
        int recommended = (int) Math.max(electionTimeoutMinMs, Math.ceil(4.0 * p95Ms));
        // Clamp to leave room for at most one heartbeat interval below maxMs.
        int ceiling = Math.max(electionTimeoutMinMs, electionTimeoutMaxMs - heartbeatIntervalMs);
        recommended = Math.min(recommended, ceiling);

        int current = autotunedElectionMinMs > 0 ? autotunedElectionMinMs : electionTimeoutMinMs;
        // Only update if the change is >20% — avoid thrashing the timer.
        if (Math.abs(recommended - current) > current * 0.20) {
            autotunedElectionMinMs = recommended;
            electionTimer.setMinMs(recommended);
            log.info("node %s auto-tuned election min timeout to %d ms (p95RttMs=%.1f)",
                myId.value(), recommended, p95Ms);
        }
    }

    // -----------------------------------------------------------------------
    // Commit index advancement
    // -----------------------------------------------------------------------

    private void advanceCommitIndex() {
        // Delegate quorum evaluation to the pluggable evaluator so that a joint-consensus
        // implementation (item 111) can be swapped in without changing this method.
        LogIndex candidate = quorumEvaluator.highestCommittable(
            raftLog.lastEntry().index(), matchIndex);
        if (candidate.compareTo(commitIndex) <= 0) {
            return;
        }

        // Safety: only commit entries from the current term
        LogIndex snapIdx = raftLog.snapshotIndex();
        if (candidate.value() <= snapIdx.value()) {
            return; // already in snapshot
        }

        if (raftLog.entryAt(candidate).term().equals(currentTerm)) {
            commitIndex = candidate;
            // Item 42 — refresh the leader lease timestamp: a quorum has just confirmed
            // this index, proving this node is still the undisputed leader right now.
            if (leaderLeaseDurationNs > 0) {
                lastQuorumAckNanos = System.nanoTime();
            }
            // First current-term commit lifts the ReadIndex new-leader barrier: every
            // entry at or below this index (including inherited prior-term entries) is
            // now provably committed, so commitIndex becomes a safe read bound.
            if (!leaderCommittedCurrentTerm) {
                leaderCommittedCurrentTerm = true;
                // Issue 247: drain config changes that were deferred pending this barrier.
                if (!deferredConfigChanges.isEmpty()) {
                    List<ConfigChangeCommand.Decoded> deferred = deferredConfigChanges;
                    deferredConfigChanges = new ArrayList<>();
                    for (ConfigChangeCommand.Decoded change : deferred) {
                        try {
                            applyConfigChange(change, commitIndex);
                        } catch (Exception ex) {
                            log.error("node %s failed to apply deferred config change: %s",
                                myId.value(), ex.getMessage());
                        }
                    }
                }
                checkReadConfirmations(); // reads parked on the barrier may now proceed
            }
            applyCommitted();
            completePendingCommits();
        }
    }

    // -----------------------------------------------------------------------
    // Apply, snapshot, and pending-commit bookkeeping
    // -----------------------------------------------------------------------

    private void applyCommitted() {
        int applied = 0;
        while (lastApplied.compareTo(commitIndex) < 0 && applied < MAX_APPLY_BATCH) {
            lastApplied = lastApplied.increment();
            LogEntry entry = raftLog.entryAt(lastApplied);
            // Item 32 — config change entries are consumed by Raft itself, not forwarded to SM.
            if (ConfigChangeCommand.isConfigChange(entry.payloadRaw())) {
                try {
                    // Item 111 — joint consensus commands share the RAFC magic but use action bytes 0x03/0x04.
                    if (JointConsensusConfigChange.isJointCommand(entry.payloadRaw())) {
                        applyJointConsensusChange(entry.payloadRaw(), lastApplied);
                    } else {
                        ConfigChangeCommand.Decoded change = ConfigChangeCommand.decode(entry.payloadRaw());
                        // Issue 247: on the leader, defer activating prior-term config changes
                        // until the current-term barrier is satisfied. Without this a newly
                        // elected leader might use an unconfirmed quorum size before it has
                        // proven the prior-term entry is actually committed (Figure-8 safety).
                        if (role == LEADER && !leaderCommittedCurrentTerm) {
                            deferredConfigChanges.add(change);
                            log.info("node %s deferring config change at index %d until current-term barrier lifts",
                                myId.value(), lastApplied.value());
                        } else {
                            applyConfigChange(change, lastApplied);
                        }
                    }
                } catch (Exception ex) {
                    log.error("node %s failed to apply config change at index %d: %s",
                        myId.value(), lastApplied.value(), ex.getMessage());
                }
                // Config changes don't produce a state-machine result; complete any waiting future.
                if (pendingCommits.containsKey(lastApplied)) {
                    pendingResults.put(lastApplied, null);
                }
            } else if (pendingCommits.containsKey(lastApplied)) {
                // A client is waiting on this entry — capture the apply result
                // (e.g. CAS outcome) so its future can carry it back.
                pendingResults.put(lastApplied, witnessMode ? null
                    : stateMachine.applyWithResult(lastApplied, entry.payloadRaw()));
            } else if (!witnessMode) {
                stateMachine.apply(lastApplied, entry.payloadRaw());
            }
            entriesCommittedTotal.increment();
            trace("{\"event\":\"ENTRY_COMMITTED\",\"index\":" + lastApplied.value()
                + ",\"term\":" + entry.term().value() + "}");
            hlc.tick(System.currentTimeMillis()); // Item 121
            applied++;
            // Periodically durabilize commitIndex so a crash between leader elections
            // doesn't leave prior-term committed entries invisible after restart.
            if (++applyCount % COMMIT_INDEX_PERSIST_INTERVAL == 0) {
                persistTermAndVote();
            }
        }
        maybeSnapshot();
        // Linearizable reads may be waiting for the state machine to catch up to
        // their captured read index — re-check now that lastApplied advanced.
        checkReadConfirmations();
        // If the commit index jumped by more than MAX_APPLY_BATCH (e.g. after a
        // snapshot install or leader fast-catchup), yield the raft thread so
        // heartbeats and RPCs can interleave, then continue applying the remainder.
        if (lastApplied.compareTo(commitIndex) < 0) {
            try {
                raftThread.execute(this::applyCommitted);
            } catch (RejectedExecutionException ignored) {
                // Node is stopping — leave remainder unapplied.
            }
        }
    }

    // -----------------------------------------------------------------------
    // Item 32 — dynamic membership apply and persistence
    // -----------------------------------------------------------------------

    /**
     * Apply a committed membership change. Must be called on the raft thread.
     *
     * <p>ADD_VOTER: adds the peer to {@code peers}, {@code voters}, and {@code rpcChannels}
     * (creating a new channel via {@link #channelFactory} if set). Rebuilds the quorum
     * evaluator. REMOVE_VOTER: tears down the channel, removes from all sets, rebuilds.
     * Self-removal triggers a step-down if we are currently leader.
     */
    private void applyConfigChange(ConfigChangeCommand.Decoded change, LogIndex appliedAt) {
        NodeId targetId = io.kronos.common.model.NodeId.of(change.nodeId());
        if (change.isAdd()) {
            if (targetId.equals(myId)) {
                selfIsVoter = true;
            } else {
                if (!voters.contains(targetId)) {
                    voters.add(targetId);
                    if (!peers.contains(targetId)) {
                        peers.add(targetId);
                    }
                    // Create an outbound channel if we don't already have one.
                    if (!rpcChannels.containsKey(targetId)) {
                        PeerChannelFactory factory = channelFactory;
                        if (factory != null && !change.host().isEmpty() && change.raftPort() > 0) {
                            RpcChannel ch = factory.create(targetId, change.host(), change.raftPort());
                            rpcChannels.put(targetId, ch);
                            ch.connect();
                            log.info("node %s dynamic ADD_VOTER %s at %s:%d (index %d)",
                                myId.value(), targetId.value(), change.host(), change.raftPort(),
                                appliedAt.value());
                        } else {
                            log.warn("node %s ADD_VOTER %s: no channel factory or address missing — "
                                + "outbound channel not created", myId.value(), targetId.value());
                        }
                    }
                    quorumEvaluator = buildQuorumEvaluator(voters);
                    log.info("node %s membership: added voter %s (cluster size now %d)",
                        myId.value(), targetId.value(), voters.size());
                }
            }
        } else if (change.isRemove()) {
            if (targetId.equals(myId)) {
                selfIsVoter = false;
            } else {
                voters.remove(targetId);
                peers.remove(targetId);
                RpcChannel ch = rpcChannels.remove(targetId);
                if (ch != null) {
                    ch.disconnect();
                }
                quorumEvaluator = buildQuorumEvaluator(voters);
                log.info("node %s membership: removed voter %s (cluster size now %d)",
                    myId.value(), targetId.value(), voters.size());
            }
            // If we removed ourselves and are currently leader, step down.
            if (targetId.equals(myId) && role == LEADER) {
                log.info("node %s removed from voter set while leader — stepping down", myId.value());
                transitionTo(FOLLOWER);
            }
        }
        persistMembership();
    }

    // -----------------------------------------------------------------------
    // Item 111 — joint consensus config change apply
    // -----------------------------------------------------------------------

    /**
     * Applies a joint consensus configuration change command (Item 111).
     *
     * <p>JOINT_START: captures C_old and C_new, installs a {@link io.kronos.raft.election.JointConsensusQuorumEvaluator},
     * and adds any new C_new peers to the peer/voter sets (so the leader can replicate to them).</p>
     *
     * <p>JOINT_END: retains only C_new in voters/peers, installs a standard
     * {@link io.kronos.raft.election.MajorityQuorumEvaluator}, and clears the joint-phase flag.</p>
     *
     * <p>Must be called on the raft thread.</p>
     */
    private void applyJointConsensusChange(byte[] cmd, LogIndex appliedAt) {
        byte action = cmd[4];
        if (action == JointConsensusConfigChange.JOINT_START) {
            JointConsensusConfigChange.JointStartDecoded decoded =
                JointConsensusConfigChange.decodeJointStart(cmd);
            jointOldVoters = new java.util.HashSet<>(decoded.oldVoters());
            jointNewVoters = new java.util.HashSet<>(decoded.newVoters());
            inJointConsensus = true;
            // Add C_new members (excluding ourselves) to voters and peers so we can replicate to them
            for (NodeId v : decoded.newVoters()) {
                if (!v.equals(myId)) {
                    if (!voters.contains(v)) voters.add(v);
                    if (!peers.contains(v))  peers.add(v);
                }
            }
            quorumEvaluator = new io.kronos.raft.election.JointConsensusQuorumEvaluator(
                decoded.oldVoters(), decoded.newVoters(), myId);
            selfIsVoter = decoded.newVoters().contains(myId) || decoded.oldVoters().contains(myId);
            persistMembership();
            log.info("node %s JOINT_START at index %d: old=%s new=%s",
                myId.value(), appliedAt.value(), decoded.oldVoters(), decoded.newVoters());
        } else if (action == JointConsensusConfigChange.JOINT_END) {
            JointConsensusConfigChange.JointEndDecoded decoded =
                JointConsensusConfigChange.decodeJointEnd(cmd);
            // Remove nodes not in C_new (excluding ourselves)
            Set<NodeId> toRemove = new java.util.HashSet<>(voters);
            Set<NodeId> newVotersNoSelf = new java.util.HashSet<>(decoded.newVoters());
            newVotersNoSelf.remove(myId);
            toRemove.removeAll(newVotersNoSelf);
            for (NodeId v : toRemove) {
                voters.remove(v);
                peers.remove(v);
                RpcChannel ch = rpcChannels.remove(v);
                if (ch != null) ch.disconnect();
            }
            // Ensure all C_new (except ourselves) are in voters
            voters.addAll(newVotersNoSelf);
            inJointConsensus = false;
            jointOldVoters   = null;
            jointNewVoters   = null;
            quorumEvaluator  = buildQuorumEvaluator(voters);
            selfIsVoter = decoded.newVoters().contains(myId);
            persistMembership();
            log.info("node %s JOINT_END at index %d: new cluster=%s",
                myId.value(), appliedAt.value(), decoded.newVoters());
            // Step down if we were removed from the cluster
            if (!selfIsVoter && role == LEADER) {
                log.info("node %s removed from voter set by JOINT_END — stepping down", myId.value());
                transitionTo(FOLLOWER);
            }
        } else {
            log.warn("node %s unknown joint consensus action byte 0x%02X at index %d",
                myId.value(), action & 0xFF, appliedAt.value());
        }
    }

    /** Membership meta file: simple binary format storing the current voter set. */
    private static final String MEMBERSHIP_META_FILE = "membership.meta";
    /** Magic for membership.meta: "KMBR" */
    private static final int MEMBERSHIP_MAGIC = 0x4B4D4252;

    /** Persist the current voter set to {@code dataDir/membership.meta}. Raft-thread-only. */
    void persistMembership() {
        Path tmp = dataDir.resolve(MEMBERSHIP_META_FILE + ".tmp");
        Path dst = dataDir.resolve(MEMBERSHIP_META_FILE);
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream dos = new DataOutputStream(baos);
            dos.writeInt(MEMBERSHIP_MAGIC);
            Set<NodeId> allVoters = new java.util.HashSet<>(voters);
            if (selfIsVoter) {
                allVoters.add(myId);
            }
            dos.writeInt(allVoters.size());
            for (NodeId v : allVoters) {
                dos.writeUTF(v.value());
            }
            dos.flush();
            byte[] payload = baos.toByteArray();
            // CRC32 footer
            int crc = (int) io.kronos.common.util.CRC32Util.compute(payload);
            ByteArrayOutputStream full = new ByteArrayOutputStream(payload.length + 4);
            full.write(payload);
            new DataOutputStream(full).writeInt(crc);
            byte[] bytes = full.toByteArray();
            Files.write(tmp, bytes);
            Files.move(tmp, dst, StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            log.warn("node %s failed to persist membership: %s", myId.value(), e.getMessage());
        }
    }

    /**
     * Load the voter set from {@code dataDir/membership.meta} if it exists.
     * Called during construction before the raft thread starts.
     * Returns the loaded voter set, or {@code null} if the file is absent or corrupt.
     */
    public static Set<NodeId> loadMembership(Path dataDir) {
        Path file = dataDir.resolve(MEMBERSHIP_META_FILE);
        if (!Files.exists(file)) {
            return null;
        }
        try {
            byte[] bytes = Files.readAllBytes(file);
            if (bytes.length < 8) {
                return null; // too short
            }
            // Verify CRC: last 4 bytes are CRC of preceding content.
            byte[] payload = Arrays.copyOf(bytes, bytes.length - 4);
            int stored = new DataInputStream(
                new ByteArrayInputStream(bytes, bytes.length - 4, 4)).readInt();
            int actual = (int) io.kronos.common.util.CRC32Util.compute(payload);
            if (stored != actual) {
                return null; // corrupt
            }
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(payload));
            int magic = dis.readInt();
            if (magic != MEMBERSHIP_MAGIC) {
                return null;
            }
            int count = dis.readInt();
            if (count < 0 || count > 1_000) {
                return null;
            }
            Set<NodeId> result = new HashSet<>();
            for (int i = 0; i < count; i++) {
                result.add(io.kronos.common.model.NodeId.of(dis.readUTF()));
            }
            return result;
        } catch (IOException e) {
            return null;
        }
    }

    private void maybeSnapshot() {
        if (witnessMode || snapshotManager == null) {
            return;
        }
        if (!(stateMachine instanceof SnapshotableStateMachine sm)) {
            return;
        }
        boolean countTriggered = raftLog.size() >= snapshotThreshold;
        boolean bytesTriggered = snapshotThresholdBytes > 0
            && raftLog.sizeBytes() >= snapshotThresholdBytes;
        if (!countTriggered && !bytesTriggered) {
            return;
        }
        if (snapshotSaveInFlight) {
            return; // one snapshot at a time
        }
        // Back off after consecutive failures: count down apply batches before retrying.
        // Without backoff a persistent failure (full disk, permission error) re-serializes
        // the whole store on every apply batch — CPU and raft-thread time wasted, with
        // WAL growth continuing unchecked and no operator signal after the first warning.
        if (snapshotRetryCountdown > 0) {
            snapshotRetryCountdown--;
            return;
        }

        // Serialize on the raft thread (state must be a consistent point-in-time
        // copy), but write+fsync — the part that stalls heartbeats long enough to
        // trigger spurious elections on a large store — on the background writer.
        //
        // Issue 241 invariant: the snapshot serialization (takeSnapshot) and the index
        // it is labelled with (lastApplied) must be captured atomically with respect to
        // the apply loop. Both run on the raft thread so no interleaving is possible
        // today, but this comment is the explicit contract that must be maintained if
        // the threading model changes (e.g. Issue 208 moves apply off the raft thread).
        // Any future apply-off-thread refactor MUST fence the apply loop during capture
        // and assert state.index == lastApplied at the point of takeSnapshot().
        byte[]   state;
        LogIndex snapIdx;
        Term     snapTerm;
        try {
            // takeSnapshot and lastApplied are both on the raft thread — atomic.
            snapIdx  = lastApplied;
            state    = wrapSnapshotWithMembership(sm.takeSnapshot());
            // Double-check the invariant: if lastApplied changed during takeSnapshot(),
            // the snapshot content would not match its declared index, corrupting recovery.
            if (!lastApplied.equals(snapIdx)) {
                log.warn("snapshot/index atomicity violation: lastApplied moved from %d to %d "
                    + "during takeSnapshot() — discarding stale snapshot",
                    snapIdx.value(), lastApplied.value());
                return;
            }
            snapTerm = raftLog.entryAt(snapIdx).term();
        } catch (RuntimeException e) {
            log.warn("snapshot serialization failed: %s", e.getMessage());
            return;
        }
        snapshotSaveInFlight = true;
        try {
            snapshotWriter.execute(() -> {
                try {
                    snapshotManager.save(snapIdx, snapTerm, state);
                    raftThread.execute(() -> {
                        snapshotSaveInFlight = false;
                        snapshotLocalFailures = 0; // reset after success
                        // A leader-streamed snapshot may have been installed meanwhile;
                        // never move the compaction boundary backwards.
                        if (snapIdx.compareTo(raftLog.snapshotIndex()) > 0) {
                            raftLog.resetToSnapshot(snapIdx, snapTerm);
                            cachedLogSize      = raftLog.size();
                            cachedLogSizeBytes = raftLog.sizeBytes();
                            cachedLastLogIndex = raftLog.lastEntry().index();
                            cachedLastLogTerm  = raftLog.lastEntry().term();
                            log.info("node %s snapshotted at index %d (log compacted)",
                                myId.value(), snapIdx.value());
                        }
                    });
                } catch (Exception e) {
                    log.warn("snapshot save failed: %s", e.getMessage());
                    try {
                        raftThread.execute(() -> {
                            snapshotSaveInFlight = false;
                            // Exponential backoff: wait 2^failures apply-batches before the next
                            // attempt (capped at 64) so a persistent failure does not re-serialize
                            // the entire store and stall heartbeats on every apply batch.
                            snapshotLocalFailures = Math.min(snapshotLocalFailures + 1, 6);
                            snapshotRetryCountdown = 1 << snapshotLocalFailures;
                            log.warn("snapshot will not be retried for %d apply batches (failure #%d)",
                                snapshotRetryCountdown, snapshotLocalFailures);
                        });
                    } catch (RejectedExecutionException ignored) {
                        // node stopping
                    }
                }
            });
        } catch (RejectedExecutionException e) {
            snapshotSaveInFlight = false; // writer shut down — node stopping
        }
    }

    private void completePendingCommits() {
        pendingCommits.entrySet().removeIf(e -> {
            LogIndex idx = e.getKey();
            if (idx.compareTo(commitIndex) <= 0) {
                Term pendingTerm = pendingCommitTerms.remove(idx);
                // Safety check: the committed entry must belong to the same term as the
                // client's append. A mismatch means this index was truncated and reused
                // by a different leader — completing the future would tell the client
                // their write succeeded when a different command was actually committed.
                if (pendingTerm != null) {
                    LogIndex snapIdx = raftLog.snapshotIndex();
                    if (idx.value() > snapIdx.value()) {
                        Term committedTerm = raftLog.entryAt(idx).term();
                        if (!committedTerm.equals(pendingTerm)) {
                            log.warn("index %d committed with term %d but pending future was "
                                + "registered under term %d — failing future to prevent false success",
                                idx.value(), committedTerm.value(), pendingTerm.value());
                            pendingStartNanos.remove(idx);
                            pendingResults.remove(idx);
                            e.getValue().completeExceptionally(
                                new NotLeaderException(currentLeader));
                            return true;
                        }
                    }
                }
                Long startNs = pendingStartNanos.remove(idx);
                if (startNs != null) {
                    commitLatencyMs.observe((System.nanoTime() - startNs) / 1_000_000.0);
                }
                e.getValue().complete(
                    new CommitResult(idx, pendingResults.remove(idx)));
                return true;
            }
            return false;
        });
    }

    private void failPendingCommits() {
        // Issue 207: also fail any entries that were buffered but not yet flushed.
        if (!pendingBatch.isEmpty()) {
            NotLeaderException ex = new NotLeaderException(currentLeader);
            for (CompletableFuture<CommitResult> f : pendingBatchFutures) {
                if (!f.isDone()) {
                    f.completeExceptionally(ex);
                }
            }
            pendingBatch.clear();
            pendingBatchFutures.clear();
            pendingBatchNanos.clear();
            batchFlushScheduled = false;
        }
        if (pendingCommits.isEmpty()) {
            return;
        }
        NotLeaderException ex = new NotLeaderException(currentLeader);
        pendingCommits.values().forEach(f -> f.completeExceptionally(ex));
        pendingCommits.clear();
        pendingCommitTerms.clear();
        pendingStartNanos.clear();
        pendingResults.clear();
    }

    // -----------------------------------------------------------------------
    // Issue 245 — snapshot membership envelope
    // -----------------------------------------------------------------------

    /**
     * Wraps the SM snapshot bytes in an envelope that includes the current voter set.
     * Format: [4] RAFT_SNAP_MAGIC | [4] voterCount | [voterCount × writeUTF(nodeId)]
     *         | [4] innerLen | [innerLen bytes of SM snapshot].
     */
    private byte[] wrapSnapshotWithMembership(byte[] innerState) {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream dos = new DataOutputStream(baos);
            dos.writeInt(RAFT_SNAP_MAGIC);
            Set<NodeId> snap = new HashSet<>(voters);
            snap.add(myId);
            dos.writeInt(snap.size());
            for (NodeId v : snap) {
                dos.writeUTF(v.value());
            }
            dos.writeInt(innerState.length);
            dos.write(innerState);
            dos.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("wrapSnapshotWithMembership failed", e);
        }
    }

    /**
     * Attempts to unwrap a membership envelope. Returns null if the bytes do not
     * start with {@link #RAFT_SNAP_MAGIC} (legacy snapshot — caller uses as-is).
     */
    private static UnwrappedSnapshot tryUnwrapSnapshot(byte[] bytes) {
        if (bytes.length < 4) return null;
        try {
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(bytes));
            int magic = dis.readInt();
            if (magic != RAFT_SNAP_MAGIC) return null;
            int voterCount = dis.readInt();
            if (voterCount < 0 || voterCount > 1000) return null;
            Set<NodeId> voters = new HashSet<>();
            for (int i = 0; i < voterCount; i++) {
                voters.add(NodeId.of(dis.readUTF()));
            }
            int innerLen = dis.readInt();
            if (innerLen < 0) return null;
            byte[] smBytes = dis.readNBytes(innerLen);
            return new UnwrappedSnapshot(voters, smBytes);
        } catch (IOException e) {
            return null; // malformed — treat as legacy
        }
    }

    // -----------------------------------------------------------------------
    // Issue 206 — snapshot HMAC helpers
    // -----------------------------------------------------------------------

    /** Compute HMAC-SHA256 of a file without loading it entirely into memory. */
    private static byte[] computeFileHmac(Path file, String secret) throws Exception {
        javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSHA256");
        mac.init(new javax.crypto.spec.SecretKeySpec(
            secret.getBytes(java.nio.charset.StandardCharsets.UTF_8), "HmacSHA256"));
        byte[] buf = new byte[SNAPSHOT_CHUNK_BYTES];
        try (java.io.InputStream in = java.nio.file.Files.newInputStream(file)) {
            int n;
            while ((n = in.read(buf)) != -1) {
                mac.update(buf, 0, n);
            }
        }
        return mac.doFinal();
    }

    private static boolean constantTimeEquals(byte[] a, byte[] b) {
        if (a.length != b.length) {
            return false;
        }
        int diff = 0;
        for (int i = 0; i < a.length; i++) {
            diff |= (a[i] ^ b[i]);
        }
        return diff == 0;
    }

    // -----------------------------------------------------------------------
    // Persistence — currentTerm and votedFor MUST survive crashes
    // -----------------------------------------------------------------------

    private void persistTermAndVote() {
        // Skip the fsync+rename if the on-disk state already matches. This coalesces
        // redundant persists during election churn (e.g. rapid rising-term RequestVotes
        // that each bump currentTerm without changing votedFor).
        if (currentTerm.equals(persistedTerm)
                && java.util.Objects.equals(votedFor, persistedVotedFor)
                && commitIndex.equals(persistedCommitIndex)) {
            return;
        }
        try {
            Files.createDirectories(dataDir);
        } catch (IOException e) {
            throw new UncheckedIOException("create data dir", e);
        }
        // currentTerm/votedFor are the single most safety-critical bytes on disk: if
        // they are lost or torn by a crash, a node can vote twice in one term and
        // split-brain the cluster. Write to a temp file, fsync it, then atomically
        // rename over term.meta so a crash can only ever leave the old or new file
        // fully intact — never a half-written one.
        Path metaFile = dataDir.resolve("term.meta");
        Path tmpFile  = dataDir.resolve("term.meta.tmp");
        try (FileChannel fc = FileChannel.open(tmpFile, WRITE, CREATE, TRUNCATE_EXISTING)) {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(72);
            DataOutputStream      dos  = new DataOutputStream(baos);
            // Format: [8] magic | payload (term, hasVote, votedFor, commitIndex) | [4] CRC32(payload).
            // Magic + CRC let recovery distinguish corruption (refuse to boot — voting
            // on a bit-flipped term can double-vote) from a legacy magic-less file.
            // commitIndex is persisted so a node that restarts after an idle period
            // immediately applies already-committed prior-term WAL entries on startup,
            // making linearizable reads correct without needing a new current-term write.
            dos.writeLong(TERM_META_MAGIC);
            dos.writeLong(currentTerm.value());
            if (votedFor != null) {
                dos.writeBoolean(true);
                dos.writeUTF(votedFor.value());
            } else {
                dos.writeBoolean(false);
            }
            dos.writeLong(commitIndex.value());
            dos.flush();
            byte[] withMagic = baos.toByteArray();
            java.util.zip.CRC32 crc = new java.util.zip.CRC32();
            crc.update(withMagic, 8, withMagic.length - 8);
            dos.writeInt((int) crc.getValue());
            dos.flush();
            ByteBuffer buf = ByteBuffer.wrap(baos.toByteArray());
            while (buf.hasRemaining()) {
                fc.write(buf);
            }
            fc.force(true);
        } catch (IOException e) {
            throw new UncheckedIOException("persist term.meta", e);
        }
        try {
            Files.move(tmpFile, metaFile,
                StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            throw new UncheckedIOException("rename term.meta", e);
        }
        // Fsync the data directory so the rename's directory entry is durable.
        // Without this, a power failure after ATOMIC_MOVE can bring back the old
        // term.meta — a re-vote in the same term, the exact split-brain the rename
        // ceremony was designed to prevent.  Silently ignored on Windows where
        // directory channels are not supported (DirectoryStream path).
        try {
            try (FileChannel dc = FileChannel.open(dataDir)) {
                dc.force(true);
            }
        } catch (IOException ignored) {
            // Best-effort: Windows does not support opening a directory as a channel.
        }
        // Record on-disk state so the next call can skip if nothing changed.
        persistedTerm        = currentTerm;
        persistedVotedFor    = votedFor;
        persistedCommitIndex = commitIndex;
    }

    private void loadPersistedState() {
        verifyOrWriteNodeId();
        Path metaFile = dataDir.resolve("term.meta");
        if (!Files.exists(metaFile)) {
            return;
        }
        try {
            byte[] data = Files.readAllBytes(metaFile);
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data));
            long first = dis.readLong();
            if (first == TERM_META_MAGIC) {
                // Current format — verify the CRC before trusting a single byte.
                if (data.length < 8 + 4) {
                    throw new EOFException("term.meta too short");
                }
                java.util.zip.CRC32 crc = new java.util.zip.CRC32();
                crc.update(data, 8, data.length - 8 - 4);
                int storedCrc = ByteBuffer.wrap(data, data.length - 4, 4).getInt();
                if ((int) crc.getValue() != storedCrc) {
                    throw new UncheckedIOException(new IOException(
                        "term.meta CRC mismatch — refusing to boot with possibly corrupt "
                            + "term/vote state (a wrong term can double-vote)"));
                }
                currentTerm = Term.of(dis.readLong());
            } else {
                // Legacy magic-less format: the first long IS the term.
                currentTerm = Term.of(first);
            }
            boolean hasVote = dis.readBoolean();
            votedFor = hasVote ? NodeId.of(dis.readUTF()) : null;
            // Read commitIndex if present (new format: > 4 bytes remain = commitIndex + CRC).
            // Legacy format only has the 4-byte CRC left at this point; skip commitIndex
            // gracefully so upgraded nodes still boot from old term.meta files.
            if (dis.available() > 4) {
                commitIndex = LogIndex.of(dis.readLong());
            }
            // Record what's on disk so persistTermAndVote can skip redundant fsyncs.
            persistedTerm        = currentTerm;
            persistedVotedFor    = votedFor;
            persistedCommitIndex = commitIndex;
            log.info("node %s loaded: term=%d votedFor=%s commitIndex=%d",
                myId.value(), currentTerm.value(),
                votedFor != null ? votedFor.value() : "null",
                commitIndex.value());
        } catch (EOFException e) {
            // A torn/empty term.meta (e.g. crash during a pre-atomic-rename write left
            // by an older build). Treat as a fresh start rather than refusing to boot;
            // the node simply begins at term 0 with no recorded vote.
            log.warn("node %s: term.meta truncated, starting fresh", myId.value());
            currentTerm = Term.ZERO;
            votedFor    = null;
        } catch (IOException e) {
            throw new UncheckedIOException("load term.meta", e);
        }
    }

    /**
     * Ensures the data dir is either new (writes the owning node ID) or owned by
     * this node (ID matches). Refuses to start if another node's vote history would
     * be silently adopted — an accidental misconfiguration that would grant the wrong
     * node a double vote in a prior term.
     */
    private void verifyOrWriteNodeId() {
        Path nodeIdFile = dataDir.resolve("node.id");
        try {
            Files.createDirectories(dataDir);
            if (!Files.exists(nodeIdFile)) {
                Files.writeString(nodeIdFile, myId.value(), java.nio.charset.StandardCharsets.UTF_8);
                return;
            }
            String stored = Files.readString(nodeIdFile, java.nio.charset.StandardCharsets.UTF_8).strip();
            if (!stored.equals(myId.value())) {
                throw new UncheckedIOException(new IOException(
                    "data dir " + dataDir + " belongs to node '" + stored
                    + "' but this node is '" + myId.value()
                    + "' — refusing to start to avoid adopting another node's vote history"
                    + " (a mis-startup that can produce a double vote)"));
            }
        } catch (IOException e) {
            throw new UncheckedIOException("verify node.id", e);
        }
    }

    // -----------------------------------------------------------------------
    // Accessors — safe to read from any thread (volatile or immutable)
    // -----------------------------------------------------------------------

    public RaftRole role()        { return role; }
    public Term currentTerm()     { return currentTerm; }
    public NodeId votedFor()      { return votedFor; }
    public NodeId currentLeader() { return currentLeader; }
    public NodeId id()            { return myId; }
    public LogIndex commitIndex() { return commitIndex; }
    public LogIndex lastApplied() { return lastApplied; }
    public List<NodeId> peers()   { return peers; }
    public int logSize()          { return cachedLogSize; }
    public long logSizeBytes()    { return cachedLogSizeBytes; }
    /** True while WAL appends are failing (e.g. disk full) — surfaced via /ready. */
    public boolean storageDegraded() { return storageDegraded; }
    /** Item 121 — current HLC packed timestamp (wallMs &lt;&lt; 20 | counter). Thread-safe. */
    public long hlcTimestamp() { return hlc.current(); }

    /**
     * True if this follower has NOT heard from a leader within two election-timeout
     * windows. A partitioned follower whose {@code currentLeader} is stale will still
     * report a known leader, but it cannot actually serve consistent reads or proxy
     * writes. The check uses the monotonic last-contact timestamp so NTP steps cannot
     * fake freshness. Always false for leaders (they manage their own step-down via
     * CheckQuorum) and for nodes with no leader contact ever.
     */
    public boolean followerLeaderContactStale() {
        if (role == LEADER) {
            return false; // leaders manage freshness via CheckQuorum
        }
        if (lastLeaderContactNanos == 0) {
            return false; // never heard from a leader — stale but not "went stale"
        }
        long windowNs = TimeUnit.MILLISECONDS.toNanos((long) electionTimeoutMaxMs * 2);
        return System.nanoTime() - lastLeaderContactNanos > windowNs;
    }

    /**
     * How many entries have been committed but not yet applied to the state machine.
     * A large lag means the state machine view is significantly behind committed state;
     * reads (even with leadership confirmation) may return older data.
     */
    public long applyLag() {
        return Math.max(0, commitIndex.value() - lastApplied.value());
    }

    /** This node's metrics registry (Phase 8). Exposed for the /metrics endpoint. */
    public MetricsRegistry metrics() { return metrics; }

    /** Item 117 — observed P95 AppendEntries RTT across all voting peers, in milliseconds. */
    public double p95PeerRttMs() { return p95RttMs; }

    /** matchIndex for a peer (leader state); returns ZERO if not leader or peer unknown. */
    public LogIndex matchIndex(NodeId peer) {
        return matchIndex.getOrDefault(peer, LogIndex.ZERO);
    }

    /** nextIndex for a peer (leader state); returns ZERO if not leader or peer unknown. */
    public LogIndex nextIndex(NodeId peer) {
        return nextIndex.getOrDefault(peer, LogIndex.ZERO);
    }

    /** Epoch-ms of the last successful replication to peer; -1 if never seen. */
    public long peerLastSeenMs(NodeId peer) {
        return peerLastSeen.getOrDefault(peer, -1L);
    }

    /**
     * Returns the most recent {@code limit} committed log entries, fetched
     * safely from the Raft thread.  Entries already compacted into a snapshot
     * are not available and will simply not appear.
     */
    public CompletableFuture<List<LogEntry>> recentEntries(int limit) {
        CompletableFuture<List<LogEntry>> f = new CompletableFuture<>();
        try {
            raftThread.execute(() -> {
                // Clamp to commitIndex: uncommitted tail entries may be rolled back, so
                // reporting them as "history" misleads operators into thinking they committed.
                LogIndex last    = raftLog.lastEntry().index();
                LogIndex ceiling = commitIndex.compareTo(last) < 0 ? commitIndex : last;
                LogIndex snapIdx = raftLog.snapshotIndex();
                if (ceiling.value() == 0) {
                    f.complete(List.of());
                    return;
                }
                long startVal = Math.max(ceiling.value() - limit + 1,
                                         snapIdx.value() + 1);
                if (startVal < 1) {
                    startVal = 1;
                }
                List<LogEntry> entries = raftLog.entriesFrom(LogIndex.of(startVal));
                // Trim any tail above commitIndex that slipped through (e.g. log grew
                // since the ceiling snapshot above was taken).
                long maxIdx = ceiling.value();
                entries = entries.stream()
                    .filter(e -> e.index().value() <= maxIdx)
                    .toList();
                if (entries.size() > limit) {
                    entries = entries.subList(entries.size() - limit, entries.size());
                }
                f.complete(List.copyOf(entries));
            });
        } catch (RejectedExecutionException e) {
            f.completeExceptionally(e);
        }
        return f;
    }

    /**
     * Returns committed log entries starting from fromIndex.
     */
    public CompletableFuture<List<LogEntry>> entriesFrom(long fromIndex) {
        CompletableFuture<List<LogEntry>> f = new CompletableFuture<>();
        try {
            raftThread.execute(() -> {
                long snapIdx = raftLog.snapshotIndex().value();
                long startIdx = Math.max(fromIndex, snapIdx + 1);
                if (startIdx > commitIndex.value()) {
                    f.complete(List.of());
                    return;
                }
                List<LogEntry> all = raftLog.entriesFrom(LogIndex.of(startIdx));
                List<LogEntry> committed = new ArrayList<>();
                for (LogEntry e : all) {
                    if (e.index().value() <= commitIndex.value()) {
                        committed.add(e);
                    }
                }
                f.complete(committed);
            });
        } catch (RejectedExecutionException e) {
            f.completeExceptionally(e);
        }
        return f;
    }

    /**
     * Captures all observable cluster state atomically on the raft thread and
     * returns it as a {@link ClusterSnapshot}.  Use this instead of reading the
     * individual volatile accessors when you need a self-consistent view.
     */
    public CompletableFuture<ClusterSnapshot> clusterSnapshot() {
        CompletableFuture<ClusterSnapshot> f = new CompletableFuture<>();
        try {
            raftThread.execute(() -> {
                Map<NodeId, LogIndex> mi = new HashMap<>();
                Map<NodeId, LogIndex> ni = new HashMap<>();
                Map<NodeId, Long>     ls = new HashMap<>();
                for (NodeId peer : peers) {
                    mi.put(peer, matchIndex.getOrDefault(peer, LogIndex.ZERO));
                    ni.put(peer, nextIndex.getOrDefault(peer, LogIndex.ONE));
                    ls.put(peer, peerLastSeen.getOrDefault(peer, -1L));
                }
                f.complete(new ClusterSnapshot(
                    myId, role, currentLeader, currentTerm,
                    commitIndex, lastApplied,
                    Collections.unmodifiableMap(mi),
                    Collections.unmodifiableMap(ni),
                    Collections.unmodifiableMap(ls),
                    System.currentTimeMillis()
                ));
            });
        } catch (RejectedExecutionException e) {
            f.completeExceptionally(e);
        }
        return f;
    }

    /**
     * Returns a future that completes normally only once this node has confirmed,
     * via a fresh heartbeat round, that a quorum of the cluster still recognises it
     * as leader in its current term — the ReadIndex technique that makes reads
     * linearizable. A partitioned former leader cannot collect the acks and so its
     * read fails with {@link NotLeaderException} rather than serving stale data.
     *
     * <p>A single-node cluster is trivially its own quorum and completes immediately.
     */
    public CompletableFuture<Void> confirmLeadership() {
        CompletableFuture<Void> f = new CompletableFuture<>();
        try {
            raftThread.execute(() -> {
                if (role != LEADER) {
                    f.completeExceptionally(new NotLeaderException(currentLeader));
                    return;
                }
                // A removed node (selfIsVoter=false) must not serve reads even if voters
                // happens to be empty — that empty-voters state is not a legitimate
                // single-node cluster, it's a degenerate post-removal state.
                if (!selfIsVoter) {
                    transitionTo(FOLLOWER);
                    f.completeExceptionally(new NotLeaderException(null));
                    return;
                }
                if (voters.isEmpty()) {       // genuine single-node cluster — own quorum
                    f.complete(null);
                    return;
                }

                // Item 42 — leader lease: if a quorum acked within the lease window and the
                // new-leader barrier is already satisfied, serve the read locally without a
                // ReadIndex round-trip. The new-leader barrier check (leaderCommittedCurrentTerm)
                // is mandatory: a freshly elected leader's inherited commitIndex is not yet a
                // safe read bound (Figure-8), so the lease cannot be used until at least one
                // current-term entry has been committed.
                if (leaderLeaseDurationNs > 0
                        && lastQuorumAckNanos > 0
                        && leaderCommittedCurrentTerm
                        && (System.nanoTime() - lastQuorumAckNanos) < leaderLeaseDurationNs) {
                    f.complete(null);
                    return;
                }

                // Shed load when too many reads are already pending — keeps the raft-thread
                // task queue bounded and checkReadConfirmations at O(cap) per invocation.
                if (pendingReads.size() >= MAX_PENDING_READS) {
                    f.completeExceptionally(new NotLeaderException(currentLeader));
                    return;
                }

                long readNanos = System.nanoTime();

                // ReadIndex: the read index is commitIndex captured at or after the
                // new-leader barrier is satisfied (see leaderCommittedCurrentTerm). If
                // the barrier already holds we capture commitIndex now; otherwise we
                // defer capture (readIndex == null) until the barrier lifts, because
                // the inherited commitIndex is not yet a safe bound. The read is served
                // only once the state machine has applied up to the captured index — a
                // freshly elected leader can have committed-but-unapplied entries whose
                // absence a read would otherwise expose as stale data.
                // NOTE: requiredPeerAcks is NOT captured here — it is re-evaluated against
                // the current voter set in checkReadConfirmations so that a membership change
                // between registration and confirmation uses the correct (possibly larger)
                // majority, preventing a shrunk quorum from satisfying a new-config read.
                LogIndex captured = leaderCommittedCurrentTerm ? commitIndex : null;
                ReadConfirmation rc = new ReadConfirmation(currentTerm, readNanos, captured, f);
                pendingReads.add(rc);

                // Fire an immediate heartbeat round so fresh acks arrive.
                for (NodeId peer : peers) {
                    replicateTo(peer);
                }

                // Bound the wait so a partitioned leader fails fast instead of hanging.
                try {
                    rc.timeout = raftThread.schedule(() -> {
                        if (pendingReads.remove(rc) && !f.isDone()) {
                            f.completeExceptionally(new NotLeaderException(currentLeader));
                        }
                    }, READ_CONFIRM_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                } catch (RejectedExecutionException ignored) {
                    // scheduler shutting down — leave the future to the caller's own timeout
                }

                checkReadConfirmations(); // in case acks are already fresh
            });
        } catch (RejectedExecutionException e) {
            f.completeExceptionally(new NotLeaderException(currentLeader));
        }
        return f;
    }

    /** Complete any read confirmations whose quorum of fresh acks has now arrived. */
    private void checkReadConfirmations() {
        if (pendingReads.isEmpty()) {
            return;
        }
        Iterator<ReadConfirmation> it = pendingReads.iterator();
        while (it.hasNext()) {
            ReadConfirmation rc = it.next();
            if (role != LEADER || !currentTerm.equals(rc.term)) {
                it.remove();
                if (rc.timeout != null) {
                    rc.timeout.cancel(false);
                }
                rc.future.completeExceptionally(new NotLeaderException(currentLeader));
                continue;
            }
            // A peer counts only if it has acked a request SENT after the read was
            // registered — proof of leadership at a point after the read began. Both
            // sides are monotonic nanos, so wall-clock steps cannot fake freshness;
            // and an ack for a heartbeat dispatched before the read cannot count
            // (it proves nothing about leadership at read time).
            // New-leader barrier: until this leader commits a current-term entry its
            // commitIndex is not a safe read bound, so the read index cannot be captured
            // yet. Park the read (bounded by its timeout) until the barrier lifts.
            if (rc.readIndex == null) {
                if (!leaderCommittedCurrentTerm) {
                    continue;
                }
                rc.readIndex = commitIndex; // safe bound now established
            }
            // Re-evaluate required acks from the CURRENT voter set, not the set at
            // registration time. A membership change that enlarged the cluster between
            // read registration and confirmation must use the new (larger) majority to
            // avoid satisfying a new-config read with a C_old-only quorum.
            int currentRequired = voters.size() / 2; // majority of voters, leader excluded
            int acks = 0;
            for (NodeId peer : peers) {
                Long ackedSend = peerAckedSendNanos.get(peer);
                if (ackedSend != null && ackedSend - rc.readNanos >= 0) {
                    acks++;
                }
            }
            // Both conditions must hold: a quorum of post-read acks (leadership proof)
            // AND the state machine caught up to the commit frontier captured at read
            // time (otherwise committed-but-unapplied writes would be invisible).
            if (acks >= currentRequired && lastApplied.compareTo(rc.readIndex) >= 0) {
                it.remove();
                if (rc.timeout != null) {
                    rc.timeout.cancel(false);
                }
                rc.future.complete(null);
            }
        }
    }

    private void failReadConfirmations() {
        if (pendingReads.isEmpty()) {
            return;
        }
        NotLeaderException ex = new NotLeaderException(currentLeader);
        for (ReadConfirmation rc : pendingReads) {
            if (rc.timeout != null) {
                rc.timeout.cancel(false);
            }
            rc.future.completeExceptionally(ex);
        }
        pendingReads.clear();
    }

    /**
     * Item 170 — Forces a snapshot immediately (bypassing the log-size threshold).
     * Runs on the raft thread so it is safe with respect to Raft state. No-ops when
     * no snapshot manager or state machine is configured, or a snapshot save is
     * already in flight.
     */
    public void triggerSnapshot() {
        try {
            raftThread.execute(() -> {
                if (snapshotManager == null) {
                    return;
                }
                if (!(stateMachine instanceof SnapshotableStateMachine ssm)) {
                    return;
                }
                if (snapshotSaveInFlight) {
                    return;
                }
                byte[]   state;
                LogIndex snapIdx;
                Term     snapTerm;
                try {
                    state    = wrapSnapshotWithMembership(ssm.takeSnapshot());
                    snapIdx  = lastApplied;
                    snapTerm = raftLog.entryAt(lastApplied).term();
                } catch (RuntimeException e) {
                    log.warn("triggered snapshot serialization failed: %s", e.getMessage());
                    return;
                }
                snapshotSaveInFlight = true;
                try {
                    snapshotWriter.execute(() -> {
                        try {
                            snapshotManager.save(snapIdx, snapTerm, state);
                            raftThread.execute(() -> {
                                snapshotSaveInFlight = false;
                                if (snapIdx.compareTo(raftLog.snapshotIndex()) > 0) {
                                    raftLog.resetToSnapshot(snapIdx, snapTerm);
                                    cachedLogSize      = raftLog.size();
                                    cachedLogSizeBytes = raftLog.sizeBytes();
                                    cachedLastLogIndex = raftLog.lastEntry().index();
                                    cachedLastLogTerm  = raftLog.lastEntry().term();
                                    log.info("node %s triggered snapshot at index %d",
                                        myId.value(), snapIdx.value());
                                }
                            });
                        } catch (Exception e) {
                            log.warn("triggered snapshot save failed: %s", e.getMessage());
                            try {
                                raftThread.execute(() -> snapshotSaveInFlight = false);
                            } catch (java.util.concurrent.RejectedExecutionException ignored) {
                                snapshotSaveInFlight = false;
                            }
                        }
                    });
                } catch (java.util.concurrent.RejectedExecutionException e) {
                    snapshotSaveInFlight = false;
                }
            });
        } catch (java.util.concurrent.RejectedExecutionException ignored) {
            // node stopping — ignore
        }
    }

    /** Carrier for a successfully unwrapped snapshot: voter set + inner SM bytes. */
    private record UnwrappedSnapshot(Set<NodeId> voters, byte[] smBytes) {}

    /**
     * A consistent, point-in-time snapshot of all cluster-state fields, assembled
     * atomically on the raft thread so callers never see mixed reads from different
     * instants (e.g. lastApplied &gt; commitIndex during a role transition).
     */
    public record ClusterSnapshot(
        NodeId                        nodeId,
        RaftRole                      role,
        NodeId                        leaderId,
        Term                          term,
        LogIndex                      commitIndex,
        LogIndex                      lastApplied,
        Map<NodeId, LogIndex>         matchIndexes,
        Map<NodeId, LogIndex>         nextIndexes,
        Map<NodeId, Long>             peerLastSeenMs,
        long                          capturedAtMs
    ) {}

    /** One in-flight linearizable-read leadership confirmation. */
    private static final class ReadConfirmation {
        final Term                    term;
        /** Monotonic registration time — acked requests must have been sent after this. */
        final long                    readNanos;
        /**
         * commitIndex captured at or after the new-leader read barrier; lastApplied
         * must reach it before the read is served. Null until the barrier lifts (a
         * leader that has not yet committed a current-term entry has no safe bound).
         */
        LogIndex                      readIndex;
        final CompletableFuture<Void> future;
        ScheduledFuture<?>            timeout;

        // requiredPeerAcks is intentionally NOT stored here. It is re-evaluated from
        // the live voter set in checkReadConfirmations() so that a membership change
        // between registration and confirmation always uses the current-config majority.
        ReadConfirmation(Term term, long readNanos, LogIndex readIndex,
                         CompletableFuture<Void> future) {
            this.term      = term;
            this.readNanos = readNanos;
            this.readIndex = readIndex;
            this.future    = future;
        }
    }
}
