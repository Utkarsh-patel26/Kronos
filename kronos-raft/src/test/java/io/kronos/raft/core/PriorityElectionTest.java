package io.kronos.raft.core;

import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;
import io.kronos.common.model.Term;
import io.kronos.network.rpc.RpcDispatcher;
import io.kronos.network.rpc.message.RequestVoteRequest;
import io.kronos.network.rpc.message.RequestVoteResponse;
import io.kronos.raft.log.InMemoryRaftLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.*;

/**
 * Item 43 — Priority-based elections.
 *
 * <p>A follower with a higher election priority than the candidate briefly delays
 * its vote grant, giving itself (or another high-priority node) time to start
 * its own election and win. A same-or-lower-priority candidate is granted
 * immediately (no delay path exercised).
 */
class PriorityElectionTest {

    @TempDir
    Path tmpDir;

    private ScheduledExecutorService raftThread;
    private RaftNode node;

    @AfterEach
    void tearDown() {
        if (node != null) {
            node.stop();
        }
        if (raftThread != null) {
            raftThread.shutdownNow();
        }
    }

    // -----------------------------------------------------------------------
    // Helper
    // -----------------------------------------------------------------------

    /** Build a RaftNode with the given own priority and peer priorities. */
    private RaftNode buildNode(String id, int myPriority, Map<NodeId, Integer> peerPriorities) {
        raftThread = Executors.newSingleThreadScheduledExecutor();
        RpcDispatcher dispatcher = new RpcDispatcher(raftThread);
        RaftNode n = new RaftNode(
            NodeId.of(id), List.of(), Map.of(),
            dispatcher, new InMemoryRaftLog(),
            tmpDir.resolve(id),
            60_000, 120_000, 50, raftThread);
        n.setElectionPriorities(myPriority, peerPriorities);
        n.start();
        return n;
    }

    private RequestVoteResponse submitVote(RaftNode target, String candidateId,
                                           long term) throws Exception {
        RequestVoteRequest req = new RequestVoteRequest(
            Term.of(term), NodeId.of(candidateId),
            LogIndex.ZERO, Term.ZERO);
        return raftThread.submit(() -> target.handleRequestVote(req))
            .get(2, TimeUnit.SECONDS);
    }

    // -----------------------------------------------------------------------
    // Tests
    // -----------------------------------------------------------------------

    /**
     * When the candidate has the SAME priority as us, grant immediately (no delay).
     */
    @Test
    void grantsImmediatelyToSamePriorityCandidate() throws Exception {
        // Our priority = 5, candidate priority = 5 → no delay, immediate true
        NodeId candidateId = NodeId.of("cand");
        node = buildNode("voter", 5, Map.of(candidateId, 5));

        long start = System.currentTimeMillis();
        RequestVoteResponse resp = submitVote(node, "cand", 1);
        long elapsed = System.currentTimeMillis() - start;

        assertThat(resp.voteGranted()).isTrue();
        // Should be essentially instant (well under the delay window floor of 20 ms).
        assertThat(elapsed).isLessThan(200);
    }

    /**
     * When the candidate has HIGHER priority than us, grant immediately (no delay).
     */
    @Test
    void grantsImmediatelyToHigherPriorityCandidate() throws Exception {
        // Our priority = 2, candidate priority = 10 → candidate is preferred, grant now
        NodeId candidateId = NodeId.of("highcand");
        node = buildNode("voter", 2, Map.of(candidateId, 10));

        long start = System.currentTimeMillis();
        RequestVoteResponse resp = submitVote(node, "highcand", 1);
        long elapsed = System.currentTimeMillis() - start;

        assertThat(resp.voteGranted()).isTrue();
        assertThat(elapsed).isLessThan(200);
    }

    /**
     * When the candidate has LOWER priority than us, the initial handleRequestVote
     * returns false (delay is in progress). Eventually the delayed grant fires and
     * sets votedFor to the candidate's id, confirming the grant happened.
     */
    @Test
    void delaysGrantForLowerPriorityCandidate() throws Exception {
        // Our priority = 10, candidate priority = 0 → delay = 10 * 20 ms = 200 ms
        // (clamped to 100 ms by PRIORITY_DELAY_MAX_MS).
        // The immediate return should be false; after the delay fires votedFor is set.
        NodeId candidateId = NodeId.of("lowcand");
        node = buildNode("highvoter", 10, Map.of(candidateId, 0));

        // The immediate response should be false (the delay is in progress).
        RequestVoteResponse immediateResp = submitVote(node, "lowcand", 1);
        assertThat(immediateResp.voteGranted()).isFalse();

        // Wait long enough for the delayed grant to fire (max delay = 100 ms, we wait 500 ms).
        Thread.sleep(500);

        // After the delay, votedFor should be set to the candidate.
        NodeId votedFor = raftThread.submit(node::votedFor).get(2, TimeUnit.SECONDS);
        assertThat(votedFor).isEqualTo(candidateId);
    }

    /**
     * When the candidate has a priority gap of 1, the delay is exactly
     * PRIORITY_DELAY_PER_UNIT_MS (20 ms) — well under PRIORITY_DELAY_MAX_MS.
     * The initial response is false; after the delay fires the vote is granted.
     */
    @Test
    void delayProportionalToPriorityGap() throws Exception {
        // Our priority = 1, candidate priority = 0 → delay = 20 ms
        NodeId candidateId = NodeId.of("slightlylower");
        node = buildNode("slightlyhigher", 1, Map.of(candidateId, 0));

        RequestVoteResponse immediateResp = submitVote(node, "slightlylower", 1);
        assertThat(immediateResp.voteGranted()).isFalse();

        // Wait for the short delay to complete.
        Thread.sleep(300);

        NodeId votedFor = raftThread.submit(node::votedFor).get(2, TimeUnit.SECONDS);
        assertThat(votedFor).isEqualTo(candidateId);
    }

    /**
     * A candidate not in the peerPriorities map is treated as priority 0.
     * If we have priority > 0, the vote is delayed.
     */
    @Test
    void unknownCandidateTreatedAsPriorityZero() throws Exception {
        // Our priority = 5, candidate "unknown" not in the map → treated as 0
        node = buildNode("knownhigh", 5, Map.of());

        RequestVoteResponse immediateResp = submitVote(node, "unknown", 1);
        assertThat(immediateResp.voteGranted()).isFalse();

        // Delayed grant fires within 500 ms (actual delay = min(5*20, 100) = 100 ms).
        Thread.sleep(500);
        NodeId votedFor = raftThread.submit(node::votedFor).get(2, TimeUnit.SECONDS);
        assertThat(votedFor).isEqualTo(NodeId.of("unknown"));
    }

    /**
     * If no priorities are configured (default 0 everywhere), all candidates are
     * granted immediately — no regression from default behavior.
     */
    @Test
    void zeroPriorityEverywhereMeansNoDelay() throws Exception {
        // Default: myElectionPriority = 0, no peers in map → priorityGap = 0 → immediate
        node = buildNode("default", 0, Map.of());

        long start = System.currentTimeMillis();
        RequestVoteResponse resp = submitVote(node, "anycand", 1);
        long elapsed = System.currentTimeMillis() - start;

        assertThat(resp.voteGranted()).isTrue();
        assertThat(elapsed).isLessThan(200);
    }
}
