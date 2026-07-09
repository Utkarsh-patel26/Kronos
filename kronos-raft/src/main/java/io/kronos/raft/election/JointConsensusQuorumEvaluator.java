package io.kronos.raft.election;

import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;

import java.util.Arrays;
import java.util.Map;
import java.util.Set;

/**
 * Joint consensus quorum evaluator (Item 111 — full joint consensus).
 *
 * <p>During a cluster membership reconfiguration, the Raft paper (§6) requires that
 * log entries be committed on a majority of <em>both</em> C_old (the old configuration)
 * and C_new (the new configuration) simultaneously. This ensures that the old and new
 * configurations overlap in at least one node, preventing two disjoint majorities from
 * independently electing leaders during the transition.</p>
 *
 * <p>This evaluator implements the joint consensus quorum rule:</p>
 * <ul>
 *   <li>Compute the highest index committed by a majority of C_old voters.</li>
 *   <li>Compute the highest index committed by a majority of C_new voters.</li>
 *   <li>Return the minimum of the two — only entries confirmed by BOTH majorities are safe.</li>
 * </ul>
 *
 * <h3>Usage</h3>
 * Replace the {@link MajorityQuorumEvaluator} with this class in {@code RaftNode} when
 * a joint consensus configuration change entry is appended (i.e., when a
 * {@code CONFIG_CHANGE_JOINT_START} entry is committed). Replace it back with
 * {@link MajorityQuorumEvaluator} (using the new configuration) when the
 * {@code CONFIG_CHANGE_JOINT_END} entry is committed.
 *
 * <p>This implementation does NOT modify RaftNode — it plugs in through the existing
 * {@link QuorumEvaluator} interface documented in that class.</p>
 */
public final class JointConsensusQuorumEvaluator implements QuorumEvaluator {

    /** The old configuration's voters. */
    private final Set<NodeId> oldVoters;
    /** The new configuration's voters. */
    private final Set<NodeId> newVoters;
    private final NodeId myId;

    /** Scratch arrays — reused to avoid per-call allocation on the hot Raft thread. */
    private long[] oldScratch;
    private long[] newScratch;

    /**
     * @param oldVoters the voter set of C_old (excluding the leader — added by evaluator)
     * @param newVoters the voter set of C_new (excluding the leader — added by evaluator)
     * @param myId      the node's own ID (to filter out of the voters set if present)
     */
    public JointConsensusQuorumEvaluator(Set<NodeId> oldVoters, Set<NodeId> newVoters, NodeId myId) {
        this.myId = myId;
        java.util.Set<NodeId> oldFiltered = new java.util.HashSet<>(oldVoters);
        oldFiltered.remove(myId);
        java.util.Set<NodeId> newFiltered = new java.util.HashSet<>(newVoters);
        newFiltered.remove(myId);

        this.oldVoters = Set.copyOf(oldFiltered);
        this.newVoters = Set.copyOf(newFiltered);
    }

    /**
     * Returns the highest log index that satisfies the joint consensus commit rule.
     *
     * <p>An entry is jointly committed when it is on a majority of both C_old and C_new.
     * The leader always counts toward both quorums (it is a member of the joint config
     * by construction).</p>
     */
    @Override
    public LogIndex highestCommittable(LogIndex leaderLastIndex,
                                       Map<NodeId, LogIndex> peerMatchIndexes) {
        long oldCommit = majorityIndex(leaderLastIndex, peerMatchIndexes, oldVoters);
        long newCommit = majorityIndex(leaderLastIndex, peerMatchIndexes, newVoters);
        // The jointly committable index is the minimum of both majority medians.
        long joint = Math.min(oldCommit, newCommit);
        return joint == 0 ? LogIndex.ZERO : LogIndex.of(joint);
    }

    /**
     * Returns the C_old voter set.
     */
    public Set<NodeId> oldVoters() { return oldVoters; }

    /**
     * Returns the C_new voter set.
     */
    public Set<NodeId> newVoters() { return newVoters; }

    // -----------------------------------------------------------------------
    // Private helpers
    // -----------------------------------------------------------------------

    /**
     * Computes the highest index replicated to a strict majority of {@code voters}
     * (plus the leader). Mirrors the algorithm in {@link MajorityQuorumEvaluator}.
     */
    private long majorityIndex(LogIndex leaderLastIndex,
                                Map<NodeId, LogIndex> peerMatchIndexes,
                                Set<NodeId> voters) {
        int n = voters.size() + 1; // +1 for the leader
        if (n == 1) {
            // Single node in this config — it's the leader, so all entries are committed.
            return leaderLastIndex.value();
        }

        // Reuse scratch array to avoid allocations on the hot Raft thread
        long[] scratch;
        if (voters == oldVoters) {
            if (oldScratch == null || oldScratch.length != n) oldScratch = new long[n];
            scratch = oldScratch;
        } else {
            if (newScratch == null || newScratch.length != n) newScratch = new long[n];
            scratch = newScratch;
        }

        scratch[0] = leaderLastIndex.value();
        int i = 1;
        for (NodeId voter : voters) {
            scratch[i++] = peerMatchIndexes.getOrDefault(voter, LogIndex.ZERO).value();
        }
        Arrays.sort(scratch, 0, n);
        // After ascending sort, the majority-median is at index (n - 1 - n/2).
        return scratch[n - 1 - n / 2];
    }
}
