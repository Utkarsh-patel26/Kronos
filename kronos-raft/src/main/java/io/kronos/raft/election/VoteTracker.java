package io.kronos.raft.election;

import io.kronos.common.model.NodeId;

import java.util.HashSet;
import java.util.Set;

/**
 * Counts votes for a single election round. Not thread-safe — only accessed
 * from the raft thread, where all vote responses are delivered.
 *
 * <p>Votes are tracked per voter so a duplicate response from the same peer
 * (e.g. a retried or re-delivered RPC) cannot be counted twice. Counting a
 * single peer's grant twice could let a candidate cross the majority threshold
 * without a genuine quorum of distinct voters — a Raft safety violation that
 * can elect two leaders in one term.
 */
public final class VoteTracker {

    private final int majority;
    private final Set<NodeId> grantedBy = new HashSet<>();
    private final Set<NodeId> deniedBy  = new HashSet<>();

    public VoteTracker(int clusterSize) {
        this.majority = (clusterSize / 2) + 1;
    }

    public void recordVote(NodeId peer, boolean voteGranted) {
        if (voteGranted) {
            deniedBy.remove(peer);
            grantedBy.add(peer);
        } else {
            // Only record a denial if this peer has not already granted; a real
            // grant must never be downgraded by a stale later denial.
            if (!grantedBy.contains(peer)) {
                deniedBy.add(peer);
            }
        }
    }

    public boolean hasWon()  { return grantedBy.size() >= majority; }
    public boolean hasLost() { return deniedBy.size()  >= majority; }

    /** Votes granted so far (including the candidate's self-vote). */
    public int granted() { return grantedBy.size(); }
}
