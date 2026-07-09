package io.kronos.raft.election;

import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;

import java.util.Arrays;
import java.util.Map;
import java.util.Set;

/**
 * Standard single-configuration majority quorum evaluator.
 *
 * <p>Sorts the union of the leader's last log index and each voter's match index
 * descending and returns the element at position {@code clusterSize / 2} — the
 * highest index replicated to a strict majority. This is the only correct evaluator
 * for a single committed configuration; joint consensus (item 111) requires a
 * different implementation that evaluates C_old and C_new independently.
 */
public final class MajorityQuorumEvaluator implements QuorumEvaluator {

    private final Set<NodeId> voters;
    private final NodeId myId;

    /** Reusable scratch array to avoid a per-ack allocation on the hot raft thread. */
    private long[] scratch;

    public MajorityQuorumEvaluator(Set<NodeId> voters, NodeId myId) {
        this.myId = myId;
        java.util.Set<NodeId> filtered = new java.util.HashSet<>(voters);
        filtered.remove(myId);
        this.voters = Set.copyOf(filtered);
    }

    @Override
    public LogIndex highestCommittable(LogIndex leaderLastIndex,
                                       Map<NodeId, LogIndex> peerMatchIndexes) {
        int n = voters.size() + 1; // +1 for the leader itself
        if (scratch == null || scratch.length != n) {
            scratch = new long[n];
        }
        scratch[0] = leaderLastIndex.value();
        int i = 1;
        for (NodeId voter : voters) {
            scratch[i++] = peerMatchIndexes.getOrDefault(voter, LogIndex.ZERO).value();
        }
        Arrays.sort(scratch, 0, n);
        // After ascending sort the majority-median is at index (n-1 - n/2).
        // For n=1 that is index 0 (the leader alone); for n=3 it is index 1 (2 of 3).
        long majority = scratch[n - 1 - n / 2];
        return majority == 0 ? LogIndex.ZERO : LogIndex.of(majority);
    }
}
