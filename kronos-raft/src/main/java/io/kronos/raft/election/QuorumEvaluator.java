package io.kronos.raft.election;

import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;

import java.util.Map;

/**
 * Decides whether a candidate {@link LogIndex} satisfies the commit rule for the
 * current cluster configuration.
 *
 * <p>The simple-majority case is covered by {@link MajorityQuorumEvaluator}. Joint
 * consensus (§6 of the Raft paper, item 111) requires an entry to be on a majority of
 * <em>both</em> C_old and C_new independently; a value on a majority of the union is
 * not safe. Plugging in a joint evaluator here is the only change needed to support
 * membership transitions without touching the commit-advance logic in RaftNode.
 */
@FunctionalInterface
public interface QuorumEvaluator {

    /**
     * @param leaderLastIndex  the leader's own last log index (always counts toward quorum)
     * @param peerMatchIndexes a snapshot of each follower's confirmed match index;
     *                         absent entries may be treated as {@link LogIndex#ZERO}
     * @return the highest log index that a quorum of voters (per this configuration)
     *         have confirmed, or {@link LogIndex#ZERO} if no entry has a majority
     */
    LogIndex highestCommittable(LogIndex leaderLastIndex, Map<NodeId, LogIndex> peerMatchIndexes);
}
