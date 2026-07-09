package io.kronos.raft.election;

import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;

import java.util.Arrays;
import java.util.Map;
import java.util.Set;

/**
 * Flexible Paxos quorum evaluator (item 41).
 *
 * <p>Uses a configurable write-quorum size W instead of strict majority.
 * Invariant: W + R &gt; N, where N = cluster size. With W = ceil((N+1)/2)
 * this degenerates to a plain majority, identical to {@link MajorityQuorumEvaluator}.
 *
 * <p>A smaller write quorum (e.g. W=1 on a 3-node cluster) allows writes to
 * commit immediately once only the leader has the entry, at the cost of
 * requiring all 3 nodes for reads (to guarantee at least one holds the
 * latest committed entry). The reverse trade-off (larger W, smaller read
 * quorum) is also valid; the application selects the balance via
 * {@code quorum.write.size} configuration.
 */
public final class FlexibleQuorumEvaluator implements QuorumEvaluator {

    private final Set<NodeId> voters;
    private final int writeQuorumSize;
    private final NodeId myId;

    /** Reusable scratch array to avoid a per-ack allocation on the hot raft thread. */
    private long[] scratch;

    /**
     * @param voters          the full set of voting peers (NOT including the leader itself)
     * @param writeQuorumSize number of nodes (including the leader) that must have an
     *                        entry before it is safe to commit — must satisfy
     *                        1 &lt;= writeQuorumSize &lt;= voters.size() + 1
     * @param myId            the node's own ID (to filter out of the voters set if present)
     */
    public FlexibleQuorumEvaluator(Set<NodeId> voters, int writeQuorumSize, NodeId myId) {
        this.myId = myId;
        java.util.Set<NodeId> filtered = new java.util.HashSet<>(voters);
        filtered.remove(myId);
        this.voters = Set.copyOf(filtered);

        if (writeQuorumSize < 1 || writeQuorumSize > this.voters.size() + 1) {
            throw new IllegalArgumentException(
                "writeQuorumSize " + writeQuorumSize
                    + " out of range [1," + (this.voters.size() + 1) + "]");
        }
        this.writeQuorumSize = writeQuorumSize;
    }

    @Override
    public LogIndex highestCommittable(LogIndex leaderLastIndex,
                                       Map<NodeId, LogIndex> peerMatchIndexes) {
        int n = voters.size() + 1; // +1 for the leader
        if (scratch == null || scratch.length != n) {
            scratch = new long[n];
        }
        scratch[0] = leaderLastIndex.value();
        int i = 1;
        for (NodeId voter : voters) {
            scratch[i++] = peerMatchIndexes.getOrDefault(voter, LogIndex.ZERO).value();
        }
        Arrays.sort(scratch, 0, n);
        // After ascending sort, element at index (n - writeQuorumSize) is the highest
        // value that at least writeQuorumSize nodes have confirmed.
        // e.g. n=3, writeQuorumSize=2: index = 3-2 = 1 (second-lowest = majority of 3)
        // e.g. n=3, writeQuorumSize=3: index = 3-3 = 0 (lowest = all must have it)
        long committed = scratch[n - writeQuorumSize];
        return committed == 0 ? LogIndex.ZERO : LogIndex.of(committed);
    }
}
