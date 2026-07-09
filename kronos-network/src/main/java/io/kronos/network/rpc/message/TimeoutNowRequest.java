package io.kronos.network.rpc.message;

import io.kronos.common.model.NodeId;
import io.kronos.common.model.Term;

import java.util.Objects;

/**
 * Item 33 — TimeoutNow request: sent by a leader to a target follower to instruct it
 * to start an election immediately, bypassing PreVote and the normal election timeout.
 * Used to transfer leadership gracefully (e.g. before a node is removed or drained).
 *
 * <p>The sender must have confirmed that the target's log is up-to-date ({@code
 * matchIndex[target] >= lastLogIndex}) before sending this to avoid a transfer to a
 * lagging follower that would stall the cluster.
 */
public final class TimeoutNowRequest {

    private final Term   term;
    private final NodeId leaderId;

    public TimeoutNowRequest(Term term, NodeId leaderId) {
        this.term     = Objects.requireNonNull(term, "term");
        this.leaderId = Objects.requireNonNull(leaderId, "leaderId");
    }

    public Term   term()     { return term; }
    public NodeId leaderId() { return leaderId; }

    @Override
    public String toString() {
        return "TimeoutNowRequest{term=" + term + ", leader=" + leaderId.value() + "}";
    }
}
