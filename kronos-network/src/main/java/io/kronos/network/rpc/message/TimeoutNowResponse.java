package io.kronos.network.rpc.message;

import io.kronos.common.model.Term;

import java.util.Objects;

/**
 * Item 33 — response to a {@link TimeoutNowRequest}.
 *
 * <p>The target follower responds to confirm receipt. A {@code success=false}
 * response (e.g., log not up-to-date) allows the sender to retry with a
 * different target or abort the transfer.
 */
public final class TimeoutNowResponse {

    private final Term    term;
    private final boolean success;

    public TimeoutNowResponse(Term term, boolean success) {
        this.term    = Objects.requireNonNull(term, "term");
        this.success = success;
    }

    public Term    term()    { return term; }
    public boolean success() { return success; }

    @Override
    public String toString() {
        return "TimeoutNowResponse{term=" + term + ", success=" + success + "}";
    }
}
