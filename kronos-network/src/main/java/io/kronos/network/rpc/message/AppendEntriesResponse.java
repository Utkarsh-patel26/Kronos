package io.kronos.network.rpc.message;

import io.kronos.common.model.LogIndex;
import io.kronos.common.model.Term;

import java.util.Objects;

public final class AppendEntriesResponse {

    private final Term     term;
    private final boolean  success;
    private final LogIndex matchIndex; // valid only when success=true
    /**
     * Fast-backup hint, valid only when success=false: the term of the follower's
     * conflicting entry at prevLogIndex ({@code Term.ZERO} when the follower simply
     * has no entry there) and the first index the follower holds for that term.
     * Lets the leader skip a whole term per rejection instead of one round-trip
     * per entry when logs have diverged far.
     */
    private final Term     conflictTerm;
    private final LogIndex conflictFirstIndex;

    public AppendEntriesResponse(Term term, boolean success, LogIndex matchIndex) {
        this(term, success, matchIndex, Term.ZERO, LogIndex.ZERO);
    }

    public AppendEntriesResponse(Term term, boolean success, LogIndex matchIndex,
                                 Term conflictTerm, LogIndex conflictFirstIndex) {
        this.term       = Objects.requireNonNull(term, "term");
        this.success    = success;
        this.matchIndex = Objects.requireNonNull(matchIndex, "matchIndex");
        this.conflictTerm = Objects.requireNonNull(conflictTerm, "conflictTerm");
        this.conflictFirstIndex = Objects.requireNonNull(conflictFirstIndex, "conflictFirstIndex");
    }

    public Term     term()       { return term; }
    public boolean  success()    { return success; }
    public LogIndex matchIndex() { return matchIndex; }
    public Term     conflictTerm()       { return conflictTerm; }
    public LogIndex conflictFirstIndex() { return conflictFirstIndex; }

    @Override
    public String toString() {
        return "AppendEntriesResponse{term=" + term + ", success=" + success
            + ", matchIndex=" + matchIndex + "}";
    }
}
