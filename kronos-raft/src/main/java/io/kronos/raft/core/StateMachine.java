package io.kronos.raft.core;

import io.kronos.common.model.LogIndex;

/**
 * Applied to each committed log entry in index order, exactly once.
 * Implementations must be deterministic — all nodes applying the same
 * sequence of entries must reach identical state.
 */
@FunctionalInterface
public interface StateMachine {
    void apply(LogIndex index, byte[] command);

    /**
     * As {@link #apply} but returns an operation result (e.g. whether a CAS swap
     * matched) that the leader pipes back to the waiting client through the
     * pending-commit future. The result must be derived deterministically from
     * the command and prior state; it is not replicated. Default: apply, no result.
     */
    default Object applyWithResult(LogIndex index, byte[] command) {
        apply(index, command);
        return null;
    }
}
