package io.kronos.raft.core;

import io.kronos.common.model.LogIndex;

/**
 * Outcome of a committed client command: the log index it committed at, plus the
 * state machine's {@link StateMachine#applyWithResult apply result} (e.g. whether
 * a CAS swap matched). {@code result} is null for commands that produce none.
 */
public record CommitResult(LogIndex index, Object result) { }
