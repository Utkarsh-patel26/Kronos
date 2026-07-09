package io.kronos.fuzz;

import com.code_intelligence.jazzer.junit.FuzzTest;
import io.kronos.common.model.LogIndex;
import io.kronos.server.kv.KvStateMachine;

/**
 * Coverage-guided fuzz harness for {@link KvStateMachine#apply}.
 *
 * <p>Invariant: {@code KvStateMachine.apply} must never throw for any byte
 * sequence.  Per CLAUDE.md: "malformed commands logged + ignored".  An
 * unchecked exception escaping {@code apply} is a crash bug that would kill
 * the Raft apply loop.
 */
public class CommandDecodeFuzz {

    // Reuse a single state machine across iterations for speed; apply() is
    // deterministic per entry and the fuzzer will exercise many call sites.
    private static final KvStateMachine SM = new KvStateMachine();

    @FuzzTest
    public void fuzzApply(byte[] data) {
        // Use a fixed index of 1 — the state machine does not validate that
        // indices are monotonic, and we only care about the decode/apply path.
        SM.apply(LogIndex.of(1), data);
        // No exception expected for any input.
    }
}
