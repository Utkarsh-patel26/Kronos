package io.kronos.network.rpc.message;

import io.kronos.common.model.Term;

import java.util.Objects;

/**
 * Response to an InstallSnapshot RPC.
 *
 * <p>{@code success} reports whether the follower accepted the chunk (and, for
 * the final chunk, successfully installed the snapshot). The leader only
 * advances {@code matchIndex}/{@code nextIndex} for a peer when it receives a
 * successful response for the final chunk — a failed install must not be
 * mistaken for progress, which could otherwise let the leader commit an entry
 * the follower never actually has.
 *
 * <p>{@code assembledBytes} tells the leader how many bytes the follower has
 * accumulated in its assembly temp file. On a transient failure (lost chunk,
 * transient I/O error) the leader can resume streaming from that offset rather
 * than always restarting from 0, halving average transfer cost for large
 * snapshots on flaky links.
 */
public final class InstallSnapshotResponse {

    private final Term    term;
    private final boolean success;
    /** Bytes the follower has durably assembled so far (0 = start fresh). */
    private final long    assembledBytes;

    public InstallSnapshotResponse(Term term, boolean success) {
        this(term, success, 0L);
    }

    public InstallSnapshotResponse(Term term, boolean success, long assembledBytes) {
        this.term           = Objects.requireNonNull(term, "term");
        this.success        = success;
        this.assembledBytes = Math.max(0, assembledBytes);
    }

    public Term    term()           { return term; }
    public boolean success()        { return success; }
    public long    assembledBytes() { return assembledBytes; }

    @Override
    public String toString() {
        return "InstallSnapshotResponse{term=" + term + ", success=" + success
            + ", assembledBytes=" + assembledBytes + "}";
    }
}
