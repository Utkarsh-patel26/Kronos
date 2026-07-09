package io.kronos.common.config;

import io.kronos.common.model.NodeId;

import java.util.Objects;

/**
 * Address of another cluster member. The pair (host, raftPort) identifies
 * the socket used for internal Raft RPCs; the nodeId is the peer's stable
 * logical identity.
 *
 * <p>The optional {@code electionPriority} (item 43) lets operators tag nodes with a
 * preference score (0–255; higher = preferred leader). A follower that has a higher
 * priority than an incoming candidate briefly delays its vote grant so a higher-priority
 * node has time to start its own election and win instead. Default 0 means no preference.
 */
public record PeerConfig(NodeId nodeId, String host, int raftPort, int electionPriority) {

    /** Backward-compatible constructor without priority — defaults to 0. */
    public PeerConfig(NodeId nodeId, String host, int raftPort) {
        this(nodeId, host, raftPort, 0);
    }

    public PeerConfig {
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(host, "host");
        if (host.isBlank()) {
            throw new IllegalArgumentException("peer host must not be blank");
        }
        if (raftPort <= 0 || raftPort > 65_535) {
            throw new IllegalArgumentException("peer raftPort out of range: " + raftPort);
        }
        if (electionPriority < 0 || electionPriority > 255) {
            throw new IllegalArgumentException(
                "electionPriority must be 0–255, got: " + electionPriority);
        }
    }

    @Override
    public String toString() {
        return nodeId + "@" + host + ":" + raftPort;
    }
}
