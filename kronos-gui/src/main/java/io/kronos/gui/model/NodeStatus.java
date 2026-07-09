package io.kronos.gui.model;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * A snapshot of one node's state, as reported by its own {@code GET /cluster}
 * endpoint (or a synthetic "unreachable" status when the node cannot be polled).
 *
 * @param baseUrl     the HTTP base URL the dashboard polled, e.g. http://127.0.0.1:8001
 * @param nodeId      the node's logical id (the baseUrl until the first successful poll)
 * @param role        FOLLOWER / CANDIDATE / LEADER, or "UNKNOWN" when unreachable
 * @param term        current Raft term
 * @param commitIndex highest committed log index on this node
 * @param lastApplied highest log index applied to the state machine
 * @param leaderId    the leader this node currently recognises, or null
 * @param reachable   whether the last poll succeeded
 * @param peers       this node's view of its peers
 */
public record NodeStatus(String baseUrl,
                         String nodeId,
                         String role,
                         long term,
                         long commitIndex,
                         long lastApplied,
                         String leaderId,
                         boolean reachable,
                         List<PeerView> peers) {

    public NodeStatus {
        peers = Collections.unmodifiableList(new ArrayList<>(peers));
    }

    public static final String ROLE_UNKNOWN = "UNKNOWN";

    /** Builds the placeholder status shown for a node that failed to respond. */
    public static NodeStatus unreachable(String baseUrl, String nodeId) {
        return new NodeStatus(baseUrl, nodeId, ROLE_UNKNOWN, 0, 0, 0, null, false, List.of());
    }

    public boolean isLeader() {
        return "LEADER".equals(role);
    }
}
