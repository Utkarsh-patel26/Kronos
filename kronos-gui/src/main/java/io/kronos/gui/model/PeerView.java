package io.kronos.gui.model;

/**
 * One peer entry from a node's {@code GET /cluster} response, describing how far
 * that peer has replicated from the reporting node's point of view.
 *
 * @param nodeId     the peer's logical id
 * @param matchIndex highest log index known to be replicated on the peer
 * @param nextIndex  next index the leader will send to the peer
 * @param lagMs      milliseconds since the peer was last heard from, or -1 if never
 */
public record PeerView(String nodeId, long matchIndex, long nextIndex, long lagMs) {
}
