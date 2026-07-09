package io.kronos.network.protocol;

public enum MessageType {

    APPEND_ENTRIES_REQUEST   ((short) 0x01),
    APPEND_ENTRIES_RESPONSE  ((short) 0x02),
    REQUEST_VOTE_REQUEST     ((short) 0x03),
    REQUEST_VOTE_RESPONSE    ((short) 0x04),
    INSTALL_SNAPSHOT_REQUEST ((short) 0x05),
    INSTALL_SNAPSHOT_RESPONSE((short) 0x06),
    // PreVote (item 7): a candidate first asks peers whether they *would* grant a vote
    // at term+1, WITHOUT anyone bumping their term, so a partitioned node cannot inflate
    // its term and disrupt the live leader on heal. Wire-compatible with RequestVote —
    // same request/response record shape, reuses RequestVoteCodec.
    PRE_VOTE_REQUEST         ((short) 0x07),
    PRE_VOTE_RESPONSE        ((short) 0x08),
    // Item 27 — cluster peer authentication. Must be the first frame sent on every
    // outbound TCP connection when cluster.secret is configured. The server validates
    // the HMAC-SHA256 handshake and rejects all Raft RPCs from unauthenticated peers.
    CLUSTER_AUTH             ((short) 0x09),
    CLUSTER_AUTH_RESPONSE    ((short) 0x0A),
    // Item 33 — leadership transfer. Sent by a leader to a target follower to request
    // it start an immediate election, bypassing PreVote and the election timeout.
    TIMEOUT_NOW_REQUEST      ((short) 0x0B),
    TIMEOUT_NOW_RESPONSE     ((short) 0x0C),
    CLIENT_GET_REQUEST       ((short) 0x10),
    CLIENT_GET_RESPONSE      ((short) 0x11),
    CLIENT_PUT_REQUEST       ((short) 0x12),
    CLIENT_PUT_RESPONSE      ((short) 0x13),
    CLIENT_DELETE_REQUEST    ((short) 0x14),
    CLIENT_DELETE_RESPONSE   ((short) 0x15),
    CLIENT_WATCH_REQUEST     ((short) 0x16),
    CLIENT_WATCH_RESPONSE    ((short) 0x17);

    public final short code;

    MessageType(short code) {
        this.code = code;
    }

    public static MessageType fromCode(short code) {
        for (MessageType t : values()) {
            if (t.code == code) {
                return t;
            }
        }
        throw new ProtocolException("unknown message type: 0x" + Integer.toHexString(code & 0xFFFF));
    }

    public MessageType responseType() {
        return switch (this) {
            case APPEND_ENTRIES_REQUEST    -> APPEND_ENTRIES_RESPONSE;
            case REQUEST_VOTE_REQUEST      -> REQUEST_VOTE_RESPONSE;
            case INSTALL_SNAPSHOT_REQUEST  -> INSTALL_SNAPSHOT_RESPONSE;
            case PRE_VOTE_REQUEST          -> PRE_VOTE_RESPONSE;
            case CLUSTER_AUTH             -> CLUSTER_AUTH_RESPONSE;
            case TIMEOUT_NOW_REQUEST      -> TIMEOUT_NOW_RESPONSE;
            case CLIENT_GET_REQUEST        -> CLIENT_GET_RESPONSE;
            case CLIENT_PUT_REQUEST        -> CLIENT_PUT_RESPONSE;
            case CLIENT_DELETE_REQUEST     -> CLIENT_DELETE_RESPONSE;
            case CLIENT_WATCH_REQUEST      -> CLIENT_WATCH_RESPONSE;
            default -> throw new ProtocolException("no response type for: " + this);
        };
    }

    public boolean isRequest() {
        return this == APPEND_ENTRIES_REQUEST
            || this == REQUEST_VOTE_REQUEST
            || this == INSTALL_SNAPSHOT_REQUEST
            || this == PRE_VOTE_REQUEST
            || this == CLUSTER_AUTH
            || this == TIMEOUT_NOW_REQUEST
            || this == CLIENT_GET_REQUEST
            || this == CLIENT_PUT_REQUEST
            || this == CLIENT_DELETE_REQUEST
            || this == CLIENT_WATCH_REQUEST;
    }
}
