package io.kronos.network.protocol;

import java.util.Arrays;
import java.util.Objects;

public final class Frame {

    /** Maximum permitted body size (64 MiB). */
    public static final int MAX_BODY_LEN = 64 * 1024 * 1024;

    /**
     * Current protocol version embedded in the high byte of the type-code field.
     * Version 0 is the legacy wire format (high byte = 0x00, backward compatible).
     * Version 1 is the first versioned format supporting rolling upgrades.
     */
    public static final int CURRENT_VERSION = 1;

    private final MessageType type;
    private final int         reqId;
    private final byte[]      body;
    private final int         version;

    /** Backward-compatible constructor — sets version to 0 (legacy). */
    public Frame(MessageType type, int reqId, byte[] body) {
        this(type, reqId, body, 0);
    }

    /** Full constructor with explicit protocol version. */
    public Frame(MessageType type, int reqId, byte[] body, int version) {
        this.type    = Objects.requireNonNull(type, "type");
        this.reqId   = reqId;
        this.version = version;
        Objects.requireNonNull(body, "body");
        if (body.length > MAX_BODY_LEN) {
            throw new ProtocolException("body too large: " + body.length);
        }
        this.body = body.clone();
    }

    public MessageType type()    { return type; }
    public int         reqId()   { return reqId; }
    public int         version() { return version; }

    /** Defensive copy on every call — callers cannot mutate frame state. */
    public byte[] body() { return body.clone(); }

    /** Raw body reference for internal use by codec and encoder — no copy. */
    byte[] bodyRaw() { return body; }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Frame f)) {
            return false;
        }
        return reqId == f.reqId && type == f.type && Arrays.equals(body, f.body);
    }

    @Override
    public int hashCode() {
        int h = Objects.hash(type, reqId);
        return 31 * h + Arrays.hashCode(body);
    }

    @Override
    public String toString() {
        return "Frame{type=" + type + ", reqId=" + reqId
            + ", bodyLen=" + body.length + ", version=" + version + "}";
    }
}
