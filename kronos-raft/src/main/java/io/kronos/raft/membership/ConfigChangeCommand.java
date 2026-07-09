package io.kronos.raft.membership;

import java.io.*;

/**
 * Item 32 — binary codec for cluster membership change log entries.
 *
 * <p>Config-change entries are intercepted by {@link io.kronos.raft.core.RaftNode}
 * during {@code applyCommitted} before the command reaches the KV state machine.
 * They are identified by a 4-byte magic header that cannot collide with any KV
 * command (KV commands start with 0x01–0x12 or 0xFF).
 *
 * <h3>Wire layout</h3>
 * <pre>
 *   [4]  magic   = 0x5241_4643  ("RAFC" — Raft Config)
 *   [1]  action  = 0x01 (ADD_VOTER) | 0x02 (REMOVE_VOTER)
 *   [2+] nodeId  (writeUTF)
 *   [2+] host    (writeUTF; empty for REMOVE_VOTER)
 *   [4]  raftPort (int; 0 for REMOVE_VOTER)
 *   [4]  httpPort (int; 0 for REMOVE_VOTER)
 * </pre>
 */
public final class ConfigChangeCommand {

    /** 4-byte magic: "RAFC" = 0x52414643. Safely distinct from all KV command bytes. */
    public static final int MAGIC = 0x52414643;

    public static final byte ADD_VOTER    = 0x01;
    public static final byte REMOVE_VOTER = 0x02;

    private ConfigChangeCommand() {}

    /** Returns true iff {@code cmd} is a config-change entry. */
    public static boolean isConfigChange(byte[] cmd) {
        if (cmd == null || cmd.length < 4) {
            return false;
        }
        int magic = ((cmd[0] & 0xFF) << 24)
                  | ((cmd[1] & 0xFF) << 16)
                  | ((cmd[2] & 0xFF) << 8)
                  |  (cmd[3] & 0xFF);
        return magic == MAGIC;
    }

    /** Encode an ADD_VOTER or REMOVE_VOTER command. */
    public static byte[] encode(byte action, String nodeId, String host, int raftPort, int httpPort) {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream dos = new DataOutputStream(baos);
            dos.writeInt(MAGIC);
            dos.writeByte(action);
            dos.writeUTF(nodeId);
            dos.writeUTF(host == null ? "" : host);
            dos.writeInt(raftPort);
            dos.writeInt(httpPort);
            dos.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("encode ConfigChange", e);
        }
    }

    /** Decode a config change entry; caller must check {@link #isConfigChange} first. */
    public static Decoded decode(byte[] cmd) {
        try {
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(cmd));
            int magic = dis.readInt();
            if (magic != MAGIC) {
                throw new IOException("not a config change entry (magic=" + Integer.toHexString(magic) + ")");
            }
            byte   action   = dis.readByte();
            String nodeId   = dis.readUTF();
            String host     = dis.readUTF();
            int    raftPort = dis.readInt();
            int    httpPort = dis.readInt();
            return new Decoded(action, nodeId, host, raftPort, httpPort);
        } catch (IOException e) {
            throw new UncheckedIOException("decode ConfigChange", e);
        }
    }

    /** Decoded membership change record. */
    public record Decoded(byte action, String nodeId, String host, int raftPort, int httpPort) {
        public boolean isAdd()    { return action == ADD_VOTER; }
        public boolean isRemove() { return action == REMOVE_VOTER; }
    }
}
