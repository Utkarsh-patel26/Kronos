package io.kronos.network.codec;

import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;
import io.kronos.common.model.Term;
import io.kronos.network.rpc.message.InstallSnapshotRequest;
import io.kronos.network.rpc.message.InstallSnapshotResponse;

import java.io.*;

/**
 * Binary codec for InstallSnapshot request and response.
 *
 * Request wire layout:
 *   [8]    term
 *   [2+N]  leaderId (writeUTF)
 *   [8]    lastIncludedIndex
 *   [8]    lastIncludedTerm
 *   [4]    offset
 *   [4]    data length
 *   [N]    data bytes
 *   [1]    done
 *
 * Response wire layout:
 *   [8]  term
 *   [1]  success
 *   [8]  assembledBytes (bytes the follower has durably accumulated; 0 = start fresh)
 */
public final class InstallSnapshotCodec {

    private InstallSnapshotCodec() {}

    /** HMAC-SHA256 produces exactly 32 bytes. */
    private static final int HMAC_LEN = 32;

    public static byte[] encodeRequest(InstallSnapshotRequest req) {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream dos = new DataOutputStream(baos);
            dos.writeLong(req.term().value());
            dos.writeUTF(req.leaderId().value());
            dos.writeLong(req.lastIncludedIndex().value());
            dos.writeLong(req.lastIncludedTerm().value());
            dos.writeInt(req.offset());
            byte[] data = req.data();
            dos.writeInt(data.length);
            dos.write(data);
            dos.writeBoolean(req.done());
            // Issue 206: optional HMAC field — only written when non-null.
            // Old decoders stop at `done` and ignore the trailing bytes (backward compat).
            byte[] hmac = req.snapshotHmac();
            if (hmac != null && hmac.length == HMAC_LEN) {
                dos.write(hmac);
            }
            dos.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("encode InstallSnapshotRequest", e);
        }
    }

    public static InstallSnapshotRequest decodeRequest(byte[] raw) {
        try {
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(raw));
            Term     term              = Term.of(dis.readLong());
            NodeId   leaderId          = NodeId.of(dis.readUTF());
            LogIndex lastIncludedIndex = LogIndex.of(dis.readLong());
            Term     lastIncludedTerm  = Term.of(dis.readLong());
            int      offset            = dis.readInt();
            int      dataLen           = dis.readInt();
            // Guard against a malicious/corrupt frame claiming a huge chunk length:
            // allocating new byte[dataLen] for an attacker-controlled dataLen (up to
            // ~2 GB) would OOM the node before readFully ever fails.
            if (dataLen < 0 || dataLen > dis.available()) {
                throw new IOException("invalid InstallSnapshot data length: " + dataLen);
            }
            byte[]   data              = new byte[dataLen];
            dis.readFully(data);
            boolean  done              = dis.readBoolean();
            // Issue 206: read the optional HMAC if present (exactly HMAC_LEN bytes after done).
            byte[] snapshotHmac = null;
            if (dis.available() >= HMAC_LEN) {
                snapshotHmac = new byte[HMAC_LEN];
                dis.readFully(snapshotHmac);
            }
            return new InstallSnapshotRequest(term, leaderId, lastIncludedIndex,
                                              lastIncludedTerm, offset, data, done, snapshotHmac);
        } catch (IOException e) {
            throw new UncheckedIOException("decode InstallSnapshotRequest", e);
        }
    }

    public static byte[] encodeResponse(InstallSnapshotResponse resp) {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(17);
            DataOutputStream dos = new DataOutputStream(baos);
            dos.writeLong(resp.term().value());
            dos.writeBoolean(resp.success());
            dos.writeLong(resp.assembledBytes());
            dos.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("encode InstallSnapshotResponse", e);
        }
    }

    public static InstallSnapshotResponse decodeResponse(byte[] data) {
        try {
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data));
            Term    term           = Term.of(dis.readLong());
            boolean success        = dis.readBoolean();
            // assembledBytes added in v2 of this codec; default to 0 for older peers.
            long    assembledBytes = dis.available() >= 8 ? dis.readLong() : 0L;
            return new InstallSnapshotResponse(term, success, assembledBytes);
        } catch (IOException e) {
            throw new UncheckedIOException("decode InstallSnapshotResponse", e);
        }
    }
}
