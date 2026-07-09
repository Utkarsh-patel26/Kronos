package io.kronos.network.codec;

import io.kronos.common.model.LogEntry;
import io.kronos.common.model.LogIndex;
import io.kronos.common.model.NodeId;
import io.kronos.common.model.Term;
import io.kronos.network.rpc.message.AppendEntriesRequest;
import io.kronos.network.rpc.message.AppendEntriesResponse;

import java.io.*;
import java.util.ArrayList;
import java.util.List;

/**
 * Binary codec for AppendEntries request and response.
 *
 * Request wire layout:
 *   [8]    term
 *   [2+N]  leaderId  (DataOutputStream.writeUTF — 2-byte length + UTF-8)
 *   [8]    prevLogIndex
 *   [8]    prevLogTerm
 *   [4]    entry count
 *   per entry:
 *     [8]  entry.term
 *     [8]  entry.index
 *     [4]  payload length
 *     [N]  payload bytes
 *   [8]    leaderCommit
 *
 * Response wire layout:
 *   [8]  term
 *   [1]  success (1=true, 0=false)
 *   [8]  matchIndex
 */
public final class AppendEntriesCodec {

    /** Minimum on-wire bytes for one log entry: term(8) + index(8) + payloadLen(4). */
    private static final int MIN_ENTRY_BYTES = 20;

    private AppendEntriesCodec() {}

    public static byte[] encodeRequest(AppendEntriesRequest req) {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream dos = new DataOutputStream(baos);
            dos.writeLong(req.term().value());
            dos.writeUTF(req.leaderId().value());
            dos.writeLong(req.prevLogIndex().value());
            dos.writeLong(req.prevLogTerm().value());
            dos.writeInt(req.entries().size());
            for (LogEntry e : req.entries()) {
                dos.writeLong(e.term().value());
                dos.writeLong(e.index().value());
                dos.writeInt(e.payloadLength());
                e.writePayloadTo(dos);
            }
            dos.writeLong(req.leaderCommit().value());
            dos.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("encode AppendEntriesRequest", e);
        }
    }

    public static AppendEntriesRequest decodeRequest(byte[] data) {
        try {
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data));
            Term            term         = Term.of(dis.readLong());
            NodeId          leaderId     = NodeId.of(dis.readUTF());
            LogIndex        prevLogIndex = LogIndex.of(dis.readLong());
            Term            prevLogTerm  = Term.of(dis.readLong());
            int             count        = dis.readInt();
            // Guard against a malicious/corrupt frame claiming a huge entry count:
            // each entry needs at least term(8)+index(8)+pLen(4) = 20 bytes on the
            // wire, so a count larger than that can never be satisfied. Allocating
            // an ArrayList sized to an attacker-controlled count would OOM the node.
            if (count < 0 || count > dis.available() / MIN_ENTRY_BYTES) {
                throw new IOException("invalid AppendEntries entry count: " + count);
            }
            List<LogEntry>  entries      = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                Term   eTerm   = Term.of(dis.readLong());
                LogIndex eIdx  = LogIndex.of(dis.readLong());
                int    pLen    = dis.readInt();
                // Same defence for the per-entry payload length.
                if (pLen < 0 || pLen > dis.available()) {
                    throw new IOException("invalid AppendEntries payload length: " + pLen);
                }
                byte[] payload = new byte[pLen];
                dis.readFully(payload);
                entries.add(new LogEntry(eTerm, eIdx, payload));
            }
            LogIndex leaderCommit = LogIndex.of(dis.readLong());
            return new AppendEntriesRequest(term, leaderId, prevLogIndex, prevLogTerm,
                                            entries, leaderCommit);
        } catch (IOException e) {
            throw new UncheckedIOException("decode AppendEntriesRequest", e);
        }
    }

    public static byte[] encodeResponse(AppendEntriesResponse resp) {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(33);
            DataOutputStream dos = new DataOutputStream(baos);
            dos.writeLong(resp.term().value());
            dos.writeBoolean(resp.success());
            dos.writeLong(resp.matchIndex().value());
            dos.writeLong(resp.conflictTerm().value());
            dos.writeLong(resp.conflictFirstIndex().value());
            dos.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("encode AppendEntriesResponse", e);
        }
    }

    public static AppendEntriesResponse decodeResponse(byte[] data) {
        try {
            DataInputStream dis   = new DataInputStream(new ByteArrayInputStream(data));
            Term     term         = Term.of(dis.readLong());
            boolean  success      = dis.readBoolean();
            LogIndex matchIndex   = LogIndex.of(dis.readLong());
            // Conflict hints (fast backup) — absent in frames from older builds.
            Term     conflictTerm = Term.ZERO;
            LogIndex conflictFirst = LogIndex.ZERO;
            if (dis.available() >= 16) {
                conflictTerm  = Term.of(dis.readLong());
                conflictFirst = LogIndex.of(dis.readLong());
            }
            return new AppendEntriesResponse(term, success, matchIndex,
                                             conflictTerm, conflictFirst);
        } catch (IOException e) {
            throw new UncheckedIOException("decode AppendEntriesResponse", e);
        }
    }
}
