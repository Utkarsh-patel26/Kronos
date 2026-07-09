package io.kronos.network.codec;

import io.kronos.common.model.NodeId;
import io.kronos.common.model.Term;
import io.kronos.network.rpc.message.TimeoutNowRequest;
import io.kronos.network.rpc.message.TimeoutNowResponse;

import java.io.*;

/**
 * Binary codec for TimeoutNow request and response (Item 33).
 *
 * Request wire layout:
 *   [8]    term
 *   [2+N]  leaderId (writeUTF)
 *
 * Response wire layout:
 *   [8]    term
 *   [1]    success
 */
public final class TimeoutNowCodec {

    private TimeoutNowCodec() {}

    public static byte[] encodeRequest(TimeoutNowRequest req) {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream dos = new DataOutputStream(baos);
            dos.writeLong(req.term().value());
            dos.writeUTF(req.leaderId().value());
            dos.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("encode TimeoutNowRequest", e);
        }
    }

    public static TimeoutNowRequest decodeRequest(byte[] raw) {
        try {
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(raw));
            Term   term     = Term.of(dis.readLong());
            NodeId leaderId = NodeId.of(dis.readUTF());
            return new TimeoutNowRequest(term, leaderId);
        } catch (IOException e) {
            throw new UncheckedIOException("decode TimeoutNowRequest", e);
        }
    }

    public static byte[] encodeResponse(TimeoutNowResponse resp) {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(9);
            DataOutputStream dos = new DataOutputStream(baos);
            dos.writeLong(resp.term().value());
            dos.writeBoolean(resp.success());
            dos.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("encode TimeoutNowResponse", e);
        }
    }

    public static TimeoutNowResponse decodeResponse(byte[] raw) {
        try {
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(raw));
            Term    term    = Term.of(dis.readLong());
            boolean success = dis.readBoolean();
            return new TimeoutNowResponse(term, success);
        } catch (IOException e) {
            throw new UncheckedIOException("decode TimeoutNowResponse", e);
        }
    }
}
