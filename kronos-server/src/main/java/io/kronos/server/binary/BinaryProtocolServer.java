package io.kronos.server.binary;

import io.kronos.common.log.KronosLogger;
import io.kronos.network.channel.ConnectionContext;
import io.kronos.network.channel.NioServer;
import io.kronos.network.protocol.Frame;
import io.kronos.network.protocol.FrameEncoder;
import io.kronos.network.protocol.MessageType;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.server.kv.CommandEncoder;
import io.kronos.server.kv.KvStateMachine;

import java.io.DataInputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Handles client-facing TCP connections using the binary multiplexed protocol (Item 66).
 */
public final class BinaryProtocolServer {

    private static final KronosLogger log = KronosLogger.forClass(BinaryProtocolServer.class);

    private final RaftNode raft;
    private final KvStateMachine sm;
    private final NioServer server;
    private final ConcurrentMap<String, Set<ConnectionContext>> watchListeners = new ConcurrentHashMap<>();

    public BinaryProtocolServer(String host, int port, RaftNode raft, KvStateMachine sm) throws IOException {
        this.raft = raft;
        this.sm = sm;
        this.server = new NioServer(host, port, this::handleInboundFrame);

        // Register global listener to push watch notifications to TCP clients
        this.sm.addGlobalListener(ev -> {
            Set<ConnectionContext> ctxs = watchListeners.get(ev.key());
            if (ctxs != null) {
                byte[] val = ev.value() != null ? ev.value() : new byte[0];
                // Frame format: [UTF key][value]
                ByteArrayOutputStream baos = new ByteArrayOutputStream();
                try (DataOutputStream dos = new DataOutputStream(baos)) {
                    dos.writeUTF(ev.key());
                    dos.writeInt(val.length);
                    dos.write(val);
                    dos.writeLong(ev.rev());
                } catch (IOException ignored) {}
                byte[] body = baos.toByteArray();

                Frame notification = new Frame(MessageType.CLIENT_WATCH_RESPONSE, 0, body);
                java.nio.ByteBuffer buf = FrameEncoder.encode(notification);
                for (ConnectionContext ctx : ctxs) {
                    try {
                        server.enqueueWrite(ctx, buf.duplicate());
                    } catch (Exception ignored) {}
                }
            }
        });
    }

    public void start() {
        new Thread(server, "kronos-binary-protocol-nio-server").start();
        log.info("Binary Client Protocol server started on port %d", server.localPort());
    }

    public void stop() {
        server.stop();
    }

    private void handleInboundFrame(Frame frame, ConnectionContext ctx) {
        try {
            switch (frame.type()) {
                case CLIENT_GET_REQUEST -> handleGet(frame, ctx);
                case CLIENT_PUT_REQUEST -> handlePut(frame, ctx);
                case CLIENT_DELETE_REQUEST -> handleDelete(frame, ctx);
                case CLIENT_WATCH_REQUEST -> handleWatch(frame, ctx);
                default -> {
                    Frame err = new Frame(frame.type().responseType(), frame.reqId(), "Unsupported request".getBytes(StandardCharsets.UTF_8));
                    server.enqueueWrite(ctx, FrameEncoder.encode(err));
                }
            }
        } catch (Exception e) {
            log.error("Error handling binary client frame: %s", e.getMessage());
        }
    }

    private void handleGet(Frame frame, ConnectionContext ctx) throws IOException {
        String key = new String(frame.body(), StandardCharsets.UTF_8);
        byte[] value = sm.get(key);
        byte[] body = value != null ? value : new byte[0];
        Frame resp = new Frame(MessageType.CLIENT_GET_RESPONSE, frame.reqId(), body);
        server.enqueueWrite(ctx, FrameEncoder.encode(resp));
    }

    private void handlePut(Frame frame, ConnectionContext ctx) throws IOException {
        if (raft.role() != RaftRole.LEADER) {
            Frame resp = new Frame(MessageType.CLIENT_PUT_RESPONSE, frame.reqId(), "Not Leader".getBytes(StandardCharsets.UTF_8));
            server.enqueueWrite(ctx, FrameEncoder.encode(resp));
            return;
        }

        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(frame.body()));
        String key = dis.readUTF();
        int valLen = dis.readInt();
        byte[] value = new byte[valLen];
        dis.readFully(value);

        byte[] command = CommandEncoder.encodePut(key, value);
        raft.appendCommandWithResult(command).thenAccept(res -> {
            Frame resp = new Frame(MessageType.CLIENT_PUT_RESPONSE, frame.reqId(), "OK".getBytes(StandardCharsets.UTF_8));
            server.enqueueWrite(ctx, FrameEncoder.encode(resp));
        }).exceptionally(e -> {
            Frame resp = new Frame(MessageType.CLIENT_PUT_RESPONSE, frame.reqId(), e.getMessage().getBytes(StandardCharsets.UTF_8));
            server.enqueueWrite(ctx, FrameEncoder.encode(resp));
            return null;
        });
    }

    private void handleDelete(Frame frame, ConnectionContext ctx) throws IOException {
        if (raft.role() != RaftRole.LEADER) {
            Frame resp = new Frame(MessageType.CLIENT_DELETE_RESPONSE, frame.reqId(), "Not Leader".getBytes(StandardCharsets.UTF_8));
            server.enqueueWrite(ctx, FrameEncoder.encode(resp));
            return;
        }

        String key = new String(frame.body(), StandardCharsets.UTF_8);
        byte[] command = CommandEncoder.encodeDelete(key);
        raft.appendCommandWithResult(command).thenAccept(res -> {
            Frame resp = new Frame(MessageType.CLIENT_DELETE_RESPONSE, frame.reqId(), "OK".getBytes(StandardCharsets.UTF_8));
            server.enqueueWrite(ctx, FrameEncoder.encode(resp));
        }).exceptionally(e -> {
            Frame resp = new Frame(MessageType.CLIENT_DELETE_RESPONSE, frame.reqId(), e.getMessage().getBytes(StandardCharsets.UTF_8));
            server.enqueueWrite(ctx, FrameEncoder.encode(resp));
            return null;
        });
    }

    private void handleWatch(Frame frame, ConnectionContext ctx) throws IOException {
        String key = new String(frame.body(), StandardCharsets.UTF_8);
        watchListeners.computeIfAbsent(key, k -> ConcurrentHashMap.newKeySet()).add(ctx);

        Frame resp = new Frame(MessageType.CLIENT_WATCH_RESPONSE, frame.reqId(), "WATCH_ACTIVE".getBytes(StandardCharsets.UTF_8));
        server.enqueueWrite(ctx, FrameEncoder.encode(resp));
    }
}
