package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.raft.core.RaftNode;

import java.io.IOException;

/**
 * Handles {@code GET /version} — returns node identity and protocol version.
 *
 * <p>Always accessible without authentication (like {@code /health}) so tooling
 * can discover what version is running before presenting credentials.
 */
final class VersionHandler implements HttpHandler {

    /** Human-readable build version tag. */
    static final String BUILD_VERSION = "1.0.0";
    /** Wire-protocol version shared by all nodes in a compatible cluster. */
    static final int PROTOCOL_VERSION = 1;

    private final RaftNode raft;

    VersionHandler(RaftNode raft) {
        this.raft = raft;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            if (!"GET".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
                return;
            }
            String body = "{\"nodeId\":\""
                + KeysHandler.escape(raft.id().value()) + "\""
                + ",\"version\":\"" + BUILD_VERSION + "\""
                + ",\"protocolVersion\":" + PROTOCOL_VERSION
                + "}";
            KeysHandler.sendJson(ex, 200, body);
        } finally {
            ex.close();
        }
    }
}
