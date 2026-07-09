package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.kronos.common.model.NodeId;
import io.kronos.raft.core.RaftNode;
import io.kronos.raft.core.RaftRole;
import io.kronos.server.kv.CommandEncoder;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Handles replication and execution of deterministic server-side scripts (Item 149).
 * POST /admin/script
 */
public final class ScriptHandler implements HttpHandler {

    private final RaftNode raft;
    private final Map<NodeId, String> peerHttpAddresses;

    public ScriptHandler(RaftNode raft, Map<NodeId, String> peerHttpAddresses) {
        this.raft = raft;
        this.peerHttpAddresses = peerHttpAddresses;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
                return;
            }

            // Redirect non-leaders
            if (raft.role() != RaftRole.LEADER) {
                NodeId leader = raft.currentLeader();
                if (leader != null) {
                    String httpAddr = peerHttpAddresses.get(leader);
                    if (httpAddr != null) {
                        String location = KeysHandler.toUrl(httpAddr) + "/admin/script";
                        ex.getResponseHeaders().set("Location", location);
                        KeysHandler.sendText(ex, 307, "Redirecting to leader");
                        return;
                    }
                }
                KeysHandler.sendText(ex, 503, "No leader available");
                return;
            }

            byte[] body = ex.getRequestBody().readAllBytes();
            String script = new String(body, StandardCharsets.UTF_8);

            byte[] command = CommandEncoder.encodeScriptRun(script);
            long rev = raft.appendCommandWithResult(command).get(5, TimeUnit.SECONDS).index().value();

            String resp = "{\"ok\":true,\"revision\":" + rev + "}";
            KeysHandler.sendJson(ex, 200, resp);
        } catch (Exception e) {
            KeysHandler.sendText(ex, 500, "{\"error\":\"" + KeysHandler.escape(e.getMessage()) + "\"}");
        } finally {
            ex.close();
        }
    }
}
