package io.kronos.server.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

import java.io.IOException;
import java.util.Map;

/**
 * Handles the /debug context — chaos-testing hooks driven by the GUI dashboard.
 *
 * <p>These endpoints are only registered when {@code debug.enabled=true} in the
 * node config, since they deliberately disrupt the running node:
 *
 * <ul>
 *   <li>{@code POST /debug/kill}       — tears down this node (Raft + network + HTTP)
 *       so the rest of the cluster must run a new election. The node does not
 *       come back until the process is restarted.</li>
 *   <li>{@code POST /debug/delay?ms=N} — injects an artificial delay of N ms before
 *       handling any request (item 85). N=0 disables the delay.</li>
 *   <li>{@code POST /debug/reset}      — resets all fault-injection flags (item 85).</li>
 * </ul>
 *
 * <p>The {@code /debug/raft} inspector endpoint ({@link RaftInspectorHandler}) is
 * registered separately because it is a GET (not a POST) and does not require the
 * kill action reference.
 */
final class DebugHandler implements HttpHandler {

    private final Runnable killAction;

    DebugHandler(Runnable killAction) {
        this.killAction = killAction;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        try {
            // Item 85 — apply any active fault injection delay before handling.
            // The delay is intentionally applied *inside* the handler so the watchdog
            // timer is already running; a large delay will be cut off by the 15 s deadline
            // rather than accumulating silently.
            int delayMs = FaultInjector.injectDelayMs;
            if (delayMs > 0) {
                try {
                    Thread.sleep(delayMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }

            if (!"POST".equals(ex.getRequestMethod())) {
                KeysHandler.sendText(ex, 405, "Method Not Allowed");
                return;
            }
            String path = ex.getRequestURI().getPath();
            switch (path) {
                case "/debug/kill" -> {
                    // Respond before tearing the node down — the kill runs on a
                    // separate thread so this exchange completes cleanly and the
                    // HTTP server can stop itself without deadlocking.
                    KeysHandler.sendJson(ex, 200, "{\"status\":\"killing\"}");
                    Thread killer = new Thread(killAction, "debug-kill");
                    killer.setDaemon(true);
                    killer.start();
                }
                case "/debug/delay" -> {
                    Map<String, String> q = QueryParams.parse(ex.getRequestURI().getRawQuery());
                    String msStr = q.getOrDefault("ms", "0");
                    int ms;
                    try {
                        ms = Integer.parseInt(msStr.trim());
                        if (ms < 0) ms = 0;
                    } catch (NumberFormatException e) {
                        KeysHandler.sendText(ex, 400, "{\"error\":\"ms must be an integer\"}");
                        return;
                    }
                    FaultInjector.injectDelayMs = ms;
                    KeysHandler.sendJson(ex, 200, "{\"status\":\"ok\",\"delayMs\":" + ms + "}");
                }
                case "/debug/reset" -> {
                    FaultInjector.injectDelayMs = 0;
                    KeysHandler.sendJson(ex, 200, "{\"status\":\"ok\",\"message\":\"fault injection reset\"}");
                }
                default -> KeysHandler.sendText(ex, 404, "{\"error\":\"unknown debug action\"}");
            }
        } finally {
            ex.close();
        }
    }
}
