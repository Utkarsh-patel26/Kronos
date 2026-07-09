package io.kronos.client;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KronosClientTest {

    private HttpServer server1;
    private HttpServer server2;
    private int port1;
    private int port2;

    @BeforeEach
    void setUp() throws IOException {
        server1 = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server1.setExecutor(null);
        server1.start();
        port1 = server1.getAddress().getPort();

        server2 = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server2.setExecutor(null);
        server2.start();
        port2 = server2.getAddress().getPort();
    }

    @AfterEach
    void tearDown() {
        if (server1 != null) server1.stop(0);
        if (server2 != null) server2.stop(0);
    }

    @Test
    void clientInitialization() {
        KronosClient client = new KronosClient("http://127.0.0.1:" + port1, "my-token");
        // No exceptions thrown
    }

    @Test
    void testPutAndGet() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        server1.createContext("/keys/test-key", new HttpHandler() {
            @Override
            public void handle(HttpExchange ex) throws IOException {
                calls.incrementAndGet();
                if ("PUT".equals(ex.getRequestMethod())) {
                    byte[] body = ex.getRequestBody().readAllBytes();
                    assertThat(body).isEqualTo("test-val".getBytes(StandardCharsets.UTF_8));
                    assertThat(ex.getRequestHeaders().getFirst("Idempotency-Key")).isNotBlank();
                    ex.getResponseHeaders().set("Content-Type", "application/json");
                    ex.sendResponseHeaders(200, 0);
                    try (OutputStream os = ex.getResponseBody()) {
                        os.write("{\"status\":\"committed\",\"index\":100}".getBytes(StandardCharsets.UTF_8));
                    }
                } else if ("GET".equals(ex.getRequestMethod())) {
                    ex.getResponseHeaders().set("Content-Type", "application/octet-stream");
                    ex.sendResponseHeaders(200, 0);
                    try (OutputStream os = ex.getResponseBody()) {
                        os.write("test-val".getBytes(StandardCharsets.UTF_8));
                    }
                }
                ex.close();
            }
        });

        KronosClient client = new KronosClient("http://127.0.0.1:" + port1);
        String putRes = client.put("test-key", "test-val".getBytes(StandardCharsets.UTF_8));
        assertThat(putRes).contains("\"status\":\"committed\"").contains("\"index\":100");

        byte[] getRes = client.get("test-key");
        assertThat(getRes).isEqualTo("test-val".getBytes(StandardCharsets.UTF_8));
        assertThat(calls.get()).isEqualTo(2);
    }

    @Test
    void testRedirect307() throws Exception {
        AtomicBoolean server2Called = new AtomicBoolean();
        server2.createContext("/keys/redirect-key", new HttpHandler() {
            @Override
            public void handle(HttpExchange ex) throws IOException {
                server2Called.set(true);
                ex.getResponseHeaders().set("Content-Type", "application/json");
                ex.sendResponseHeaders(200, 0);
                try (OutputStream os = ex.getResponseBody()) {
                    os.write("{\"status\":\"committed\"}".getBytes(StandardCharsets.UTF_8));
                }
                ex.close();
            }
        });

        server1.createContext("/keys/redirect-key", new HttpHandler() {
            @Override
            public void handle(HttpExchange ex) throws IOException {
                ex.getResponseHeaders().set("Location", "http://127.0.0.1:" + port2 + "/keys/redirect-key");
                ex.sendResponseHeaders(307, 0);
                ex.close();
            }
        });

        KronosClient client = new KronosClient("http://127.0.0.1:" + port1);
        String res = client.put("redirect-key", "some-val".getBytes(StandardCharsets.UTF_8));
        assertThat(res).contains("\"status\":\"committed\"");
        assertThat(server2Called.get()).isTrue();
    }

    @Test
    void testFailover() throws Exception {
        AtomicBoolean server2Called = new AtomicBoolean();
        server2.createContext("/keys/failover-key", new HttpHandler() {
            @Override
            public void handle(HttpExchange ex) throws IOException {
                server2Called.set(true);
                ex.getResponseHeaders().set("Content-Type", "application/json");
                ex.sendResponseHeaders(200, 0);
                try (OutputStream os = ex.getResponseBody()) {
                    os.write("{\"status\":\"committed\"}".getBytes(StandardCharsets.UTF_8));
                }
                ex.close();
            }
        });

        // Server 1 is stopped immediately to trigger transport-level failure
        server1.stop(0);

        KronosClient client = new KronosClient(List.of(
            "http://127.0.0.1:" + port1,
            "http://127.0.0.1:" + port2
        ));
        String res = client.put("failover-key", "some-val".getBytes(StandardCharsets.UTF_8));
        assertThat(res).contains("\"status\":\"committed\"");
        assertThat(server2Called.get()).isTrue();
    }

    @Test
    void testSessions() throws Exception {
        server1.createContext("/sessions", new HttpHandler() {
            @Override
            public void handle(HttpExchange ex) throws IOException {
                if ("POST".equals(ex.getRequestMethod())) {
                    ex.getResponseHeaders().set("Content-Type", "application/json");
                    ex.sendResponseHeaders(200, 0);
                    try (OutputStream os = ex.getResponseBody()) {
                        os.write("{\"sessionId\":\"s1\",\"ttlMs\":30000}".getBytes(StandardCharsets.UTF_8));
                    }
                }
                ex.close();
            }
        });

        KronosClient client = new KronosClient("http://127.0.0.1:" + port1);
        String sessionRes = client.createSession(30000);
        assertThat(sessionRes).contains("\"sessionId\":\"s1\"").contains("\"ttlMs\":30000");
    }
}
