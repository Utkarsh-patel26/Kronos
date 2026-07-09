package io.kronos.cli;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.*;

/**
 * Exercises {@link HttpKvClient} against a real in-process {@code com.sun.net.httpserver}
 * instance — covering the happy paths, a 404 miss, and transparent leader-redirect following.
 */
class HttpKvClientTest {

    private HttpServer server;
    private String     baseUrl;

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(null);
        baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    @Test
    void putSendsBodyAndReturnsCommittedResponse() throws Exception {
        AtomicReference<String> method = new AtomicReference<>();
        AtomicReference<String> body   = new AtomicReference<>();
        server.createContext("/keys/foo", ex -> {
            method.set(ex.getRequestMethod());
            body.set(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            respond(ex, 200, "{\"status\":\"committed\",\"index\":7}");
        });
        server.start();

        HttpKvClient.Response r = new HttpKvClient(baseUrl)
            .put("foo", "bar".getBytes(StandardCharsets.UTF_8));

        assertThat(r.status()).isEqualTo(200);
        assertThat(method.get()).isEqualTo("PUT");
        assertThat(body.get()).isEqualTo("bar");
        assertThat(KronosCli.extractIndex(r.text())).isEqualTo(7);
    }

    @Test
    void getReturnsValueBytes() throws Exception {
        server.createContext("/keys/k", ex -> respond(ex, 200, "hello"));
        server.start();

        HttpKvClient.Response r = new HttpKvClient(baseUrl).get("k");

        assertThat(r.status()).isEqualTo(200);
        assertThat(r.text()).isEqualTo("hello");
    }

    @Test
    void getMissReturns404() throws Exception {
        server.createContext("/keys/missing", ex -> respond(ex, 404, "{\"error\":\"not found\"}"));
        server.start();

        HttpKvClient.Response r = new HttpKvClient(baseUrl).get("missing");

        assertThat(r.status()).isEqualTo(404);
    }

    @Test
    void followsLeaderRedirectPreservingMethodAndBody() throws Exception {
        AtomicReference<String> leaderMethod = new AtomicReference<>();
        AtomicReference<String> leaderBody   = new AtomicReference<>();

        // Follower answers with 307 + Location pointing at the "leader" path.
        server.createContext("/keys/onfollower", ex ->
            redirect(ex, baseUrl + "/keys/onleader"));
        server.createContext("/keys/onleader", ex -> {
            leaderMethod.set(ex.getRequestMethod());
            leaderBody.set(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            respond(ex, 200, "{\"status\":\"committed\",\"index\":3}");
        });
        server.start();

        HttpKvClient.Response r = new HttpKvClient(baseUrl)
            .put("onfollower", "v".getBytes(StandardCharsets.UTF_8));

        assertThat(r.status()).isEqualTo(200);
        assertThat(leaderMethod.get()).isEqualTo("PUT");
        assertThat(leaderBody.get()).isEqualTo("v");
        assertThat(KronosCli.extractIndex(r.text())).isEqualTo(3);
    }

    @Test
    void redirectWithoutLocationIsSurfacedNotFollowed() throws Exception {
        server.createContext("/keys/k", ex -> respond(ex, 307, "{\"error\":\"not leader\"}"));
        server.start();

        HttpKvClient.Response r = new HttpKvClient(baseUrl).get("k");

        assertThat(r.status()).isEqualTo(307);
    }

    // -----------------------------------------------------------------------
    // Multi-endpoint failover (item 36)
    // -----------------------------------------------------------------------

    @Test
    void failsOverToNextEndpointWhenFirstIsDown() throws Exception {
        // First endpoint points at a port with nothing listening; second is the live server.
        String deadUrl = "http://127.0.0.1:" + reservedDeadPort();
        server.createContext("/keys/k", ex -> respond(ex, 200, "value"));
        server.start();

        HttpKvClient client = new HttpKvClient(java.util.List.of(deadUrl, baseUrl));
        HttpKvClient.Response r = client.get("k");

        assertThat(r.status()).isEqualTo(200);
        assertThat(r.text()).isEqualTo("value");
    }

    @Test
    void usesFirstEndpointWhenItIsUp() throws Exception {
        String deadUrl = "http://127.0.0.1:" + reservedDeadPort();
        server.createContext("/keys/k", ex -> respond(ex, 200, "fromFirst"));
        server.start();

        // Live server first, dead second — must never need the dead one.
        HttpKvClient client = new HttpKvClient(java.util.List.of(baseUrl, deadUrl));
        assertThat(client.get("k").text()).isEqualTo("fromFirst");
    }

    @Test
    void throwsWhenAllEndpointsUnreachable() throws Exception {
        String dead1 = "http://127.0.0.1:" + reservedDeadPort();
        String dead2 = "http://127.0.0.1:" + reservedDeadPort();
        HttpKvClient client = new HttpKvClient(java.util.List.of(dead1, dead2));

        assertThatThrownBy(() -> client.get("k"))
            .isInstanceOf(IOException.class)
            .hasMessageContaining("unreachable");
    }

    @Test
    void parseEndpointsSplitsCommaList() {
        assertThat(KronosCli.parseEndpoints("http://a:8081, http://b:8082 ,http://c:8083"))
            .containsExactly("http://a:8081", "http://b:8082", "http://c:8083");
        assertThat(KronosCli.parseEndpoints("http://only:8081"))
            .containsExactly("http://only:8081");
    }

    /** A port that is bound then immediately freed, so a connect there is refused. */
    private static int reservedDeadPort() throws IOException {
        try (java.net.ServerSocket s = new java.net.ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    // -----------------------------------------------------------------------

    private static void respond(HttpExchange ex, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static void redirect(HttpExchange ex, String location) throws IOException {
        ex.getRequestBody().readAllBytes(); // drain so the connection can be reused
        ex.getResponseHeaders().set("Location", location);
        respond(ex, 307, "{\"error\":\"not leader\"}");
    }
}
