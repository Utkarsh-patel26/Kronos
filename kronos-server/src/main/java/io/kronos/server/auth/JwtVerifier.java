package io.kronos.server.auth;

import io.kronos.common.log.KronosLogger;

import java.math.BigInteger;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.RSAPublicKeySpec;
import java.time.Duration;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Verifies RS256 JWTs using JWKS fetched from the OIDC issuer, with hourly refresh. */
public final class JwtVerifier {

    private static final KronosLogger log = KronosLogger.forClass(JwtVerifier.class);

    private final String jwksUrl;
    private final String issuerUrl;
    private final String audience;
    private final String roleClaim;
    private volatile Map<String, PublicKey> kidToKey = new HashMap<>();
    private final ScheduledExecutorService scheduler;

    public JwtVerifier(String jwksUrl, String issuerUrl, String audience, String roleClaim) {
        this.jwksUrl    = jwksUrl;
        this.issuerUrl  = issuerUrl;
        this.audience   = audience;
        this.roleClaim  = roleClaim;
        try { refreshJwks(); } catch (Exception e) {
            log.warn("initial JWKS fetch failed: %s", e.getMessage());
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "jwks-refresh");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleAtFixedRate(this::refreshJwksSilently, 1, 1, TimeUnit.HOURS);
    }

    private void refreshJwksSilently() {
        try { refreshJwks(); } catch (Exception e) {
            log.warn("JWKS refresh failed: %s", e.getMessage());
        }
    }

    private void refreshJwks() throws Exception {
        HttpClient client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();
        HttpRequest req = HttpRequest.newBuilder()
            .uri(URI.create(jwksUrl))
            .GET()
            .build();
        HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
        Map<String, PublicKey> keys = new HashMap<>();
        String body = resp.body();
        int keysIdx = body.indexOf("\"keys\"");
        if (keysIdx < 0) return;
        int arrStart = body.indexOf('[', keysIdx);
        if (arrStart < 0) return;
        int depth = 0;
        int arrEnd = arrStart;
        for (int i = arrStart; i < body.length(); i++) {
            char c = body.charAt(i);
            if (c == '[' || c == '{') depth++;
            else if (c == ']' || c == '}') {
                depth--;
                if (depth == 0) { arrEnd = i; break; }
            }
        }
        String keysArr = body.substring(arrStart, arrEnd + 1);
        int pos = 1;
        while (pos < keysArr.length()) {
            int objStart = keysArr.indexOf('{', pos);
            if (objStart < 0) break;
            int objDepth = 0;
            int objEnd = objStart;
            for (int i = objStart; i < keysArr.length(); i++) {
                char c = keysArr.charAt(i);
                if (c == '{') objDepth++;
                else if (c == '}') {
                    objDepth--;
                    if (objDepth == 0) { objEnd = i; break; }
                }
            }
            String keyObj = keysArr.substring(objStart, objEnd + 1);
            String kid = jsonField(keyObj, "kid");
            String alg = jsonField(keyObj, "alg");
            String n   = jsonField(keyObj, "n");
            String e   = jsonField(keyObj, "e");
            if ("RS256".equals(alg) && kid != null && n != null && e != null) {
                try {
                    BigInteger modulus  = new BigInteger(1, Base64.getUrlDecoder().decode(n));
                    BigInteger exponent = new BigInteger(1, Base64.getUrlDecoder().decode(e));
                    RSAPublicKeySpec spec = new RSAPublicKeySpec(modulus, exponent);
                    PublicKey pk = KeyFactory.getInstance("RSA").generatePublic(spec);
                    keys.put(kid, pk);
                } catch (Exception ex) {
                    log.warn("failed to parse JWK kid=%s: %s", kid, ex.getMessage());
                }
            }
            pos = objEnd + 1;
        }
        kidToKey = Map.copyOf(keys);
        log.info("loaded %d JWKS keys from %s", keys.size(), jwksUrl);
    }

    /**
     * Verifies the JWT and returns the value of the configured role claim,
     * or null if the claim is absent. Throws on any verification failure.
     */
    public String verifyAndExtractRole(String jwt) throws Exception {
        String[] parts = jwt.split("\\.");
        if (parts.length != 3) throw new Exception("invalid JWT format");
        String headerB64  = parts[0];
        String payloadB64 = parts[1];
        String sigB64     = parts[2];

        byte[] headerBytes = Base64.getUrlDecoder().decode(padBase64(headerB64));
        String header = new String(headerBytes, StandardCharsets.UTF_8);
        String kid = jsonField(header, "kid");
        String alg = jsonField(header, "alg");
        if (!"RS256".equals(alg)) throw new Exception("unsupported alg: " + alg);

        PublicKey pk = kidToKey.get(kid);
        if (pk == null) throw new Exception("unknown kid: " + kid);

        byte[] sigBytes = Base64.getUrlDecoder().decode(padBase64(sigB64));
        byte[] signed   = (headerB64 + "." + payloadB64).getBytes(StandardCharsets.UTF_8);
        Signature sig   = Signature.getInstance("SHA256withRSA");
        sig.initVerify(pk);
        sig.update(signed);
        if (!sig.verify(sigBytes)) throw new Exception("JWT signature invalid");

        byte[] payloadBytes = Base64.getUrlDecoder().decode(padBase64(payloadB64));
        String payload = new String(payloadBytes, StandardCharsets.UTF_8);

        String expStr = jsonField(payload, "exp");
        if (expStr != null) {
            long exp = Long.parseLong(expStr);
            if (exp < System.currentTimeMillis() / 1000L) throw new Exception("JWT expired");
        }
        String iss = jsonField(payload, "iss");
        if (issuerUrl != null && !issuerUrl.equals(iss)) throw new Exception("JWT issuer mismatch");

        if (audience != null && !audience.isBlank()) {
            if (!payload.contains("\"" + audience + "\"")) throw new Exception("JWT audience mismatch");
        }

        return jsonField(payload, roleClaim);
    }

    /** Stops the background JWKS refresh scheduler. */
    public void stop() {
        scheduler.shutdownNow();
    }

    private static String padBase64(String s) {
        int rem = s.length() % 4;
        return rem == 0 ? s : s + "=".repeat(4 - rem);
    }

    private static String jsonField(String json, String field) {
        String search = "\"" + field + "\"";
        int idx = json.indexOf(search);
        if (idx < 0) return null;
        int colon = json.indexOf(':', idx + search.length());
        if (colon < 0) return null;
        int start = colon + 1;
        while (start < json.length() && Character.isWhitespace(json.charAt(start))) start++;
        if (start >= json.length()) return null;
        if (json.charAt(start) == '"') {
            int end = json.indexOf('"', start + 1);
            return end < 0 ? null : json.substring(start + 1, end);
        }
        int end = start;
        while (end < json.length() && (Character.isDigit(json.charAt(end)) || json.charAt(end) == '-')) end++;
        return end > start ? json.substring(start, end) : null;
    }
}
