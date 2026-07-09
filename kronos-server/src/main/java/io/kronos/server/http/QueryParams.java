package io.kronos.server.http;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/** Tiny query-string parser shared by the HTTP handlers. */
final class QueryParams {

    private QueryParams() {}

    /** Parses {@code a=1&b=2} into a map; tolerates null/empty and valueless pairs. */
    static Map<String, String> parse(String rawQuery) {
        Map<String, String> out = new HashMap<>();
        if (rawQuery == null || rawQuery.isEmpty()) {
            return out;
        }
        for (String pair : rawQuery.split("&")) {
            int eq = pair.indexOf('=');
            if (eq <= 0) {
                continue;
            }
            String k = URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8);
            String v = URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
            out.put(k, v);
        }
        return out;
    }

    /**
     * True when the request opts into a stale (local, possibly out-of-date) read via
     * {@code ?consistency=stale}. Stale reads skip the leadership round-trip and can
     * be served by any node, including followers.
     */
    static boolean wantsStale(String rawQuery) {
        return "stale".equals(parse(rawQuery).get("consistency"));
    }
}
