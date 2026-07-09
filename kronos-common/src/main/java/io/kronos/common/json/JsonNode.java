package io.kronos.common.json;

import java.util.List;
import java.util.Map;

/**
 * An immutable node in a parsed JSON document. The dashboard talks to nodes
 * over the HTTP API, whose responses are small hand-rolled JSON objects; this
 * tiny tree (with {@link Json} as the parser) lets the GUI consume them without
 * pulling in an external JSON library, matching the zero-dependency style of the
 * server handlers.
 *
 * <p>The wrapped value is one of: {@code Map<String,JsonNode>} (object),
 * {@code List<JsonNode>} (array), {@link String}, {@link Double}, {@link Boolean},
 * or {@code null}.
 */
public final class JsonNode {

    private final Object raw;

    JsonNode(Object raw) {
        this.raw = raw;
    }

    public boolean isNull() {
        return raw == null;
    }

    public boolean has(String key) {
        return raw instanceof Map<?, ?> map && map.containsKey(key);
    }

    /** Returns the child for {@code key}, or a null node if absent/not an object. */
    public JsonNode get(String key) {
        if (raw instanceof Map<?, ?> map) {
            Object child = map.get(key);
            return child instanceof JsonNode node ? node : new JsonNode(null);
        }
        return new JsonNode(null);
    }

    public List<JsonNode> asList() {
        return asArray();
    }

    public String asString() {
        return raw instanceof String s ? s : (raw == null ? null : String.valueOf(raw));
    }

    public String asString(String defaultValue) {
        return raw instanceof String s ? s : defaultValue;
    }

    public long asLong(long defaultValue) {
        if (raw instanceof Double d) {
            return d.longValue();
        }
        return defaultValue;
    }

    public double asDouble(double defaultValue) {
        return raw instanceof Double d ? d : defaultValue;
    }

    public boolean asBoolean(boolean defaultValue) {
        return raw instanceof Boolean b ? b : defaultValue;
    }

    @SuppressWarnings("unchecked")
    private List<JsonNode> asArray() {
        return raw instanceof List<?> ? (List<JsonNode>) raw : List.of();
    }
}
