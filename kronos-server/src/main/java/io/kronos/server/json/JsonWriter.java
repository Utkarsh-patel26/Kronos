package io.kronos.server.json;

import io.kronos.server.json.JsonValue.JArray;
import io.kronos.server.json.JsonValue.JBool;
import io.kronos.server.json.JsonValue.JNull;
import io.kronos.server.json.JsonValue.JNumber;
import io.kronos.server.json.JsonValue.JObject;
import io.kronos.server.json.JsonValue.JString;

import java.util.Map;

/**
 * Serializes a {@link JsonValue} tree to a compact (no-whitespace) JSON string
 * (item 139 — JSON document mode).
 */
public final class JsonWriter {

    private JsonWriter() {}

    /**
     * Serializes {@code node} to a compact JSON string.
     *
     * @param node the value tree to serialize (must not be null)
     * @return the JSON string representation
     */
    public static String write(JsonValue node) {
        StringBuilder sb = new StringBuilder();
        writeValue(node, sb);
        return sb.toString();
    }

    private static void writeValue(JsonValue node, StringBuilder sb) {
        switch (node) {
            case JNull()    -> sb.append("null");
            case JBool b    -> sb.append(b.value() ? "true" : "false");
            case JNumber n  -> sb.append(n.raw());
            case JString s  -> writeString(s.value(), sb);
            case JObject o  -> {
                sb.append('{');
                boolean first = true;
                for (Map.Entry<String, JsonValue> e : o.members().entrySet()) {
                    if (!first) {
                        sb.append(',');
                    }
                    first = false;
                    writeString(e.getKey(), sb);
                    sb.append(':');
                    writeValue(e.getValue(), sb);
                }
                sb.append('}');
            }
            case JArray a   -> {
                sb.append('[');
                boolean first = true;
                for (JsonValue el : a.elements()) {
                    if (!first) {
                        sb.append(',');
                    }
                    first = false;
                    writeValue(el, sb);
                }
                sb.append(']');
            }
        }
    }

    private static void writeString(String s, StringBuilder sb) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"'  -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                default   -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
    }
}
