package io.kronos.server.json;

import io.kronos.server.json.JsonValue.JArray;
import io.kronos.server.json.JsonValue.JBool;
import io.kronos.server.json.JsonValue.JNull;
import io.kronos.server.json.JsonValue.JNumber;
import io.kronos.server.json.JsonValue.JObject;
import io.kronos.server.json.JsonValue.JString;

import java.util.ArrayList;
import java.util.LinkedHashMap;

/**
 * Recursive-descent JSON parser that produces a mutable {@link JsonValue} tree
 * (item 139 — JSON document mode). Supports the full JSON grammar (RFC 8259):
 * objects, arrays, strings (all escape sequences including unicode escapes),
 * numbers, booleans, and null. Maximum nesting depth is {@value #MAX_DEPTH}.
 *
 * <p>This parser intentionally replicates the structure of the GUI-module parser
 * ({@code io.kronos.gui.json}) in the server module so that the server can parse
 * and manipulate JSON documents without adding a dependency on {@code kronos-gui}.
 *
 * @throws JsonPatchException on any malformed input
 */
public final class JsonParser {

    /** Hard cap on nesting depth so a pathological document cannot overflow the stack. */
    private static final int MAX_DEPTH = 200;

    private final String src;
    private int pos;
    private int depth;

    private JsonParser(String src) {
        this.src = src;
    }

    /**
     * Parses a complete JSON document from {@code text}.
     *
     * @param text the JSON text (must not be null)
     * @return the root {@link JsonValue} of the parsed tree
     * @throws JsonPatchException if the input is malformed or has trailing characters
     */
    public static JsonValue parse(String text) {
        if (text == null) {
            throw new JsonPatchException("null JSON input");
        }
        JsonParser p = new JsonParser(text);
        p.skipWhitespace();
        JsonValue val = p.parseValue();
        p.skipWhitespace();
        if (p.pos != p.src.length()) {
            throw p.error("trailing characters after JSON value");
        }
        return val;
    }

    // -----------------------------------------------------------------------
    // Value dispatch
    // -----------------------------------------------------------------------

    private JsonValue parseValue() {
        if (pos >= src.length()) {
            throw error("unexpected end of input");
        }
        char c = src.charAt(pos);
        return switch (c) {
            case '{' -> parseObject();
            case '[' -> parseArray();
            case '"' -> new JString(parseString());
            case 't', 'f' -> parseBoolean();
            case 'n' -> parseNull();
            default  -> parseNumber();
        };
    }

    // -----------------------------------------------------------------------
    // Compound value parsers
    // -----------------------------------------------------------------------

    private JObject parseObject() {
        checkDepth();
        depth++;
        try {
            LinkedHashMap<String, JsonValue> map = new LinkedHashMap<>();
            expect('{');
            skipWhitespace();
            if (peek() == '}') {
                pos++;
                return new JObject(map);
            }
            while (true) {
                skipWhitespace();
                String key = parseString();
                skipWhitespace();
                expect(':');
                skipWhitespace();
                map.put(key, parseValue());
                skipWhitespace();
                char sep = next();
                if (sep == '}') {
                    break;
                }
                if (sep != ',') {
                    throw error("expected ',' or '}' in object, got '" + sep + "'");
                }
            }
            return new JObject(map);
        } finally {
            depth--;
        }
    }

    private JArray parseArray() {
        checkDepth();
        depth++;
        try {
            ArrayList<JsonValue> list = new ArrayList<>();
            expect('[');
            skipWhitespace();
            if (peek() == ']') {
                pos++;
                return new JArray(list);
            }
            while (true) {
                skipWhitespace();
                list.add(parseValue());
                skipWhitespace();
                char sep = next();
                if (sep == ']') {
                    break;
                }
                if (sep != ',') {
                    throw error("expected ',' or ']' in array, got '" + sep + "'");
                }
            }
            return new JArray(list);
        } finally {
            depth--;
        }
    }

    // -----------------------------------------------------------------------
    // Scalar parsers
    // -----------------------------------------------------------------------

    private String parseString() {
        expect('"');
        StringBuilder sb = new StringBuilder();
        while (pos < src.length()) {
            char c = src.charAt(pos++);
            if (c == '"') {
                return sb.toString();
            }
            if (c == '\\') {
                if (pos >= src.length()) {
                    break;
                }
                char esc = src.charAt(pos++);
                switch (esc) {
                    case '"'  -> sb.append('"');
                    case '\\' -> sb.append('\\');
                    case '/'  -> sb.append('/');
                    case 'b'  -> sb.append('\b');
                    case 'f'  -> sb.append('\f');
                    case 'n'  -> sb.append('\n');
                    case 'r'  -> sb.append('\r');
                    case 't'  -> sb.append('\t');
                    case 'u'  -> {
                        if (pos + 4 > src.length()) {
                            throw error("\\uXXXX escape is truncated");
                        }
                        String hex = src.substring(pos, pos + 4);
                        try {
                            sb.append((char) Integer.parseInt(hex, 16));
                        } catch (NumberFormatException e) {
                            throw error("invalid \\uXXXX escape: " + hex);
                        }
                        pos += 4;
                    }
                    default -> throw error("invalid escape sequence: \\" + esc);
                }
            } else if (c < 0x20) {
                throw error(String.format("unescaped control character 0x%02x in string", (int) c));
            } else {
                sb.append(c);
            }
        }
        throw error("unterminated string literal");
    }

    private JBool parseBoolean() {
        if (src.startsWith("true", pos)) {
            pos += 4;
            return new JBool(true);
        }
        if (src.startsWith("false", pos)) {
            pos += 5;
            return new JBool(false);
        }
        throw error("expected 'true' or 'false'");
    }

    private JNull parseNull() {
        if (src.startsWith("null", pos)) {
            pos += 4;
            return new JNull();
        }
        throw error("expected 'null'");
    }

    private JNumber parseNumber() {
        int start = pos;
        if (pos < src.length() && src.charAt(pos) == '-') {
            pos++;
        }
        if (pos >= src.length()) {
            throw error("expected digit after '-'");
        }
        if (src.charAt(pos) == '0') {
            pos++;
        } else if (src.charAt(pos) >= '1' && src.charAt(pos) <= '9') {
            while (pos < src.length() && Character.isDigit(src.charAt(pos))) {
                pos++;
            }
        } else {
            throw error("expected digit in number");
        }
        // optional fractional part
        if (pos < src.length() && src.charAt(pos) == '.') {
            pos++;
            if (pos >= src.length() || !Character.isDigit(src.charAt(pos))) {
                throw error("expected digit after decimal point");
            }
            while (pos < src.length() && Character.isDigit(src.charAt(pos))) {
                pos++;
            }
        }
        // optional exponent
        if (pos < src.length() && (src.charAt(pos) == 'e' || src.charAt(pos) == 'E')) {
            pos++;
            if (pos < src.length() && (src.charAt(pos) == '+' || src.charAt(pos) == '-')) {
                pos++;
            }
            if (pos >= src.length() || !Character.isDigit(src.charAt(pos))) {
                throw error("expected digit in exponent");
            }
            while (pos < src.length() && Character.isDigit(src.charAt(pos))) {
                pos++;
            }
        }
        return new JNumber(src.substring(start, pos));
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private void checkDepth() {
        if (depth >= MAX_DEPTH) {
            throw error("maximum nesting depth (" + MAX_DEPTH + ") exceeded");
        }
    }

    private void skipWhitespace() {
        while (pos < src.length()) {
            char c = src.charAt(pos);
            if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                pos++;
            } else {
                break;
            }
        }
    }

    private char peek() {
        return pos < src.length() ? src.charAt(pos) : '\0';
    }

    private char next() {
        if (pos >= src.length()) {
            throw error("unexpected end of input");
        }
        return src.charAt(pos++);
    }

    private void expect(char expected) {
        if (pos >= src.length() || src.charAt(pos) != expected) {
            char got = pos < src.length() ? src.charAt(pos) : '\0';
            throw error("expected '" + expected + "' but got '" + got + "'");
        }
        pos++;
    }

    private JsonPatchException error(String msg) {
        return new JsonPatchException(msg + " at position " + pos);
    }
}
