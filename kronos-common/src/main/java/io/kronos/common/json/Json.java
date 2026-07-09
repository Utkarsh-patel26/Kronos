package io.kronos.common.json;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Minimal recursive-descent JSON parser. Supports objects, arrays, strings
 * (with the standard escape sequences), numbers, booleans, and null — enough to
 * read every response the Kronos HTTP API produces. Not intended as a
 * general-purpose library.
 */
public final class Json {

    /** Hard cap on nesting depth so a pathological document cannot blow the stack. */
    private static final int MAX_DEPTH = 200;

    private final String src;
    private int pos;
    private int depth;

    private Json(String src) {
        this.src = src;
    }

    /** Parses a complete JSON document, throwing {@link JsonException} on malformed input. */
    public static JsonNode parse(String text) {
        Json p = new Json(text);
        p.skipWhitespace();
        JsonNode node = new JsonNode(p.parseValue());
        p.skipWhitespace();
        if (p.pos != p.src.length()) {
            throw p.error("trailing characters after JSON document");
        }
        return node;
    }

    private Object parseValue() {
        if (pos >= src.length()) {
            throw error("unexpected end of input");
        }
        char c = src.charAt(pos);
        return switch (c) {
            case '{' -> parseNested(this::parseObject);
            case '[' -> parseNested(this::parseArray);
            case '"' -> parseString();
            case 't', 'f' -> parseBoolean();
            case 'n' -> parseNull();
            default -> parseNumber();
        };
    }

    private <T> T parseNested(java.util.function.Supplier<T> body) {
        depth++;
        if (depth > MAX_DEPTH) {
            throw error("maximum nesting depth (" + MAX_DEPTH + ") exceeded");
        }
        try {
            return body.get();
        } finally {
            depth--;
        }
    }

    private Map<String, JsonNode> parseObject() {
        Map<String, JsonNode> map = new LinkedHashMap<>();
        expect('{');
        skipWhitespace();
        if (peek() == '}') {
            pos++;
            return map;
        }
        while (true) {
            skipWhitespace();
            String key = parseString();
            skipWhitespace();
            expect(':');
            skipWhitespace();
            map.put(key, new JsonNode(parseValue()));
            skipWhitespace();
            char c = next();
            if (c == '}') {
                break;
            }
            if (c != ',') {
                throw error("expected ',' or '}' in object");
            }
        }
        return map;
    }

    private List<JsonNode> parseArray() {
        List<JsonNode> list = new ArrayList<>();
        expect('[');
        skipWhitespace();
        if (peek() == ']') {
            pos++;
            return list;
        }
        while (true) {
            skipWhitespace();
            list.add(new JsonNode(parseValue()));
            skipWhitespace();
            char c = next();
            if (c == ']') {
                break;
            }
            if (c != ',') {
                throw error("expected ',' or ']' in array");
            }
        }
        return list;
    }

    private String parseString() {
        expect('"');
        StringBuilder sb = new StringBuilder();
        while (true) {
            if (pos >= src.length()) {
                throw error("unterminated string");
            }
            char c = src.charAt(pos++);
            if (c == '"') {
                break;
            }
            if (c == '\\') {
                char esc = next();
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
                            throw error("truncated unicode escape");
                        }
                        String hex = src.substring(pos, pos + 4);
                        try {
                            sb.append((char) Integer.parseInt(hex, 16));
                        } catch (NumberFormatException nfe) {
                            throw new JsonException("invalid unicode escape '\\u" + hex + "'", nfe);
                        }
                        pos += 4;
                    }
                    default   -> throw error("invalid escape '\\" + esc + "'");
                }
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    private Double parseNumber() {
        int start = pos;
        while (pos < src.length() && isNumberChar(src.charAt(pos))) {
            pos++;
        }
        if (start == pos) {
            throw error("invalid value");
        }
        try {
            return Double.valueOf(src.substring(start, pos));
        } catch (NumberFormatException e) {
            throw new JsonException("invalid number: " + src.substring(start, pos) + " at position " + start, e);
        }
    }

    private Boolean parseBoolean() {
        if (src.startsWith("true", pos)) {
            pos += 4;
            return Boolean.TRUE;
        }
        if (src.startsWith("false", pos)) {
            pos += 5;
            return Boolean.FALSE;
        }
        throw error("invalid literal");
    }

    private Object parseNull() {
        if (src.startsWith("null", pos)) {
            pos += 4;
            return null;
        }
        throw error("invalid literal");
    }

    private static boolean isNumberChar(char c) {
        return (c >= '0' && c <= '9') || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E';
    }

    private void skipWhitespace() {
        while (pos < src.length() && Character.isWhitespace(src.charAt(pos))) {
            pos++;
        }
    }

    private char peek() {
        if (pos >= src.length()) {
            throw error("unexpected end of input");
        }
        return src.charAt(pos);
    }

    private char next() {
        if (pos >= src.length()) {
            throw error("unexpected end of input");
        }
        return src.charAt(pos++);
    }

    private void expect(char c) {
        if (next() != c) {
            throw error("expected '" + c + "'");
        }
    }

    private JsonException error(String message) {
        return new JsonException(message + " at position " + pos);
    }
}
