package io.kronos.server.json;

import io.kronos.server.json.JsonValue.JArray;
import io.kronos.server.json.JsonValue.JBool;
import io.kronos.server.json.JsonValue.JNull;
import io.kronos.server.json.JsonValue.JNumber;
import io.kronos.server.json.JsonValue.JObject;
import io.kronos.server.json.JsonValue.JString;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Minimal RFC-6902 JSON Patch engine (item 139 — JSON document mode).
 *
 * <p>Supported operations: {@code add}, {@code remove}, {@code replace}, {@code test}.
 * The {@code move} and {@code copy} operations are not supported in v1 — applying a
 * patch that contains either will throw {@link JsonPatchException}.
 *
 * <p>JSON Pointer (RFC-6901) navigation is fully supported: {@code ~0} decodes to
 * {@code ~}, {@code ~1} decodes to {@code /}, and the empty pointer {@code ""} refers
 * to the document root.
 */
public final class JsonPatch {

    private JsonPatch() {}

    // -----------------------------------------------------------------------
    // Public API
    // -----------------------------------------------------------------------

    /**
     * Applies the RFC-6902 patch array to the JSON document and returns the
     * resulting document as a compact JSON string.
     *
     * @param documentJson the document JSON string
     * @param patchJson    the patch array JSON string (must be a JSON array)
     * @return the patched document as a compact JSON string
     * @throws JsonPatchException if the patch is malformed or any operation fails
     */
    public static String apply(String documentJson, String patchJson) {
        JsonValue doc = JsonParser.parse(documentJson);
        JsonValue patchVal = JsonParser.parse(patchJson);
        if (!(patchVal instanceof JArray patchArray)) {
            throw new JsonPatchException("patch must be a JSON array");
        }
        for (JsonValue opNode : patchArray.elements()) {
            if (!(opNode instanceof JObject op)) {
                throw new JsonPatchException("each patch operation must be a JSON object");
            }
            JsonValue opType = op.members().get("op");
            if (!(opType instanceof JString opStr)) {
                throw new JsonPatchException("patch operation 'op' must be a string");
            }
            switch (opStr.value()) {
                case "add"     -> doc = applyAdd(doc, op);
                case "remove"  -> doc = applyRemove(doc, op);
                case "replace" -> doc = applyReplace(doc, op);
                case "test"    -> applyTest(doc, op);
                case "move", "copy" -> throw new JsonPatchException(
                    "op '" + opStr.value() + "' is not supported in this implementation");
                default -> throw new JsonPatchException("unknown op: '" + opStr.value() + "'");
            }
        }
        return JsonWriter.write(doc);
    }

    /**
     * Extracts the value at the given RFC-6901 JSON Pointer from the document and
     * returns it as a compact JSON string. Useful for the {@code ?field=} query
     * parameter on {@code GET /json/{key}}.
     *
     * @param documentJson the document JSON string
     * @param pointer      the JSON Pointer (e.g. {@code /foo/bar/0}); empty string = root
     * @return the extracted sub-value serialized as compact JSON
     * @throws JsonPatchException if the pointer is invalid or the path does not exist
     */
    public static String extractField(String documentJson, String pointer) {
        JsonValue doc = JsonParser.parse(documentJson);
        List<String> tokens = parsePointer(pointer);
        if (tokens.isEmpty()) {
            return JsonWriter.write(doc);
        }
        return JsonWriter.write(navigate(doc, tokens));
    }

    // -----------------------------------------------------------------------
    // RFC-6901 JSON Pointer helpers
    // -----------------------------------------------------------------------

    /**
     * Parses a JSON Pointer string into a list of decoded reference tokens.
     * An empty pointer refers to the document root (returns an empty list).
     */
    private static List<String> parsePointer(String pointer) {
        if (pointer == null) {
            throw new JsonPatchException("missing 'path' in patch operation");
        }
        if (pointer.isEmpty()) {
            return List.of(); // root
        }
        if (!pointer.startsWith("/")) {
            throw new JsonPatchException("JSON Pointer must start with '/' or be empty: " + pointer);
        }
        String[] parts = pointer.substring(1).split("/", -1);
        List<String> tokens = new ArrayList<>(parts.length);
        for (String part : parts) {
            // RFC-6901: ~1 -> '/', ~0 -> '~' (in that order)
            tokens.add(part.replace("~1", "/").replace("~0", "~"));
        }
        return tokens;
    }

    /** Extracts the 'path' string from a patch operation object. */
    private static String getPath(JObject op) {
        JsonValue pathVal = op.members().get("path");
        if (!(pathVal instanceof JString s)) {
            throw new JsonPatchException("patch operation missing or non-string 'path'");
        }
        return s.value();
    }

    /** Extracts the 'value' field from a patch operation object. */
    private static JsonValue getValue(JObject op) {
        if (!op.members().containsKey("value")) {
            throw new JsonPatchException("patch operation missing 'value'");
        }
        return op.members().get("value");
    }

    // -----------------------------------------------------------------------
    // Operation implementations
    // -----------------------------------------------------------------------

    private static JsonValue applyAdd(JsonValue root, JObject op) {
        String path = getPath(op);
        JsonValue value = getValue(op);
        List<String> tokens = parsePointer(path);
        if (tokens.isEmpty()) {
            return value; // replace the root
        }
        return mutate(root, tokens, 0, (parent, key) -> {
            if (parent instanceof JObject obj) {
                obj.members().put(key, value);
            } else if (parent instanceof JArray arr) {
                int idx = parseArrayIndex(key, arr.elements().size(), true);
                arr.elements().add(idx, value);
            } else {
                throw new JsonPatchException(
                    "cannot add to " + typeName(parent) + " at '" + key + "'");
            }
        });
    }

    private static JsonValue applyRemove(JsonValue root, JObject op) {
        String path = getPath(op);
        List<String> tokens = parsePointer(path);
        if (tokens.isEmpty()) {
            throw new JsonPatchException("cannot remove the document root");
        }
        return mutate(root, tokens, 0, (parent, key) -> {
            if (parent instanceof JObject obj) {
                if (!obj.members().containsKey(key)) {
                    throw new JsonPatchException("remove: key not found: '" + key + "'");
                }
                obj.members().remove(key);
            } else if (parent instanceof JArray arr) {
                int idx = parseArrayIndex(key, arr.elements().size(), false);
                arr.elements().remove(idx);
            } else {
                throw new JsonPatchException(
                    "cannot remove from " + typeName(parent) + " at '" + key + "'");
            }
        });
    }

    private static JsonValue applyReplace(JsonValue root, JObject op) {
        String path = getPath(op);
        JsonValue value = getValue(op);
        List<String> tokens = parsePointer(path);
        if (tokens.isEmpty()) {
            return value;
        }
        return mutate(root, tokens, 0, (parent, key) -> {
            if (parent instanceof JObject obj) {
                if (!obj.members().containsKey(key)) {
                    throw new JsonPatchException("replace: key not found: '" + key + "'");
                }
                obj.members().put(key, value);
            } else if (parent instanceof JArray arr) {
                int idx = parseArrayIndex(key, arr.elements().size(), false);
                arr.elements().set(idx, value);
            } else {
                throw new JsonPatchException(
                    "cannot replace in " + typeName(parent) + " at '" + key + "'");
            }
        });
    }

    private static void applyTest(JsonValue root, JObject op) {
        String path = getPath(op);
        JsonValue expected = getValue(op);
        List<String> tokens = parsePointer(path);
        JsonValue actual = tokens.isEmpty() ? root : navigate(root, tokens);
        if (!jsonEquals(actual, expected)) {
            throw new JsonPatchException("test failed at '" + path + "': values are not equal");
        }
    }

    // -----------------------------------------------------------------------
    // Tree traversal helpers
    // -----------------------------------------------------------------------

    /**
     * Navigates to the parent of the last token in {@code tokens} and applies
     * {@code mutator}, then returns the (possibly replaced) root. Objects and
     * arrays are mutated in place; only the root can be replaced (when the path
     * is a single token pointing to a root-level key/index).
     */
    private static JsonValue mutate(JsonValue node, List<String> tokens, int idx,
                                    Mutator mutator) {
        if (idx == tokens.size() - 1) {
            // We are at the parent of the target — apply the mutation.
            mutator.mutate(node, tokens.get(idx));
            return node; // objects/arrays modified in place
        }
        String key = tokens.get(idx);
        if (node instanceof JObject obj) {
            JsonValue child = obj.members().get(key);
            if (child == null) {
                throw new JsonPatchException("path not found: '" + key + "'");
            }
            JsonValue newChild = mutate(child, tokens, idx + 1, mutator);
            if (newChild != child) {
                obj.members().put(key, newChild);
            }
            return node;
        } else if (node instanceof JArray arr) {
            int i = parseArrayIndex(key, arr.elements().size(), false);
            JsonValue child = arr.elements().get(i);
            JsonValue newChild = mutate(child, tokens, idx + 1, mutator);
            if (newChild != child) {
                arr.elements().set(i, newChild);
            }
            return node;
        }
        throw new JsonPatchException(
            "cannot traverse through " + typeName(node) + " at '" + key + "'");
    }

    /**
     * Navigates the document tree following {@code tokens} and returns the target value.
     */
    private static JsonValue navigate(JsonValue root, List<String> tokens) {
        JsonValue cur = root;
        for (String token : tokens) {
            if (cur instanceof JObject obj) {
                JsonValue child = obj.members().get(token);
                if (child == null) {
                    throw new JsonPatchException("path not found: '" + token + "'");
                }
                cur = child;
            } else if (cur instanceof JArray arr) {
                int idx = parseArrayIndex(token, arr.elements().size(), false);
                cur = arr.elements().get(idx);
            } else {
                throw new JsonPatchException(
                    "cannot traverse through " + typeName(cur) + " at '" + token + "'");
            }
        }
        return cur;
    }

    /**
     * Parses an array-index reference token. When {@code allowDash} is true,
     * the token {@code "-"} is accepted and returns {@code size} (append position).
     */
    private static int parseArrayIndex(String token, int size, boolean allowDash) {
        if (allowDash && "-".equals(token)) {
            return size;
        }
        int idx;
        try {
            idx = Integer.parseInt(token);
        } catch (NumberFormatException e) {
            throw new JsonPatchException("invalid array index: '" + token + "'");
        }
        int bound = allowDash ? size : size - 1;
        if (idx < 0 || idx > bound) {
            throw new JsonPatchException(
                "array index " + idx + " out of bounds (size=" + size + ")");
        }
        return idx;
    }

    // -----------------------------------------------------------------------
    // Deep equality for the 'test' operation
    // -----------------------------------------------------------------------

    private static boolean jsonEquals(JsonValue a, JsonValue b) {
        if (a instanceof JNull && b instanceof JNull) {
            return true;
        }
        if (a instanceof JBool ba && b instanceof JBool bb) {
            return ba.value() == bb.value();
        }
        if (a instanceof JString sa && b instanceof JString sb) {
            return sa.value().equals(sb.value());
        }
        if (a instanceof JNumber na && b instanceof JNumber nb) {
            try {
                return Double.parseDouble(na.raw()) == Double.parseDouble(nb.raw());
            } catch (NumberFormatException e) {
                return na.raw().equals(nb.raw());
            }
        }
        if (a instanceof JObject oa && b instanceof JObject ob) {
            if (oa.members().size() != ob.members().size()) {
                return false;
            }
            for (Map.Entry<String, JsonValue> e : oa.members().entrySet()) {
                JsonValue obVal = ob.members().get(e.getKey());
                if (obVal == null || !jsonEquals(e.getValue(), obVal)) {
                    return false;
                }
            }
            return true;
        }
        if (a instanceof JArray la && b instanceof JArray lb) {
            if (la.elements().size() != lb.elements().size()) {
                return false;
            }
            for (int i = 0; i < la.elements().size(); i++) {
                if (!jsonEquals(la.elements().get(i), lb.elements().get(i))) {
                    return false;
                }
            }
            return true;
        }
        return false; // type mismatch
    }

    /** Returns a human-readable type name for error messages. */
    private static String typeName(JsonValue v) {
        return switch (v) {
            case JObject ignored  -> "object";
            case JArray  ignored  -> "array";
            case JString ignored  -> "string";
            case JNumber ignored  -> "number";
            case JBool   ignored  -> "boolean";
            case JNull   ignored  -> "null";
        };
    }

    /** Functional interface for in-place mutations at the leaf of a JSON Pointer path. */
    @FunctionalInterface
    private interface Mutator {
        /** Mutates {@code parent} at {@code key} (object key or array index token). */
        void mutate(JsonValue parent, String key);
    }
}
