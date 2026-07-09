package io.kronos.server.json;

import java.util.ArrayList;
import java.util.LinkedHashMap;

/**
 * Mutable node in a parsed JSON document tree (item 139 — JSON document mode).
 *
 * <p>All permitted subtypes are records whose component collections ({@link JObject#members()},
 * {@link JArray#elements()}) are mutable — callers may mutate them in place so that
 * {@link JsonPatch} can modify a document tree without rebuilding it from scratch.
 */
public sealed interface JsonValue
        permits JsonValue.JObject, JsonValue.JArray, JsonValue.JString,
                JsonValue.JNumber, JsonValue.JBool, JsonValue.JNull {

    /** JSON object: ordered map of string keys to values. */
    record JObject(LinkedHashMap<String, JsonValue> members) implements JsonValue {}

    /** JSON array: ordered list of values. */
    record JArray(ArrayList<JsonValue> elements) implements JsonValue {}

    /** JSON string value. */
    record JString(String value) implements JsonValue {}

    /** JSON number stored as raw text to preserve precision. */
    record JNumber(String raw) implements JsonValue {}

    /** JSON boolean value. */
    record JBool(boolean value) implements JsonValue {}

    /** JSON null literal. */
    record JNull() implements JsonValue {}
}
