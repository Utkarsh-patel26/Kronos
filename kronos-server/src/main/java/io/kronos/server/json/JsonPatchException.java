package io.kronos.server.json;

/**
 * Thrown when a JSON parse or JSON Patch operation fails (item 139 — JSON document mode).
 * Used by {@link JsonParser} for malformed JSON and by {@link JsonPatch} for failed operations.
 */
public final class JsonPatchException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /** Creates a new exception with the given message. */
    public JsonPatchException(String message) {
        super(message);
    }
}
