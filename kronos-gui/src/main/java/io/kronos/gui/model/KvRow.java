package io.kronos.gui.model;

/**
 * A row in the KV browser table. The dashboard tracks keys the operator has
 * interacted with this session (the HTTP API has no bulk-list endpoint), so the
 * table reflects the results of the PUT / GET / DELETE operations performed.
 *
 * @param key   the KV key
 * @param value a best-effort UTF-8 rendering of the stored value
 */
public record KvRow(String key, String value) {
}
