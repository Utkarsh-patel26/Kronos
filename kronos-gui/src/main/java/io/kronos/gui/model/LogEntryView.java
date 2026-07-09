package io.kronos.gui.model;

/**
 * A single Raft log entry as shown in the dashboard's log viewer.
 *
 * @param index    the entry's log index
 * @param term     the term in which the entry was created
 * @param command  a human-readable summary of the command (e.g. "PUT foo")
 * @param committed whether the entry is at or below the leader's commit index
 */
public record LogEntryView(long index, long term, String command, boolean committed) {
}
