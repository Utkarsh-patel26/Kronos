package io.kronos.storage.snapshot;

public final class CorruptedSnapshotException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public CorruptedSnapshotException(String message) {
        super(message);
    }
}
