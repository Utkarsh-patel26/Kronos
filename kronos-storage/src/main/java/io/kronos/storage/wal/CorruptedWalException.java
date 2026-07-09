package io.kronos.storage.wal;

public final class CorruptedWalException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public CorruptedWalException(String message) {
        super(message);
    }
}
