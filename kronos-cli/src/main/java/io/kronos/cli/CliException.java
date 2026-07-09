package io.kronos.cli;

/**
 * Signals a user-facing CLI error (bad arguments, server-reported failure) that
 * should be printed as a clean message and mapped to a non-zero exit code —
 * never a stack trace.
 */
final class CliException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    CliException(String message) {
        super(message);
    }
}
