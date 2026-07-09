package io.kronos.server.http;

/**
 * Item 169 — Drain mode. When a node is draining, write requests are rejected
 * with 503 so operators can gracefully shift traffic before maintenance. Reads
 * are never blocked. Held in a static volatile so all handlers share the same
 * state without constructor wiring.
 */
public final class DrainState {

    private static volatile boolean draining = false;

    private DrainState() {}

    /** Returns true when the node is in drain mode (writes should be rejected). */
    public static boolean isDraining() {
        return draining;
    }

    /** Sets drain mode on or off. */
    public static void setDraining(boolean value) {
        draining = value;
    }
}
