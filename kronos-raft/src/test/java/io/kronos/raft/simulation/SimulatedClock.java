package io.kronos.raft.simulation;

import io.kronos.common.util.ClockSource;

/**
 * Item 84 — manually-advanced clock for deterministic simulation.
 *
 * Tests advance simulated time in controlled steps instead of waiting on real
 * wall-clock time, making failure scenarios reproducible from a seed.
 */
public final class SimulatedClock implements ClockSource {

    private long wallMs;
    private long monoNs;

    public SimulatedClock() {
        this(0L);
    }

    public SimulatedClock(long startMs) {
        this.wallMs = startMs;
        this.monoNs = startMs * 1_000_000L;
    }

    /** Advance the simulated clock by {@code ms} milliseconds. */
    public void advance(long ms) {
        if (ms < 0) {
            throw new IllegalArgumentException("cannot advance clock backwards");
        }
        wallMs += ms;
        monoNs += ms * 1_000_000L;
    }

    /** Set the simulated wall-clock to an absolute epoch-millisecond value. */
    public void set(long epochMs) {
        wallMs = epochMs;
        monoNs = epochMs * 1_000_000L;
    }

    @Override
    public long wallTimeMillis() {
        return wallMs;
    }

    @Override
    public long monotonicNanos() {
        return monoNs;
    }
}
