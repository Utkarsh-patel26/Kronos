package io.kronos.common.util;

/**
 * Item 121 — Hybrid Logical Clock. Produces strictly monotone timestamps that
 * track wall-clock time with a per-millisecond logical counter for sub-ms ordering.
 *
 * <p>Packed format: {@code (wallMs << 20) | counter}. Supports ~1M events/ms;
 * wall-clock range up to year 2527 with 64-bit longs.
 *
 * <p>All public methods are thread-safe (synchronized).
 */
public final class HybridLogicalClock {

    private static final int COUNTER_BITS = 20;
    private static final long COUNTER_MASK = (1L << COUNTER_BITS) - 1;

    private long wallMs;
    private long counter;

    /** Advance the clock. Returns the new packed HLC timestamp. */
    public synchronized long tick(long physicalMs) {
        if (physicalMs > wallMs) {
            wallMs = physicalMs;
            counter = 0;
        } else {
            counter++;
            if (counter > COUNTER_MASK) {
                // Physical time is stuck; overflow into the next "ms" bucket.
                wallMs++;
                counter = 0;
            }
        }
        return (wallMs << COUNTER_BITS) | counter;
    }

    /** Return the current packed HLC without advancing it. Thread-safe. */
    public synchronized long current() {
        return (wallMs << COUNTER_BITS) | counter;
    }

    /** Extract the wall-clock millisecond component from a packed HLC value. */
    public static long wallMs(long packed) { return packed >>> COUNTER_BITS; }

    /** Extract the logical counter component from a packed HLC value. */
    public static long counter(long packed) { return packed & COUNTER_MASK; }
}
