package io.kronos.common.metrics;

import java.util.concurrent.atomic.AtomicLong;

/**
 * A value that can go up or down (current term, commit index, replication lag).
 * Lock-free: the double value is stored as raw long bits in an {@link AtomicLong}.
 */
public final class Gauge extends AbstractMetric {

    private final AtomicLong bits = new AtomicLong(Double.doubleToLongBits(0.0));

    Gauge(String name, String help, String... labelPairs) {
        super(name, help, labelPairs);
    }

    public void set(double v) { bits.set(Double.doubleToLongBits(v)); }
    public void set(long v)   { set((double) v); }

    public void add(double delta) {
        bits.updateAndGet(b -> Double.doubleToLongBits(Double.longBitsToDouble(b) + delta));
    }

    public void increment() { add(1.0); }
    public void decrement() { add(-1.0); }

    public double get() { return Double.longBitsToDouble(bits.get()); }

    @Override public String type() { return "gauge"; }

    @Override
    public void writeSamples(StringBuilder sb) {
        sb.append(name()).append(labelStr()).append(' ').append(format(get())).append('\n');
    }

    /** Render whole numbers without a trailing {@code .0} for cleaner output. */
    static String format(double v) {
        if (v == Math.rint(v) && !Double.isInfinite(v)) {
            return Long.toString((long) v);
        }
        return Double.toString(v);
    }
}
