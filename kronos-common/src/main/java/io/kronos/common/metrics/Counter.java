package io.kronos.common.metrics;

import java.util.concurrent.atomic.LongAdder;

/**
 * A monotonically increasing counter. Backed by {@link LongAdder} so hot paths
 * (every RPC, every commit) increment with minimal contention.
 */
public final class Counter extends AbstractMetric {

    private final LongAdder value = new LongAdder();

    Counter(String name, String help, String... labelPairs) {
        super(name, help, labelPairs);
    }

    public void increment()         { value.increment(); }
    public void incrementBy(long n) { value.add(n); }
    public long get()               { return value.sum(); }

    @Override public String type() { return "counter"; }

    @Override
    public void writeSamples(StringBuilder sb) {
        sb.append(name()).append(labelStr()).append(' ').append(value.sum()).append('\n');
    }
}
