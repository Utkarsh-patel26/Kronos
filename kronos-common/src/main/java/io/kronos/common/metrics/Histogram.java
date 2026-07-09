package io.kronos.common.metrics;

/**
 * A cumulative histogram with fixed bucket upper bounds, rendered in the
 * Prometheus histogram format ({@code _bucket{le=...}}, {@code _sum},
 * {@code _count}). Buckets must be supplied in ascending order.
 *
 * <p>{@code observe} and {@code writeSamples} are synchronized; observations are
 * infrequent relative to scrapes, so the simple lock is fine.
 */
public final class Histogram extends AbstractMetric {

    private final double[] buckets;     // ascending upper bounds (le)
    private final long[]   cumulative;  // cumulative[i] = count of observations <= buckets[i]
    private long   count;
    private double sum;

    Histogram(String name, String help, double[] buckets, String... labelPairs) {
        super(name, help, labelPairs);
        this.buckets    = buckets.clone();
        this.cumulative = new long[buckets.length];
    }

    public synchronized void observe(double value) {
        count++;
        sum += value;
        for (int i = 0; i < buckets.length; i++) {
            if (value <= buckets[i]) {
                cumulative[i]++;
            }
        }
    }

    public synchronized long count() { return count; }
    public synchronized double sum() { return sum; }

    /** Cumulative count of observations less than or equal to {@code buckets[i]}. */
    public synchronized long bucketCount(int i) { return cumulative[i]; }

    @Override public String type() { return "histogram"; }

    @Override
    public synchronized void writeSamples(StringBuilder sb) {
        for (int i = 0; i < buckets.length; i++) {
            sb.append(name()).append("_bucket")
              .append(labelStr("le", Gauge.format(buckets[i])))
              .append(' ').append(cumulative[i]).append('\n');
        }
        sb.append(name()).append("_bucket").append(labelStr("le", "+Inf"))
          .append(' ').append(count).append('\n');
        sb.append(name()).append("_sum").append(labelStr())
          .append(' ').append(sum).append('\n');
        sb.append(name()).append("_count").append(labelStr())
          .append(' ').append(count).append('\n');
    }
}
