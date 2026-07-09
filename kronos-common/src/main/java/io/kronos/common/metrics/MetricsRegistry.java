package io.kronos.common.metrics;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Thread-safe registry of metrics that renders the Prometheus text exposition
 * format. A hand-rolled stand-in for Micrometer — no external dependency.
 *
 * <p>Each metric series is uniquely identified by its name plus its label set, so
 * {@code counter("x","node","n1")} and {@code counter("x","node","n2")} are two
 * series in the same {@code x} family. {@link #scrape()} groups series by family
 * and emits one {@code # HELP}/{@code # TYPE} header per family.
 *
 * <p>A process-wide {@link #global()} instance is provided for convenience, but
 * each node typically owns its own registry so per-node series never collide.
 */
public final class MetricsRegistry {

    private static final MetricsRegistry GLOBAL = new MetricsRegistry();

    /** Process-wide shared registry. Prefer a per-node instance where isolation matters. */
    public static MetricsRegistry global() { return GLOBAL; }

    private final ConcurrentMap<String, Metric> metrics = new ConcurrentHashMap<>();

    public Counter counter(String name, String... labelPairs) {
        return (Counter) metrics.computeIfAbsent(
            key(name, labelPairs), k -> new Counter(name, name, labelPairs));
    }

    public Gauge gauge(String name, String... labelPairs) {
        return (Gauge) metrics.computeIfAbsent(
            key(name, labelPairs), k -> new Gauge(name, name, labelPairs));
    }

    public Histogram histogram(String name, double[] buckets, String... labelPairs) {
        return (Histogram) metrics.computeIfAbsent(
            key(name, labelPairs), k -> new Histogram(name, name, buckets, labelPairs));
    }

    /** Renders all registered metrics in Prometheus exposition format. */
    public String scrape() {
        // Group series by family name (sorted for stable output).
        Map<String, List<Metric>> families = new TreeMap<>();
        for (Metric m : metrics.values()) {
            families.computeIfAbsent(m.name(), n -> new ArrayList<>()).add(m);
        }

        StringBuilder sb = new StringBuilder(512);
        for (Map.Entry<String, List<Metric>> family : families.entrySet()) {
            List<Metric> series = family.getValue();
            Metric head = series.get(0);
            sb.append("# HELP ").append(head.name()).append(' ').append(head.help()).append('\n');
            sb.append("# TYPE ").append(head.name()).append(' ').append(head.type()).append('\n');
            for (Metric m : series) {
                m.writeSamples(sb);
            }
        }
        return sb.toString();
    }

    private static String key(String name, String... labelPairs) {
        return name + '|' + String.join("", labelPairs);
    }
}
