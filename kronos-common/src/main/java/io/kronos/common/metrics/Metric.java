package io.kronos.common.metrics;

/**
 * A single metric series (a name plus a fixed set of labels). Implementations
 * render themselves into the Prometheus text exposition format.
 *
 * <p>The {@link MetricsRegistry} groups metrics that share a {@link #name()} into
 * one family and writes the {@code # HELP}/{@code # TYPE} header once, so each
 * metric only contributes its sample lines via {@link #writeSamples}.
 */
public interface Metric {

    /** The metric family name, e.g. {@code raft_elections_total}. */
    String name();

    /** Prometheus metric type: {@code counter}, {@code gauge}, or {@code histogram}. */
    String type();

    /** One-line human description for the {@code # HELP} row. */
    String help();

    /** Appends this series' sample line(s) (no HELP/TYPE header). */
    void writeSamples(StringBuilder sb);
}
