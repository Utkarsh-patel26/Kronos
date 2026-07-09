package io.kronos.common.metrics;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Shared label handling for metrics. Labels are immutable and rendered into the
 * Prometheus {@code {k="v",...}} form, with values escaped per the exposition
 * format spec.
 */
abstract class AbstractMetric implements Metric {

    private final String name;
    private final String help;
    private final Map<String, String> labels;

    AbstractMetric(String name, String help, String... labelPairs) {
        this.name   = name;
        this.help   = help;
        this.labels = toLabels(labelPairs);
    }

    @Override public String name() { return name; }
    @Override public String help() { return help; }

    /** Renders {@code {k="v",...}}, or an empty string when there are no labels. */
    protected String labelStr() {
        return labelStr(null, null);
    }

    /** Renders the labels with one extra label appended (used for the histogram {@code le}). */
    protected String labelStr(String extraKey, String extraVal) {
        if (labels.isEmpty() && extraKey == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, String> e : labels.entrySet()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            sb.append(e.getKey()).append("=\"").append(escape(e.getValue())).append('"');
        }
        if (extraKey != null) {
            if (!first) {
                sb.append(',');
            }
            sb.append(extraKey).append("=\"").append(escape(extraVal)).append('"');
        }
        return sb.append('}').toString();
    }

    static Map<String, String> toLabels(String... labelPairs) {
        if (labelPairs.length % 2 != 0) {
            throw new IllegalArgumentException("labelPairs must be key/value pairs, got odd count");
        }
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i < labelPairs.length; i += 2) {
            m.put(labelPairs[i], labelPairs[i + 1]);
        }
        return m;
    }

    static String escape(String v) {
        return v.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }
}
