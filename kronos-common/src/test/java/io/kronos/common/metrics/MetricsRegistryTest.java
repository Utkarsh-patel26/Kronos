package io.kronos.common.metrics;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

class MetricsRegistryTest {

    private static final double[] BUCKETS   = {1, 5, 10, 25, 50, 100, 250, 500, 1000};
    private static final String   LABEL_NODE = "node";

    @Test
    void counterAccumulatesAndRenders() {
        MetricsRegistry r = new MetricsRegistry();
        Counter c = r.counter("raft_elections_total", LABEL_NODE,"n1");
        c.increment();
        c.incrementBy(4);
        assertThat(c.get()).isEqualTo(5);

        String out = r.scrape();
        assertThat(out).contains("# TYPE raft_elections_total counter");
        assertThat(out).contains("raft_elections_total{node=\"n1\"} 5");
    }

    @Test
    void sameNameDifferentLabelsAreSeparateSeriesInOneFamily() {
        MetricsRegistry r = new MetricsRegistry();
        r.counter("raft_rpcs_sent_total", LABEL_NODE,"n1").incrementBy(3);
        r.counter("raft_rpcs_sent_total", LABEL_NODE,"n2").incrementBy(7);

        String out = r.scrape();
        // Exactly one TYPE header for the family.
        assertThat(countOccurrences(out, "# TYPE raft_rpcs_sent_total")).isEqualTo(1);
        assertThat(out).contains("raft_rpcs_sent_total{node=\"n1\"} 3");
        assertThat(out).contains("raft_rpcs_sent_total{node=\"n2\"} 7");
    }

    @Test
    void counterFactoryReturnsSameInstanceForSameKey() {
        MetricsRegistry r = new MetricsRegistry();
        Counter a = r.counter("x", LABEL_NODE,"n1");
        Counter b = r.counter("x", LABEL_NODE,"n1");
        assertThat(a).isSameAs(b);
    }

    @Test
    void gaugeSetsAndRendersIntegersCleanly() {
        MetricsRegistry r = new MetricsRegistry();
        Gauge g = r.gauge("raft_commit_index", LABEL_NODE,"n1");
        g.set(42L);
        assertThat(g.get()).isEqualTo(42.0);
        assertThat(r.scrape()).contains("raft_commit_index{node=\"n1\"} 42");

        g.increment();
        assertThat(g.get()).isEqualTo(43.0);
    }

    @Test
    void histogramBucketCountsAreCumulativeAndAccurate() {
        MetricsRegistry r = new MetricsRegistry();
        Histogram h = r.histogram("raft_commit_latency_ms", BUCKETS, LABEL_NODE,"n1");

        // 10_000 observations: half at 3ms (<=5), half at 80ms (<=100)
        for (int i = 0; i < 5_000; i++) {
            h.observe(3.0);
        }
        for (int i = 0; i < 5_000; i++) {
            h.observe(80.0);
        }

        assertThat(h.count()).isEqualTo(10_000);
        assertThat(h.sum()).isEqualTo(5_000 * 3.0 + 5_000 * 80.0);

        // le=1 → 0, le=5 → 5000, le=50 → 5000, le=100 → 10000 (cumulative)
        assertThat(h.bucketCount(0)).isEqualTo(0);      // le=1
        assertThat(h.bucketCount(1)).isEqualTo(5_000);  // le=5
        assertThat(h.bucketCount(4)).isEqualTo(5_000);  // le=50
        assertThat(h.bucketCount(5)).isEqualTo(10_000); // le=100

        String out = r.scrape();
        assertThat(out).contains("# TYPE raft_commit_latency_ms histogram");
        assertThat(out).contains("raft_commit_latency_ms_bucket{node=\"n1\",le=\"5\"} 5000");
        assertThat(out).contains("raft_commit_latency_ms_bucket{node=\"n1\",le=\"+Inf\"} 10000");
        assertThat(out).contains("raft_commit_latency_ms_count{node=\"n1\"} 10000");
    }

    @Test
    void labelValuesAreEscaped() {
        MetricsRegistry r = new MetricsRegistry();
        r.gauge("g", "path", "a\"b\\c").set(1);
        assertThat(r.scrape()).contains("g{path=\"a\\\"b\\\\c\"} 1");
    }

    @Test
    void oddLabelPairsRejected() {
        MetricsRegistry r = new MetricsRegistry();
        assertThatThrownBy(() -> r.counter("x", "only-key"))
            .isInstanceOf(IllegalArgumentException.class);
    }

    private static int countOccurrences(String haystack, String needle) {
        int count = 0;
        int idx = 0;
        idx = haystack.indexOf(needle, idx);
        while (idx != -1) {
            count++;
            idx += needle.length();
            idx = haystack.indexOf(needle, idx);
        }
        return count;
    }
}
