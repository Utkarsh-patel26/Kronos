package io.kronos.chaos;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Item 38 — Follower stale-read and read-your-writes chaos test.
 *
 * <p>Verifies that:
 * <ol>
 *   <li>A value written to the leader appears on all followers within 2 s via stale reads.</li>
 *   <li>The {@code ?min-index=N} parameter (item 145 — read-your-writes) correctly blocks a
 *       follower read until the committed index N is applied.</li>
 * </ol>
 */
class FollowerReadTest {

    private static ClusterClient cluster;

    @BeforeAll
    static void setUp() {
        cluster = new ClusterClient(ClusterClient.urlsFromSystemProperties());
    }

    @BeforeEach
    void requireCluster() throws InterruptedException {
        if (cluster.reachableCount() == 0) {
            assumeTrue(false, "no reachable cluster — skipping chaos test");
        }
        assumeTrue(cluster.awaitFullCluster(45_000),
            "cluster did not reach full health in time — skipping");
    }

    /**
     * Write to the leader and verify all followers eventually serve the value
     * via stale reads (within 2 seconds of replication).
     */
    @Test
    void followerStaleReadsConverge() throws Exception {
        // Write to leader
        int status = cluster.put("follower-read-key", "follower-read-value");
        assertThat(status).as("write must succeed").isEqualTo(200);

        String leaderUrl = cluster.findLeaderUrl();
        assertThat(leaderUrl).isNotNull();

        List<String> followers = cluster.nodeUrls().stream()
            .filter(url -> !url.equals(leaderUrl))
            .toList();

        // Give followers up to 2 s to apply the committed entry
        long deadline = System.currentTimeMillis() + 2_000;
        for (String followerUrl : followers) {
            String value = null;
            while (System.currentTimeMillis() < deadline) {
                value = cluster.getStale(followerUrl, "follower-read-key");
                if ("follower-read-value".equals(value)) {
                    break;
                }
                Thread.sleep(50);
            }
            assertThat(value)
                .as("follower %s must converge to written value within 2 s", followerUrl)
                .isEqualTo("follower-read-value");
        }
    }

    /**
     * Write to the leader, capture the committed index from the response header,
     * then use {@code ?min-index=N} on a follower to get a consistent read
     * (item 145 — read-your-writes).
     */
    @Test
    void minIndexFollowerReadIsConsistent() throws Exception {
        String leaderUrl = cluster.findLeaderUrl();
        assumeTrue(leaderUrl != null, "no leader — skipping");

        // Write via the leader and get the committed index from the response
        long committedIndex = cluster.putAndGetIndex(leaderUrl, "min-index-key", "min-index-value");
        assumeTrue(committedIndex > 0, "could not determine committed index — skipping");

        List<String> followers = cluster.nodeUrls().stream()
            .filter(url -> !url.equals(leaderUrl))
            .toList();

        for (String followerUrl : followers) {
            // min-index read must block until the follower has applied index N
            String value = cluster.getWithMinIndex(followerUrl, "min-index-key", committedIndex);
            assertThat(value)
                .as("follower %s must return the written value via min-index=%d",
                    followerUrl, committedIndex)
                .isEqualTo("min-index-value");
        }
    }
}
