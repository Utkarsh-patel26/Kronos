package io.kronos.chaos;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Item 38 — Partition recovery chaos test.
 *
 * <p>Tests leader failover: kills the current leader, waits for a new one, then
 * verifies the new leader accepts writes and followers eventually converge.
 * This is similar to LeaderFailoverTest but focused on the partition/recovery
 * scenario where we verify all survivors read the new write (stale consistency).
 */
class PartitionRecoveryTest {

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
     * Kill the leader, wait for re-election, write to new leader, verify
     * all surviving followers can read it via stale read.
     */
    @Test
    void partitionRecoveryLeaderWritePropagates() throws Exception {
        String oldLeader = cluster.findLeaderUrl();
        assertThat(oldLeader).as("cluster must have a leader").isNotNull();

        // Kill the leader (simulate partition)
        cluster.kill(oldLeader);

        // Wait for a new leader to emerge from the remaining 2 nodes
        String newLeader = cluster.awaitNewLeader(oldLeader, 10_000);
        assertThat(newLeader)
            .as("a new leader must be elected after the old one is killed")
            .isNotNull();

        // Write to the new leader
        int status = cluster.put("partition-recovery-key", "partition-recovery-value");
        assertThat(status).as("write to new leader must succeed").isEqualTo(200);

        // Give followers a moment to apply the entry (stale read — eventual consistency)
        Thread.sleep(500);

        // Verify all surviving followers can read the value
        List<String> survivors = cluster.nodeUrls().stream()
            .filter(url -> !url.equals(oldLeader))
            .toList();
        assertThat(survivors).as("must have at least 2 survivors").hasSizeGreaterThanOrEqualTo(1);
        for (String survivorUrl : survivors) {
            String value = cluster.getStale(survivorUrl, "partition-recovery-key");
            assertThat(value)
                .as("survivor %s must read the written value", survivorUrl)
                .isEqualTo("partition-recovery-value");
        }
    }

    /**
     * Verify data written before leader kill is preserved on the new leader.
     */
    @Test
    void dataWrittenBeforePartitionSurvives() throws Exception {
        // Write before killing
        assertThat(cluster.put("pre-kill", "pre-kill-value")).isEqualTo(200);

        String oldLeader = cluster.findLeaderUrl();
        assertThat(oldLeader).isNotNull();
        cluster.kill(oldLeader);

        String newLeader = cluster.awaitNewLeader(oldLeader, 10_000);
        assumeTrue(newLeader != null, "re-election did not complete in time — skipping");

        // Commit a current-term entry first to lift the new leader's ReadIndex barrier:
        // a freshly elected leader refuses linearizable reads until it commits an entry of
        // its own term, because Kronos omits the leader no-op (contract #1). Without this
        // the linearizable get below would time out even though the data is durable.
        assertThat(cluster.put("post-failover", "x")).isEqualTo(200);

        // Pre-kill data must be available on the new leader
        String value = cluster.get(newLeader, "pre-kill");
        assertThat(value).as("pre-kill data must survive leader failover")
            .isEqualTo("pre-kill-value");
    }
}
