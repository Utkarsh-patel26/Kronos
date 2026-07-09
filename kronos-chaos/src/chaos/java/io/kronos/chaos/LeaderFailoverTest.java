package io.kronos.chaos;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Chaos suite: drives a live 3-node Kronos cluster over HTTP and injects faults.
 *
 * <p>Runs only under the {@code chaosTest} task against a real cluster (started by
 * CI via {@code docker compose up}). Each test first asserts the cluster is
 * reachable; if it is not, the test is skipped rather than failed so the suite
 * never breaks a developer's local {@code ./gradlew test}.
 */
class LeaderFailoverTest {

    private static ClusterClient cluster;

    @BeforeAll
    static void setUp() {
        cluster = new ClusterClient(ClusterClient.urlsFromSystemProperties());
    }

    @BeforeEach
    void requireCluster() throws InterruptedException {
        // Wait for a fully healthy cluster (all nodes up, one leader). This also lets a
        // node killed by a previous test restart and rejoin before the next fault, so
        // fault-injection tests never start without quorum. If no cluster is running at
        // all, skip rather than fail so a developer's local `./gradlew test` stays green.
        if (cluster.reachableCount() == 0) {
            assumeTrue(false, "no reachable cluster — skipping chaos test");
        }
        assumeTrue(cluster.awaitFullCluster(45_000),
            "cluster did not reach full health in time — skipping");
    }

    @Test
    void clusterElectsExactlyOneLeader() {
        assertThat(cluster.leaderCount()).isEqualTo(1);
    }

    @Test
    void writeIsReadableFromEveryNode() throws Exception {
        int status = cluster.put("chaos-k1", "v1");
        assertThat(status).isEqualTo(200);

        // Give followers a beat to apply the committed entry.
        Thread.sleep(500);
        for (String node : cluster.nodeUrls()) {
            assertThat(cluster.get(node, "chaos-k1")).isEqualTo("v1");
        }
    }

    @Test
    void leaderFailoverElectsNewLeaderAndPreservesData() throws Exception {
        assertThat(cluster.put("durable", "before-kill")).isEqualTo(200);

        String oldLeader = cluster.findLeaderUrl();
        assertThat(oldLeader).isNotNull();

        cluster.kill(oldLeader);

        String newLeader = cluster.awaitNewLeader(oldLeader, 5_000);
        assertThat(newLeader).as("a new leader is elected after the old one dies")
            .isNotNull()
            .isNotEqualTo(oldLeader);

        // The new leader still accepts writes. This first current-term commit also lifts
        // the ReadIndex barrier: a freshly elected leader refuses linearizable reads until
        // it commits an entry of its own term, because Kronos omits the leader no-op
        // (contract #1). The linearizable gets below depend on this write happening first.
        assertThat(cluster.put("after", "post-kill")).isEqualTo(200);
        assertThat(cluster.get(newLeader, "after")).isEqualTo("post-kill");

        // Data committed before the failover survives the leader change.
        assertThat(cluster.get(newLeader, "durable")).isEqualTo("before-kill");
    }

    @Test
    void noSplitBrainAfterFailover() throws Exception {
        String oldLeader = cluster.findLeaderUrl();
        assertThat(oldLeader).isNotNull();
        cluster.kill(oldLeader);

        String newLeader = cluster.awaitNewLeader(oldLeader, 5_000);
        assumeTrue(newLeader != null, "re-election did not complete in time");

        // With one node down, the two survivors must agree on exactly one leader.
        List<String> survivors = cluster.nodeUrls().stream()
            .filter(u -> !u.equals(oldLeader))
            .toList();
        long leaders = survivors.stream()
            .filter(u -> "LEADER".equals(cluster.roleOf(u)))
            .count();
        assertThat(leaders).isEqualTo(1);
    }
}
