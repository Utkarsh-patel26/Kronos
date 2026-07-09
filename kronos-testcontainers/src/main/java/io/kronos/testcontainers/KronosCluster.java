package io.kronos.testcontainers;

import org.testcontainers.containers.Network;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Helper that wires a set of {@link KronosContainer} nodes into a cluster,
 * assigning peers automatically so they can communicate over a shared Docker network.
 *
 * <p>Usage:
 * <pre>{@code
 * KronosCluster cluster = KronosCluster.of(3);
 * cluster.start();
 * String leaderUrl = cluster.getHttpBaseUrl(0); // pick any node; redirects to leader
 * // ... test ...
 * cluster.stop();
 * }</pre>
 */
public final class KronosCluster {

    private final Network network;
    private final List<KronosContainer> nodes;
    private final int size;

    private KronosCluster(int clusterSize) {
        this.size    = clusterSize;
        this.network = Network.newNetwork();
        this.nodes   = new ArrayList<>(clusterSize);
    }

    /** Create a cluster of {@code nodeCount} nodes (minimum 1). */
    public static KronosCluster of(int nodeCount) {
        if (nodeCount < 1) {
            throw new IllegalArgumentException("nodeCount must be >= 1");
        }
        KronosCluster cluster = new KronosCluster(nodeCount);
        cluster.buildNodes();
        return cluster;
    }

    private void buildNodes() {
        int baseRaft = 7000;
        int baseHttp = 8080;

        // Collect specs first so we can cross-reference peers
        List<String[]> specs = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            specs.add(new String[]{
                "node" + (i + 1),           // nodeId
                "kronos-node" + (i + 1),    // Docker network alias
                String.valueOf(baseRaft + i),
                String.valueOf(baseHttp + i)
            });
        }

        for (int i = 0; i < size; i++) {
            String[] spec = specs.get(i);
            StringBuilder peersBuilder = new StringBuilder();
            for (int j = 0; j < size; j++) {
                if (j == i) {
                    continue;
                }
                String[] peer = specs.get(j);
                if (peersBuilder.length() > 0) {
                    peersBuilder.append(',');
                }
                // peer format: nodeId=host:raftPort
                peersBuilder.append(peer[0]).append('=').append(peer[1]).append(':').append(peer[2]);
            }

            int raftPort = Integer.parseInt(spec[2]);
            int httpPort = Integer.parseInt(spec[3]);

            KronosContainer node = new KronosContainer()
                .withNodeId(spec[0])
                .withRaftPort(raftPort)
                .withHttpPort(httpPort)
                .withPeers(peersBuilder.toString())
                .withNetwork(network)
                .withNetworkAliases(spec[1]);
            nodes.add(node);
        }
    }

    /** Start all nodes in parallel. */
    public void start() {
        nodes.parallelStream().forEach(KronosContainer::start);
    }

    /** Stop all nodes and close the shared network. */
    public void stop() {
        nodes.forEach(KronosContainer::stop);
        network.close();
    }

    /** Return the HTTP base URL for node at {@code index} (0-based). */
    public String getHttpBaseUrl(int index) {
        return nodes.get(index).getHttpBaseUrl();
    }

    /** Return all nodes (unmodifiable). */
    public List<KronosContainer> getNodes() {
        return Collections.unmodifiableList(nodes);
    }
}
