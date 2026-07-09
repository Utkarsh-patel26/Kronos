package io.kronos.testcontainers;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.HttpWaitStrategy;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

/**
 * Item 168 — Testcontainers integration for Kronos.
 *
 * <p>Starts a single Kronos node (from the published GHCR image or a custom image)
 * with a configurable nodeId, raft port, and HTTP port. The container waits until
 * {@code /health} returns 200 before handing control back to the test.
 *
 * <p>Usage (JUnit 5):
 * <pre>{@code
 * @Testcontainers
 * class MyIntegrationTest {
 *
 *     @Container
 *     static KronosContainer node = new KronosContainer()
 *         .withNodeId("node1")
 *         .withPeers("");  // single-node cluster
 *
 *     @Test
 *     void canPutAndGet() {
 *         String baseUrl = node.getHttpBaseUrl();
 *         // use baseUrl with HttpKvClient or plain HttpClient
 *     }
 * }
 * }</pre>
 */
@SuppressWarnings({"unchecked", "rawtypes"})
public final class KronosContainer extends GenericContainer<KronosContainer> {

    private static final int DEFAULT_RAFT_PORT = 7000;
    private static final int DEFAULT_HTTP_PORT = 8080;

    private static final String DEFAULT_IMAGE =
        "ghcr.io/utkarsh-patel26/kronos-server:latest";

    private String nodeId             = "node1";
    private int    raftPort           = DEFAULT_RAFT_PORT;
    private int    httpPort           = DEFAULT_HTTP_PORT;
    private String peers              = "";
    private String dataDir            = "/data/kronos";
    private int    snapshotThreshold  = 1000;

    /** Create a container using the default published image. */
    public KronosContainer() {
        this(DockerImageName.parse(DEFAULT_IMAGE));
    }

    /** Create a container using a custom image name. */
    public KronosContainer(DockerImageName imageName) {
        super(imageName);
    }

    /** Set the Raft node identifier (default: "node1"). */
    public KronosContainer withNodeId(String id) {
        this.nodeId = id;
        return this;
    }

    /** Set the Raft port inside the container (default: 7000). */
    public KronosContainer withRaftPort(int port) {
        this.raftPort = port;
        return this;
    }

    /** Set the HTTP port inside the container (default: 8080). */
    public KronosContainer withHttpPort(int port) {
        this.httpPort = port;
        return this;
    }

    /**
     * Peer list in the format {@code "node2=host2:7001,node3=host3:7002"}.
     * Pass an empty string for a single-node cluster.
     */
    public KronosContainer withPeers(String peerList) {
        this.peers = peerList;
        return this;
    }

    /** Override the data directory inside the container (default: "/data/kronos"). */
    public KronosContainer withDataDir(String dir) {
        this.dataDir = dir;
        return this;
    }

    /** Override the snapshot threshold (entries before compaction; default: 1000). */
    public KronosContainer withSnapshotThreshold(int threshold) {
        this.snapshotThreshold = threshold;
        return this;
    }

    @Override
    protected void configure() {
        // Expose ports
        addExposedPort(raftPort);
        addExposedPort(httpPort);

        // Build env-var config (Kronos reads KRONOS_* env vars)
        addEnv("KRONOS_NODE_ID",             nodeId);
        addEnv("KRONOS_BIND_HOST",           "0.0.0.0");
        addEnv("KRONOS_RAFT_PORT",           String.valueOf(raftPort));
        addEnv("KRONOS_HTTP_PORT",           String.valueOf(httpPort));
        addEnv("KRONOS_DATA_DIR",            dataDir);
        addEnv("KRONOS_PEERS",               peers);
        addEnv("KRONOS_SNAPSHOT_THRESHOLD",  String.valueOf(snapshotThreshold));
        addEnv("KRONOS_DEBUG_ENABLED",       "true");

        // Wait until /health returns 200
        waitingFor(new HttpWaitStrategy()
            .forPort(httpPort)
            .forPath("/health")
            .withStartupTimeout(Duration.ofSeconds(60)));
    }

    /**
     * Returns the base HTTP URL for reaching this node from the test host.
     * Uses the mapped (ephemeral) host port.
     */
    public String getHttpBaseUrl() {
        return "http://" + getHost() + ":" + getMappedPort(httpPort);
    }

    /**
     * Returns the mapped raft port on the test host, for configuring peer addresses
     * when wiring up a multi-node cluster across multiple containers.
     */
    public int getMappedRaftPort() {
        return getMappedPort(raftPort);
    }
}
