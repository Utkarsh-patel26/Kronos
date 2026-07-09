package io.kronos.gui;

import java.util.List;

/**
 * The set of node HTTP base URLs the dashboard polls. Resolved, in order of
 * precedence, from:
 *
 * <ol>
 *   <li>command-line arguments (one base URL each, or a single comma-separated list)</li>
 *   <li>the {@code kronos.nodes} system property (comma-separated)</li>
 *   <li>a built-in default of three local nodes on ports 8001-8003</li>
 * </ol>
 */
public final class ClusterConfig {

    private static final List<String> DEFAULT_NODES = List.of(
        "http://127.0.0.1:8001",
        "http://127.0.0.1:8002",
        "http://127.0.0.1:8003");

    private final List<String> nodeUrls;

    private ClusterConfig(List<String> nodeUrls) {
        this.nodeUrls = List.copyOf(nodeUrls);
    }

    public static ClusterConfig from(String[] args) {
        if (args != null && args.length > 0) {
            return new ClusterConfig(splitAndNormalize(String.join(",", args)));
        }
        String prop = System.getProperty("kronos.nodes");
        if (prop != null && !prop.isBlank()) {
            return new ClusterConfig(splitAndNormalize(prop));
        }
        return new ClusterConfig(DEFAULT_NODES);
    }

    public List<String> nodeUrls() {
        return nodeUrls;
    }

    private static List<String> splitAndNormalize(String raw) {
        return java.util.Arrays.stream(raw.split(","))
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .map(ClusterConfig::ensureScheme)
            .map(ClusterConfig::stripTrailingSlash)
            .toList();
    }

    private static String ensureScheme(String url) {
        return url.startsWith("http://") || url.startsWith("https://") ? url : "http://" + url;
    }

    private static String stripTrailingSlash(String url) {
        return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
    }
}
