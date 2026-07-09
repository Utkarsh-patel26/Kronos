package io.kronos.kafka;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Kafka Connect Source Connector that replicates CDC events from the Kronos export stream.
 */
public class KronosSourceConnector extends SourceConnector {

    public static final String ENDPOINTS_CONFIG = "kronos.endpoints";
    public static final String TOPIC_CONFIG     = "kronos.topic";
    public static final String START_INDEX_CONFIG = "kronos.start.index";

    private static final ConfigDef CONFIG_DEF = new ConfigDef()
        .define(ENDPOINTS_CONFIG, Type.STRING, Importance.HIGH, "Comma-separated base URLs of the Kronos cluster")
        .define(TOPIC_CONFIG, Type.STRING, "kronos-cdc", Importance.MEDIUM, "Kafka topic to publish CDC events")
        .define(START_INDEX_CONFIG, Type.LONG, 0L, Importance.LOW, "Starting log index to tail from");

    private Map<String, String> configProps;

    @Override
    public void start(Map<String, String> props) {
        this.configProps = props;
    }

    @Override
    public Class<? extends Task> taskClass() {
        return KronosSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        // Parallelizing CDC tailing from a single linearizable log stream is usually done with 1 task
        // to maintain strict global ordering. We allocate the config to one task.
        List<Map<String, String>> configs = new ArrayList<>();
        Map<String, String> taskProps = new HashMap<>(configProps);
        configs.add(taskProps);
        return configs;
    }

    @Override
    public void stop() {
        // No-op
    }

    @Override
    public ConfigDef config() {
        return CONFIG_DEF;
    }

    @Override
    public String version() {
        return "0.1.0";
    }
}
