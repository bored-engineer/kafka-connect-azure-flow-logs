package com.github.boredengineer.kafka.connect.azure.flowlogs;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.util.ConnectorUtils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Emits each record of Azure NSG / VNet flow logs as a Kafka record, or as one per flow, as soon as Network
 * Watcher commits it to Blob Storage.
 */
public class FlowLogSourceConnector extends SourceConnector {

    private Map<String, String> props;

    @Override
    public void start(Map<String, String> props) {
        new FlowLogSourceConfig(props); // fail fast on invalid configuration
        this.props = new HashMap<>(props);
        this.props.putIfAbsent(FlowLogSourceConfig.EVENTHUB_GROUP_ID, props.get("name"));
    }

    @Override
    public Class<? extends Task> taskClass() {
        return FlowLogSourceTask.class;
    }

    /**
     * Divides the event hub's partitions among the tasks. Event Grid uses the blob URL as the partition
     * key, so all events of a blob are in one partition, and no two tasks ever read the same blob.
     */
    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        List<Integer> partitions = partitions(new FlowLogSourceConfig(props));
        List<Map<String, String>> configs = new ArrayList<>();
        for (List<Integer> group :
                ConnectorUtils.groupPartitions(partitions, Math.min(maxTasks, partitions.size()))) {
            Map<String, String> config = new HashMap<>(props);
            config.put(FlowLogSourceConfig.TASK_PARTITIONS,
                    group.stream().map(String::valueOf).collect(Collectors.joining(",")));
            configs.add(config);
        }
        return configs;
    }

    private static List<Integer> partitions(FlowLogSourceConfig config) {
        String eventHub = config.getString(FlowLogSourceConfig.EVENTHUB_NAME);
        try (Consumer<byte[], byte[]> consumer = config.createConsumer()) {
            List<PartitionInfo> partitions = consumer.partitionsFor(eventHub);
            if (partitions == null || partitions.isEmpty()) {
                throw new ConnectException("Event hub " + eventHub + " does not exist");
            }
            return partitions.stream().map(PartitionInfo::partition).sorted().toList();
        } catch (KafkaException e) {
            throw new ConnectException("Failed to look up the partitions of event hub " + eventHub, e);
        }
    }

    @Override
    public void stop() {}

    @Override
    public ConfigDef config() {
        return FlowLogSourceConfig.CONFIG_DEF;
    }

    @Override
    public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> connectorConfig) {
        // Each record carries the exact position to resume from, and no two tasks share a blob.
        return ExactlyOnceSupport.SUPPORTED;
    }

    @Override
    public String version() {
        return implementationVersion();
    }

    static String implementationVersion() {
        String version = FlowLogSourceConnector.class.getPackage().getImplementationVersion();
        return version == null ? "unknown" : version;
    }
}
