package com.github.boredengineer.kafka.connect.azure.flowlogs;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.config.Config;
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
        FlowLogSourceConfig config = new FlowLogSourceConfig(props);
        this.props = new HashMap<>(props);
        if (config.usesEventHubs() && !config.usesAmqp()) {
            this.props.putIfAbsent(FlowLogSourceConfig.EVENTHUB_GROUP_ID, props.get("name"));
        }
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
        if (maxTasks < 1) return List.of();
        FlowLogSourceConfig config = new FlowLogSourceConfig(props);
        if (!config.usesEventHubs()) {
            return List.of(new HashMap<>(props));
        }
        List<Integer> partitions;
        if (config.usesAmqp()) {
            try (NativeEventHub client = new AzureNativeEventHub(config)) {
                partitions = client.partitionIds().stream().sorted().toList();
            }
        } else {
            partitions = partitions(config);
        }
        if (partitions.isEmpty()) return List.of();
        List<Map<String, String>> configs = new ArrayList<>();
        for (List<Integer> group :
                ConnectorUtils.groupPartitions(partitions, Math.min(maxTasks, partitions.size()))) {
            Map<String, String> taskConfig = new HashMap<>(props);
            taskConfig.put(FlowLogSourceConfig.TASK_PARTITIONS,
                    group.stream().map(String::valueOf).collect(Collectors.joining(",")));
            configs.add(taskConfig);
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
    public Config validate(Map<String, String> connectorConfig) {
        Config validation = super.validate(connectorConfig);
        String source = notificationSource(connectorConfig);
        List<String> required = new ArrayList<>(
                FlowLogSourceConfig.REQUIRED_NOTIFICATION_SETTINGS.getOrDefault(source, List.of()));
        if (FlowLogSourceConfig.EVENT_HUBS.equals(source) && FlowLogSourceConfig.AMQP.equals(eventHubProtocol(connectorConfig))) {
            required.addAll(FlowLogSourceConfig.REQUIRED_AMQP_SETTINGS);
        }
        validation.configValues().forEach(value -> {
            if (required.contains(value.name()) && (value.value() == null || value.value().toString().isBlank())) {
                value.addErrorMessage(value.name() + " is required for the selected notification input and protocol");
            }
        });
        return validation;
    }

    @Override
    public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> connectorConfig) {
        // Kafka source offsets can be committed with the records in a worker transaction.
        return FlowLogSourceConfig.EVENT_HUBS.equals(notificationSource(connectorConfig))
                && FlowLogSourceConfig.KAFKA.equals(eventHubProtocol(connectorConfig))
                ? ExactlyOnceSupport.SUPPORTED : ExactlyOnceSupport.UNSUPPORTED;
    }

    private static String eventHubProtocol(Map<String, String> config) {
        String protocol = config.get(FlowLogSourceConfig.EVENTHUB_PROTOCOL);
        return protocol == null ? FlowLogSourceConfig.KAFKA : protocol.trim();
    }

    private static String notificationSource(Map<String, String> config) {
        String source = config.get(FlowLogSourceConfig.NOTIFICATION_SOURCE);
        return source == null ? FlowLogSourceConfig.EVENT_HUBS : source.trim();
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
