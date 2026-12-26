package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.azure.core.amqp.AmqpTransportType;
import com.azure.messaging.eventhubs.EventHubClientBuilder;
import com.azure.messaging.eventhubs.EventHubConsumerAsyncClient;
import com.azure.messaging.eventhubs.models.EventPosition;
import com.azure.messaging.eventhubs.models.ReceiveOptions;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

/** Azure SDK receiver. Kafka Connect owns the partition assignment. */
final class AzureNativeEventHub implements NativeEventHub {
    private static final Duration ADMIN_TIMEOUT = Duration.ofSeconds(15);
    private final EventHubConsumerAsyncClient consumer;

    AzureNativeEventHub(FlowLogSourceConfig config) {
        EventHubClientBuilder builder = new EventHubClientBuilder().consumerGroup(config.amqpConsumerGroup())
                .prefetchCount(Math.min(32, config.getInt(FlowLogSourceConfig.AMQP_MAX_IN_FLIGHT)))
                .transportType("websockets".equals(config.getString(FlowLogSourceConfig.AMQP_TRANSPORT))
                        ? AmqpTransportType.AMQP_WEB_SOCKETS : AmqpTransportType.AMQP);
        String eventHub = config.getString(FlowLogSourceConfig.EVENTHUB_NAME);
        String connectionString = config.secret(FlowLogSourceConfig.EVENTHUB_CONNECTION_STRING);
        if (connectionString == null) {
            builder.credential(config.getString(FlowLogSourceConfig.EVENTHUB_NAMESPACE), eventHub, config.tokenCredential());
        } else {
            builder.connectionString(connectionString, eventHub);
        }
        consumer = builder.buildAsyncConsumerClient();
    }

    @Override
    public List<Integer> partitionIds() {
        return Objects.requireNonNull(consumer.getPartitionIds().map(Integer::parseInt).collectList().block(ADMIN_TIMEOUT));
    }

    @Override
    public Bounds bounds(int partition) {
        var properties = Objects.requireNonNull(consumer.getPartitionProperties(Integer.toString(partition)).block(ADMIN_TIMEOUT));
        return new Bounds(properties.getBeginningSequenceNumber(), properties.getLastEnqueuedSequenceNumber(),
                properties.isEmpty());
    }

    @Override
    public Flux<Event> receive(int partition, long nextSequence, long epoch) {
        ReceiveOptions options = new ReceiveOptions().setOwnerLevel(epoch);
        return consumer.receiveFromPartition(Integer.toString(partition),
                EventPosition.fromSequenceNumber(nextSequence, true), options).map(partitionEvent -> {
                    var data = partitionEvent.getData();
                    return new Event(data.getSequenceNumber(), data.getEnqueuedTime().toEpochMilli(),
                            data.getBodyAsBinaryData().toBytes());
                });
    }

    @Override
    public void close() {
        consumer.close();
    }
}
