package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.azure.core.credential.KeyCredential;
import com.azure.core.models.CloudEvent;
import com.azure.json.JsonProviders;
import com.azure.json.JsonWriter;
import com.azure.messaging.eventgrid.namespaces.EventGridReceiverAsyncClient;
import com.azure.messaging.eventgrid.namespaces.EventGridReceiverClientBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.List;

/** Consumes a queue-mode subscription on an Event Grid namespace topic. */
final class EventGridPullTransport implements PullTransport {
    private static final Logger log = LoggerFactory.getLogger(EventGridPullTransport.class);
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final Duration WAIT = Duration.ofSeconds(2);
    /** Azure subscriptions have a receive lock of at least sixty seconds. */
    private static final long MINIMUM_LOCK_MS = 60_000;

    private final EventGridReceiverAsyncClient receiver;

    EventGridPullTransport(FlowLogSourceConfig config) {
        this(client(config));
    }

    EventGridPullTransport(EventGridReceiverAsyncClient receiver) {
        this.receiver = receiver;
    }

    private static EventGridReceiverAsyncClient client(FlowLogSourceConfig config) {
        EventGridReceiverClientBuilder builder = new EventGridReceiverClientBuilder()
                .endpoint(config.getString(FlowLogSourceConfig.EVENTGRID_ENDPOINT))
                .topicName(config.getString(FlowLogSourceConfig.EVENTGRID_TOPIC))
                .subscriptionName(config.getString(FlowLogSourceConfig.EVENTGRID_SUBSCRIPTION));
        String key = config.secret(FlowLogSourceConfig.EVENTGRID_ACCESS_KEY);
        if (key == null) builder.credential(config.tokenCredential());
        else builder.credential(new KeyCredential(key));
        return builder.buildAsyncClient();
    }

    @Override
    public List<Lease> receive(int limit) {
        long until = System.currentTimeMillis() + MINIMUM_LOCK_MS;
        var result = receiver.receive(limit, WAIT).block(WAIT.plus(TIMEOUT));
        if (result == null || result.getDetails() == null) return List.of();
        return result.getDetails().stream().map(detail -> {
            CloudEvent event = detail.getEvent();
            String token = detail.getBrokerProperties().getLockToken();
            long timestamp = event.getTime() == null ? -1 : event.getTime().toInstant().toEpochMilli();
            return new Lease(event.getId(), token, serialize(event), timestamp, until);
        }).toList();
    }

    private static byte[] serialize(CloudEvent event) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (JsonWriter writer = JsonProviders.createWriter(bytes)) {
            event.toJson(writer);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot serialize the received CloudEvent", e);
        }
        return bytes.toByteArray();
    }

    @Override
    public boolean acknowledge(Lease lease) {
        var result = receiver.acknowledge(List.of(lease.token())).block(TIMEOUT);
        if (result != null && result.getSucceededLockTokens() != null
                && result.getSucceededLockTokens().contains(lease.token())) return true;
        log.warn("Event Grid did not acknowledge a notification");
        return false;
    }

    @Override
    public Lease renew(Lease lease) {
        long until = System.currentTimeMillis() + MINIMUM_LOCK_MS;
        var result = receiver.renewLocks(List.of(lease.token())).block(TIMEOUT);
        if (result != null && result.getSucceededLockTokens() != null
                && result.getSucceededLockTokens().contains(lease.token())) {
            return new Lease(lease.id(), lease.token(), lease.payload(), lease.timestamp(), until);
        }
        log.warn("Event Grid did not renew a notification lock");
        return null;
    }
}
