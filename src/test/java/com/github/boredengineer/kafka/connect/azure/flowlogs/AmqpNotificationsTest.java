package com.github.boredengineer.kafka.connect.azure.flowlogs;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AmqpNotificationsTest {
    record Receive(int partition, long sequence, long epoch) {}

    static final class Hub implements NativeEventHub {
        final Map<Integer, Bounds> bounds = new HashMap<>();
        final Map<Integer, List<Event>> events = new HashMap<>();
        final List<Receive> received = new ArrayList<>();

        @Override
        public List<Integer> partitionIds() {
            return List.copyOf(bounds.keySet());
        }

        @Override
        public Bounds bounds(int partition) {
            return bounds.get(partition);
        }

        @Override
        public Flux<Event> receive(int partition, long sequence, long epoch) {
            received.add(new Receive(partition, sequence, epoch));
            return Flux.fromIterable(events.getOrDefault(partition, List.of()))
                    .filter(event -> event.sequence() >= sequence)
                    .concatWith(Flux.never());
        }
    }

    static final class Checkpoints implements AmqpCheckpointStore {
        final Map<Integer, Cursor> cursors = new java.util.concurrent.ConcurrentHashMap<>();

        @Override
        public Cursor claim(int partition, long initialSequence) {
            return cursors.compute(partition, (id, previous) -> previous == null
                    ? new Cursor(1, initialSequence, "init")
                    : new Cursor(previous.epoch() + 1, previous.nextSequence(), "claim-" + previous.epoch()));
        }

        @Override
        public Cursor save(int partition, Cursor cursor, long nextSequence) {
            return cursors.compute(partition, (id, previous) -> {
                if (!cursor.equals(previous)) throw new ConnectException("lost checkpoint");
                return new Cursor(cursor.epoch(), nextSequence, Long.toString(nextSequence));
            });
        }

        long next(int partition) {
            return cursors.get(partition).nextSequence();
        }
    }

    private static NativeEventHub.Event event(long sequence) {
        return new NativeEventHub.Event(sequence, -1, new byte[0]);
    }

    @Test
    void amqpRequiresCheckpointStorageAndDefaultsToTheAzureConsumerGroup() {
        var props = FlowLogSourceTaskTest.config();
        var connector = new FlowLogSourceConnector();
        assertEquals(ExactlyOnceSupport.SUPPORTED, connector.exactlyOnceSupport(props));
        props.put("eventhub.protocol", "amqp");
        props.remove("eventhub.group.id");
        assertEquals(ExactlyOnceSupport.UNSUPPORTED, connector.exactlyOnceSupport(props));
        assertThrows(ConfigException.class, () -> connector.start(props));
        var errors = connector.validate(props).configValues();
        for (String property : List.of("eventhub.checkpoint.endpoint", "eventhub.checkpoint.container")) {
            assertTrue(errors.stream().anyMatch(value -> value.name().equals(property) && !value.errorMessages().isEmpty()));
        }
        props.put("eventhub.checkpoint.endpoint", "https://example.blob.core.windows.net");
        props.put("eventhub.checkpoint.container", "checkpoints");
        assertEquals("$Default", new FlowLogSourceConfig(props).amqpConsumerGroup());
    }

    @Test
    void checkpointsOnlyTheCompletedPrefixAndRefillsCredits() throws Exception {
        Hub hub = new Hub();
        hub.bounds.put(0, new NativeEventHub.Bounds(10, 13, false));
        hub.bounds.put(1, new NativeEventHub.Bounds(30, 30, false));
        hub.events.put(0, List.of(event(10), event(11), event(13)));
        hub.events.put(1, List.of(event(30)));
        Checkpoints checkpoints = new Checkpoints();
        try (FlowLogMetrics metrics = new FlowLogMetrics("amqp-prefix-test", "0-1", now -> 0);
             AmqpNotifications notifications = new AmqpNotifications(hub, checkpoints,
                     List.of(0, 1), 2, false, metrics)) {
            notifications.maintain();
            List<NotificationReceipt> first = notifications.poll(0);
            assertEquals(List.of(10L, 11L, 30L), first.stream().map(NotificationReceipt::sequence).toList());
            first.get(1).complete();
            first.get(2).complete();
            notifications.maintain();
            assertEquals(10, checkpoints.next(0));
            assertEquals(31, checkpoints.next(1));
            assertTrue(notifications.poll(0).isEmpty());

            first.get(0).complete();
            notifications.maintain();
            assertEquals(12, checkpoints.next(0));
            NotificationReceipt last = notifications.poll(0).get(0);
            assertEquals(13, last.sequence());
            last.complete();
            notifications.maintain();
            assertEquals(14, checkpoints.next(0));
        }
    }

    @Test
    void latestKeepsTheFirstCheckpointAcrossRestartAndUsesANewEpoch() throws Exception {
        Hub hub = new Hub();
        hub.bounds.put(0, new NativeEventHub.Bounds(0, 5, false));
        Checkpoints checkpoints = new Checkpoints();
        try (FlowLogMetrics metrics = new FlowLogMetrics("amqp-latest-test", "0", now -> 0)) {
            try (AmqpNotifications first = new AmqpNotifications(hub, checkpoints, List.of(0), 2, true, metrics)) {
                first.maintain();
                assertEquals(6, checkpoints.next(0));
                assertEquals(List.of(new Receive(0, 6, 1)), hub.received);
            }
            hub.bounds.put(0, new NativeEventHub.Bounds(0, 9, false));
            hub.events.put(0, List.of(event(5), event(6), event(7)));
            try (AmqpNotifications restarted = new AmqpNotifications(hub, checkpoints, List.of(0), 2, true, metrics)) {
                restarted.maintain();
                assertEquals(new Receive(0, 6, 2), hub.received.get(1));
                assertEquals(List.of(6L, 7L), restarted.poll(0).stream().map(NotificationReceipt::sequence).toList());
            }
        }
    }

    @Test
    void failsWhenAStoredCheckpointHasExpired() {
        Hub hub = new Hub();
        hub.bounds.put(0, new NativeEventHub.Bounds(10, 20, false));
        Checkpoints checkpoints = new Checkpoints();
        checkpoints.claim(0, 9);
        try (FlowLogMetrics metrics = new FlowLogMetrics("amqp-retention-test", "0", now -> 0);
             AmqpNotifications notifications = new AmqpNotifications(hub, checkpoints,
                     List.of(0), 2, false, metrics)) {
            notifications.maintain();
            assertThrows(ConnectException.class, notifications::checkFailure);
            assertTrue(hub.received.isEmpty());
        }
    }
}
