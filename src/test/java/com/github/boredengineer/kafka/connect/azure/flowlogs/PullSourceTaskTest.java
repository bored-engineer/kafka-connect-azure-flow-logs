package com.github.boredengineer.kafka.connect.azure.flowlogs;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

class PullSourceTaskTest {
    private static final BlobRef BLOB = FlowLogSourceTaskTest.BLOB;
    private static final BlobRef OTHER = BlobRef.parse(BLOB.url().replace("0022", "0033"));
    private final FakeBlobStore store = new FakeBlobStore();
    private final FakeTransport transport = new FakeTransport();
    private final Map<Map<String, ?>, Map<String, Object>> committed = new ConcurrentHashMap<>();
    private final AtomicInteger offsetReads = new AtomicInteger();
    private FlowLogSourceTask task;

    private static class FakeTransport implements PullTransport {
        final ConcurrentLinkedQueue<Lease> messages = new ConcurrentLinkedQueue<>();
        final List<String> acknowledged = new CopyOnWriteArrayList<>();
        final List<String> renewed = new CopyOnWriteArrayList<>();

        @Override
        public List<Lease> receive(int limit) {
            List<Lease> batch = new ArrayList<>();
            while (batch.size() < limit) {
                Lease lease = messages.poll();
                if (lease == null) break;
                batch.add(lease);
            }
            return batch;
        }

        @Override
        public boolean acknowledge(Lease lease) {
            acknowledged.add(lease.token());
            return true;
        }

        @Override
        public Lease renew(Lease lease) {
            renewed.add(lease.token());
            return new Lease(lease.id(), lease.token() + "-renewed", lease.payload(), lease.timestamp(),
                    lease.expiresAt() + 60_000);
        }
    }

    private static Map<String, String> config(String source) {
        Map<String, String> props = new HashMap<>(Map.of("topic", "flows", "notification.source", source));
        if (source.equals("storage-queue")) {
            props.put("queue.endpoint", "https://example.queue.core.windows.net");
            props.put("queue.name", "notifications");
        } else {
            props.put("eventgrid.endpoint", "https://example.eastus-1.eventgrid.azure.net");
            props.put("eventgrid.topic", "blob-events");
            props.put("eventgrid.subscription", "connect");
        }
        return props;
    }

    private void start(String source) {
        Map<String, String> props = config(source);
        initialize(props);
        task.start(new FlowLogSourceConfig(props), transport, store);
    }

    private void initialize(Map<String, String> props) {
        if (task != null) task.stop();
        task = new FlowLogSourceTask();
        task.initialize(new SourceTaskContext() {
            @Override
            public Map<String, String> configs() {
                return props;
            }

            @Override
            public OffsetStorageReader offsetStorageReader() {
                return new OffsetStorageReader() {
                    @Override
                    public <T> Map<String, Object> offset(Map<String, T> partition) {
                        return committed.get(partition);
                    }

                    @Override
                    public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
                        Map<Map<String, T>, Map<String, Object>> offsets = new HashMap<>();
                        partitions.forEach(partition -> offsets.put(partition, committed.get(partition)));
                        offsetReads.incrementAndGet();
                        return offsets;
                    }
                };
            }
        });
    }

    @AfterEach
    void stop() {
        if (task != null) task.stop();
    }

    private void event(String token, BlobRef... blobs) {
        long now = System.currentTimeMillis();
        transport.messages.add(new PullTransport.Lease("notification", token, notification(blobs), now, now + 60_000));
    }

    private static byte[] notification(BlobRef... blobs) {
        List<String> notifications = new ArrayList<>();
        for (BlobRef blob : blobs) {
            notifications.add("""
                    {"specversion":"1.0","type":"Microsoft.Storage.BlobCreated","data":{"url":"%s"}}
                    """.formatted(blob.url()));
        }
        return ("[" + String.join(",", notifications) + "]").getBytes(StandardCharsets.UTF_8);
    }

    private List<SourceRecord> pollUntil(BooleanSupplier stop) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        List<SourceRecord> records = new ArrayList<>();
        while (!stop.getAsBoolean() && System.nanoTime() < deadline) {
            List<SourceRecord> batch = task.poll();
            if (batch != null) records.addAll(batch);
            if (!records.isEmpty()) break;
        }
        assertTrue(!records.isEmpty() || stop.getAsBoolean(), "timed out waiting for notification source");
        return records;
    }

    private SourceRecord readOne() throws Exception {
        List<SourceRecord> result = pollUntil(() -> false);
        assertEquals(1, result.size());
        return result.get(0);
    }

    @Test
    void amqpCheckpointWaitsForDurableConnectOffset() throws Exception {
        Map<String, String> props = FlowLogSourceTaskTest.config();
        props.put("eventhub.protocol", "amqp");
        props.put("eventhub.checkpoint.endpoint", "https://example.blob.core.windows.net");
        props.put("eventhub.checkpoint.container", "checkpoints");
        initialize(props);
        AmqpNotificationsTest.Hub hub = new AmqpNotificationsTest.Hub();
        hub.bounds.put(3, new NativeEventHub.Bounds(0, 0, false));
        hub.events.put(3, List.of(new NativeEventHub.Event(0, System.currentTimeMillis(), notification(BLOB))));
        AmqpNotificationsTest.Checkpoints checkpoints = new AmqpNotificationsTest.Checkpoints();
        store.commitRecords(BLOB, List.of("{\"n\":1}"));
        task.start(new FlowLogSourceConfig(props), hub, checkpoints, store);

        SourceRecord record = readOne();
        task.commitRecord(record, null);
        int reads = offsetReads.get();
        pollUntil(() -> offsetReads.get() > reads);
        assertEquals(0, checkpoints.next(3));

        committed.put(record.sourcePartition(), new HashMap<>(record.sourceOffset()));
        pollUntil(() -> checkpoints.next(3) == 1);
        assertEquals(1, checkpoints.next(3));
    }

    @ParameterizedTest
    @ValueSource(strings = {"storage-queue", "eventgrid"})
    void onlySettlesAfterAllBlobsAreDurablyCheckpointed(String source) throws Exception {
        start(source);
        store.commitRecords(BLOB, List.of("{\"n\":1}"));
        store.commitRecords(OTHER, List.of("{\"n\":2}"));
        event("first", BLOB, OTHER);

        List<SourceRecord> outputs = new ArrayList<>(pollUntil(() -> false));
        while (outputs.size() < 2) outputs.addAll(pollUntil(() -> false));
        for (SourceRecord record : outputs) task.commitRecord(record, null);
        SourceRecord first = outputs.get(0);
        committed.put(first.sourcePartition(), new HashMap<>(first.sourceOffset()));
        int reads = offsetReads.get();
        assertTrue(pollUntil(() -> offsetReads.get() > reads).isEmpty());
        assertTrue(transport.acknowledged.isEmpty());

        SourceRecord second = outputs.get(1);
        committed.put(second.sourcePartition(), new HashMap<>(second.sourceOffset()));
        assertTrue(pollUntil(() -> !transport.acknowledged.isEmpty()).isEmpty());
        assertEquals(List.of("first"), transport.acknowledged);
    }

    @Test
    void redeliveryAfterCheckpointDoesNotReplayAlreadyPublishedRecords() throws Exception {
        start("storage-queue");
        store.commitRecords(BLOB, List.of("{\"n\":1}"));
        event("first", BLOB);
        SourceRecord output = readOne();
        task.commitRecord(output, null);
        committed.put(output.sourcePartition(), new HashMap<>(output.sourceOffset()));

        start("storage-queue");
        event("redelivered", BLOB);
        assertTrue(pollUntil(() -> !transport.acknowledged.isEmpty()).isEmpty());
        assertEquals(List.of("redelivered"), transport.acknowledged);
    }

    @Test
    void redeliveryBeforeCheckpointReplaysUncheckpointedRecords() throws Exception {
        start("eventgrid");
        store.commitRecords(BLOB, List.of("{\"n\":1}"));
        event("first", BLOB);
        task.commitRecord(readOne(), null);

        start("eventgrid");
        event("redelivered", BLOB);
        SourceRecord replay = readOne();
        assertEquals("{\"n\":1}", replay.value().toString());
        task.commitRecord(replay, null);
        committed.put(replay.sourcePartition(), new HashMap<>(replay.sourceOffset()));
        assertTrue(pollUntil(() -> !transport.acknowledged.isEmpty()).isEmpty());
        assertEquals(List.of("redelivered"), transport.acknowledged);
    }

    @Test
    void renewsWhileWaitingAndAcknowledgesWithTheLatestReceipt() throws Exception {
        AtomicLong clock = new AtomicLong(100_000);
        transport.messages.add(new PullTransport.Lease("id", "original", new byte[0], clock.get(), 160_000));
        try (FlowLogMetrics metrics = new FlowLogMetrics("renewal-test", "test", now -> 0);
             PullNotifications notifications = new PullNotifications(transport, 1, metrics, clock::get)) {
            notifications.allowReceive(true);
            notifications.maintain();
            PullNotifications.Delivery delivery = notifications.poll(0).get(0);
            clock.set(131_000);
            notifications.maintain();
            assertEquals(List.of("original"), transport.renewed);
            assertTrue(transport.acknowledged.isEmpty());
            delivery.complete();
            notifications.maintain();
            assertEquals(List.of("original-renewed"), transport.acknowledged);
            assertTrue(delivery.finished());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"storage-queue", "eventgrid"})
    void pullModesNeedNoEventHubAndProvideOneTask(String source) {
        FlowLogSourceConnector connector = new FlowLogSourceConnector();
        Map<String, String> props = config(source);
        connector.start(props);
        assertEquals(1, connector.taskConfigs(8).size());
        assertEquals(ExactlyOnceSupport.UNSUPPORTED, connector.exactlyOnceSupport(props));
        String key = source.equals("eventgrid") ? "eventgrid.subscription" : "queue.name";
        props.remove(key);
        assertThrows(ConfigException.class, () -> new FlowLogSourceConfig(props));
        assertTrue(connector.validate(props).configValues().stream()
                .anyMatch(value -> value.name().equals(key) && !value.errorMessages().isEmpty()));
    }
}
