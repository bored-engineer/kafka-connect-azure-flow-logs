package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.runtime.distributed.DistributedConfig;
import org.apache.kafka.connect.storage.StringConverter;
import org.apache.kafka.connect.util.clusters.EmbeddedConnectCluster;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs the connector in a real Kafka Connect worker and broker, with another topic as the event hub and a local Blob Storage stand-in. */
class EndToEndTest {

    private static final int PARTITIONS = 4;

    private static final String BLOB =
            "flowLogResourceID=/S_RG/NW_FL/y=2026/m=12/d=24/h=21/m=00/macAddress=0022/PT1H.json";

    private static String record(int n) {
        return "{\"time\":\"2026-12-24T21:00:00Z\",\"n\":" + n + ",\"flowRecords\":{\"flows\":[]}}";
    }

    private static List<String> records(int count) {
        List<String> records = new ArrayList<>();
        for (int i = 0; i < count; i++) records.add(record(i));
        return records;
    }

    private static void eventually(String what, BooleanSupplier condition) throws InterruptedException {
        for (int i = 0; i < 600 && !condition.getAsBoolean(); i++) Thread.sleep(50);
        assertTrue(condition.getAsBoolean(), what);
    }

    private static List<String> consume(EmbeddedConnectCluster connect, int count) {
        List<String> values = new ArrayList<>();
        for (ConsumerRecord<byte[], byte[]> r :
                connect.kafka().consume(count, Duration.ofSeconds(30).toMillis(), "flows")) {
            values.add(new String(r.value(), StandardCharsets.UTF_8));
        }
        return values;
    }

    private EmbeddedConnectCluster connect;
    private FakeAzure azure;

    /** Commits records to a blob and publishes the event as Event Grid does, keyed by the blob's URL. */
    private void write(String blob, List<String> records) throws Exception {
        String message = azure.write(blob, records);
        connect.kafka().produce("eventhub", FakeAzure.url(azure.storageHost(), blob), message);
    }

    /** Whether the connector's consumer group has finished all events. */
    private boolean caughtUp() {
        try (Admin admin = connect.kafka().createAdminClient()) {
            Map<TopicPartition, OffsetAndMetadata> group =
                    admin.listConsumerGroupOffsets("flowlog").partitionsToOffsetAndMetadata().get();
            Map<TopicPartition, OffsetSpec> request = new HashMap<>();
            for (int p = 0; p < PARTITIONS; p++) request.put(new TopicPartition("eventhub", p), OffsetSpec.latest());
            for (var end : admin.listOffsets(request).all().get().entrySet()) {
                OffsetAndMetadata done = group.get(end.getKey());
                if ((done == null ? 0 : done.offset()) != end.getValue().offset()) return false;
            }
            return true;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private void stopConnector() throws Exception {
        connect.stopConnector("flowlog");
        connect.assertions().assertConnectorIsStopped("flowlog", "connector should stop");
    }

    private void resumeConnector(int tasks) throws Exception {
        connect.resumeConnector("flowlog");
        connect.assertions().assertConnectorAndExactlyNumTasksAreRunning("flowlog", tasks, "tasks should run");
    }

    /** Starts a cluster and a connector with one task, whose configuration is returned. */
    private Map<String, String> startConnector(String exactlyOnce, Map<String, String> overrides) throws Exception {
        Properties brokerProps = new Properties();
        brokerProps.put("transaction.state.log.replication.factor", "1");
        brokerProps.put("transaction.state.log.min.isr", "1");
        connect = new EmbeddedConnectCluster.Builder()
                .name("flowlog").numWorkers(1).numBrokers(1)
                .workerProps(new HashMap<>(Map.of(
                        WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "500",
                        DistributedConfig.EXACTLY_ONCE_SOURCE_SUPPORT_CONFIG, exactlyOnce)))
                .brokerProps(brokerProps)
                .build();
        azure = new FakeAzure();
        connect.start();
        connect.kafka().createTopic("flows", 1);
        connect.kafka().createTopic("eventhub", PARTITIONS);
        Map<String, String> config = new HashMap<>();
        config.put("connector.class", FlowLogSourceConnector.class.getName());
        config.put("tasks.max", "1");
        config.put("key.converter", StringConverter.class.getName());
        config.put("value.converter", StringConverter.class.getName());
        config.put("topic", "flows");
        config.put("eventhub.namespace", connect.kafka().bootstrapServers());
        config.put("eventhub.name", "eventhub");
        config.put("eventhub.connection.string", "unused");
        config.put("eventhub.consumer.security.protocol", "PLAINTEXT");
        config.put("storage.account.key", Base64.getEncoder().encodeToString("secret".getBytes()));
        config.put("storage.allowed.hosts", azure.storageHost());
        if ("storage-queue".equals(overrides.get("notification.source"))) {
            config.put("queue.endpoint", "http://" + azure.storageHost() + "/acct");
            config.put("queue.name", "notifications");
            config.put("queue.sas.token", "sig=test");
        }
        config.putAll(overrides);
        connect.configureConnector("flowlog", config);
        connect.assertions().assertConnectorAndExactlyNumTasksAreRunning("flowlog", 1, "task should start");
        return config;
    }

    @AfterEach
    void stop() {
        if (connect != null) connect.stop();
        if (azure != null) azure.close();
    }

    @Test
    void queueAcknowledgesOnlyAfterConnectStoresTheBlobOffset() throws Exception {
        startConnector("disabled", Map.of("notification.source", "storage-queue", "tasks.max", "4"));
        String message = azure.write(BLOB, records(2));
        azure.enqueue(message);
        assertEquals(records(2), consume(connect, 2));
        eventually("queue message deleted after Connect persisted the offset", () -> azure.queueDeletes.get() == 1);

        stopConnector();
        azure.enqueue(message);
        resumeConnector(1);
        eventually("redelivered notification deleted", () -> azure.queueDeletes.get() == 2);
        assertEquals(2, connect.kafka().consumeAll(1_000, "flows").count());
    }

    @Test
    void checkpointsLatestPartitionsBeforeReadingNewEvents() throws Exception {
        startConnector("enabled", Map.of("eventhub.auto.offset.reset", "latest"));
        eventually("initial Event Hubs offsets stored", () -> {
            try (Admin admin = connect.kafka().createAdminClient()) {
                Map<TopicPartition, OffsetAndMetadata> offsets =
                        admin.listConsumerGroupOffsets("flowlog").partitionsToOffsetAndMetadata().get();
                return offsets.size() == PARTITIONS && offsets.values().stream().allMatch(offset -> offset.offset() == 0);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        write(BLOB, records(1));
        assertEquals(records(1), consume(connect, 1));
    }

    @Test
    void writesRawRecordsWithoutASchemaAsJson() throws Exception {
        startConnector("disabled", Map.of(
                "value.converter", JsonConverter.class.getName(), "value.converter.schemas.enable", "false"));
        List<String> records = List.of(OcsfFlowsTest.vnetRecord(0, 3), OcsfFlowsTest.vnetRecord(3, 2));
        write(BLOB, records);
        ObjectMapper mapper = new ObjectMapper();
        List<String> values = consume(connect, 2);
        for (int i = 0; i < 2; i++) {
            assertEquals(mapper.readTree(records.get(i)), OcsfFlowsTest.withoutNulls(mapper.readTree(values.get(i))));
        }
    }

    /** With more flows in a record than a task emits at once, and a restart in between. */
    @Test
    void writesOcsfEventsWithTheirSchema() throws Exception {
        startConnector("enabled", Map.of(
                "output.format", "ocsf", "value.converter", JsonConverter.class.getName()));
        int count = FlowLogSourceTask.MAX_EVENTS_PER_POLL + 1_000;
        write(BLOB, List.of(OcsfFlowsTest.vnetRecord(0, count)));
        eventually("events finished", this::caughtUp);
        stopConnector();
        write(BLOB, List.of(OcsfFlowsTest.vnetRecord(0, count), OcsfFlowsTest.vnetRecord(count, 10)));
        resumeConnector(1);
        eventually("events finished", this::caughtUp);

        JsonConverter converter = new JsonConverter();
        converter.configure(Map.of(), false);
        List<Integer> ports = new ArrayList<>();
        for (ConsumerRecord<byte[], byte[]> r : connect.kafka().consumeAll(10_000, "flows")) {
            Struct event = (Struct) converter.toConnectData("flows", r.value()).value();
            assertEquals(OcsfSchema.NETWORK_ACTIVITY.name(), event.schema().name());
            ports.add(event.getStruct("src_endpoint").getInt32("port"));
        }
        assertEquals(IntStream.range(0, count + 10).boxed().toList(), ports);
    }

    @ParameterizedTest
    @ValueSource(strings = {"disabled", "enabled"})
    void streamsNewBlocksWithoutLossOrDuplicates(String exactlyOnce) throws Exception {
        Map<String, String> config = startConnector(exactlyOnce, Map.of());

        write(BLOB, records(2));
        assertEquals(records(2), consume(connect, 2));

        // The next minute only the new block is downloaded.
        write(BLOB, records(3));
        assertEquals(records(3), consume(connect, 3));
        long consumed = "{\"records\":[".length() + String.join(",", records(2)).length();
        assertTrue(azure.ranges.get(azure.ranges.size() - 1).startsWith("bytes=" + consumed + "-"),
                azure.ranges.toString());
        eventually("events finished", this::caughtUp);

        // Written while the connector is down; picked up from the committed offsets after a restart.
        stopConnector();
        write(BLOB, records(5));
        resumeConnector(1);
        assertEquals(records(5), consume(connect, 5));

        // Many interfaces, spread over several tasks, with the number of tasks changing in between.
        int interfaces = 16;
        int expected = 5;
        for (int[] step : new int[][] {{2, 1}, {1, 2}, {8, 3}}) {
            stopConnector();
            config.put("tasks.max", String.valueOf(step[0]));
            connect.configureConnector("flowlog", config);
            for (int i = 0; i < interfaces; i++) {
                write(BLOB.replace("0022", String.format("00FF%X", i)), records(step[1]));
            }
            resumeConnector(Math.min(step[0], PARTITIONS));
            eventually("events finished", this::caughtUp);
            expected += interfaces;
            assertEquals(expected, connect.kafka().consumeAll(10_000, "flows").count(),
                    "each record exactly once with tasks.max=" + step[0]);
        }
    }
}
