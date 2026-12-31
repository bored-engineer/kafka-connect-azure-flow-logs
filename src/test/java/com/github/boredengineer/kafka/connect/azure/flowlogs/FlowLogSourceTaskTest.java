package com.github.boredengineer.kafka.connect.azure.flowlogs;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.management.ObjectName;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FlowLogSourceTaskTest {

    private static final TopicPartition PARTITION = new TopicPartition("hub", 3);

    static final String BASE = "https://acct.blob.core.windows.net/insights-logs-flowlogflowevent/";
    static final String PATH = "flowLogResourceID=/S_RG/NW_FL/y=2026/m=12/d=24/h=21/m=00/macAddress=0022/PT1H.json";
    static final String URL = BASE + PATH;
    static final BlobRef BLOB = BlobRef.parse(URL);

    private final FakeBlobStore store = new FakeBlobStore();
    private final Map<Map<String, ?>, Map<String, Object>> committed = new HashMap<>();
    private MockConsumer<byte[], byte[]> eventHub;
    private boolean failCommits;
    private long nextOffset;
    private FlowLogSourceTask task;

    static Map<String, String> config(String... overrides) {
        Map<String, String> props = new HashMap<>(Map.of(
                "topic", "flows",
                "eventhub.namespace", "ns.servicebus.windows.net",
                "eventhub.name", "hub",
                "eventhub.group.id", "group",
                "task.eventhub.partitions", "3"));
        for (int i = 0; i < overrides.length; i += 2) props.put(overrides[i], overrides[i + 1]);
        return props;
    }

    @BeforeEach
    void start() {
        start(config());
    }

    private void start(Map<String, String> props) {
        nextOffset = 0;
        eventHub = new MockConsumer<>(OffsetResetStrategy.EARLIEST) {
            @Override
            public void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout) {
                if (failCommits) throw new TimeoutException("commit failed");
                super.commitSync(offsets, timeout);
            }
        };
        eventHub.updateBeginningOffsets(Map.of(PARTITION, 0L));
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
                        Map<Map<String, T>, Map<String, Object>> result = new HashMap<>();
                        for (Map<String, T> partition : partitions) result.put(partition, committed.get(partition));
                        return result;
                    }
                };
            }
        });
        task.start(new FlowLogSourceConfig(props), eventHub, store);
    }

    @AfterEach
    void stop() {
        task.stop();
    }

    private void restart(String... overrides) {
        task.stop();
        start(config(overrides));
    }

    private static String record(int n) {
        return "{\"time\":\"2026-12-24T21:0" + n + ":00.5Z\",\"n\":" + n + "}";
    }

    private void event(String url, long length) {
        message("[{\"specversion\":\"1.0\",\"type\":\"Microsoft.Storage.BlobCreated\",\"data\":"
                + "{\"api\":\"PutBlockList\",\"url\":\"" + url + "\",\"contentLength\":" + length + "}}]");
    }

    private void message(String value) {
        message(value, ConsumerRecord.NO_TIMESTAMP);
    }

    private void message(String value, long timestamp) {
        byte[] data = value.getBytes(StandardCharsets.UTF_8);
        eventHub.addRecord(new ConsumerRecord<>("hub", 3, nextOffset++, timestamp, TimestampType.CREATE_TIME,
                -1, data.length, null, data, new RecordHeaders(), Optional.empty()));
    }

    private static long metric(String name) throws Exception {
        ObjectName bean = new ObjectName(FlowLogMetrics.DOMAIN + ":type=source-task-metrics,connector=hub,partitions=3");
        return (Long) ManagementFactory.getPlatformMBeanServer().getAttribute(bean, name);
    }

    /** How many messages the task considers finished. */
    private long finished() {
        task.commit(true);
        OffsetAndMetadata offset = eventHub.committed(Set.of(PARTITION)).get(PARTITION);
        return offset == null ? 0 : offset.offset();
    }

    /** Polls until an event batch was handled. */
    private List<SourceRecord> poll() throws InterruptedException {
        List<SourceRecord> records = task.poll();
        return records == null ? List.of() : records;
    }

    private void deliver(List<SourceRecord> records) {
        for (SourceRecord record : records) {
            committed.put(record.sourcePartition(), new HashMap<>(record.sourceOffset()));
            task.commitRecord(record, null);
        }
    }

    /** What StringConverter would write. */
    private static List<Object> values(List<SourceRecord> records) {
        return new ArrayList<>(records.stream().map(r -> r.value().toString()).toList());
    }

    @Test
    void emitsOneRecordPerFlowLogRecord() throws Exception {
        event(URL, store.commitRecords(BLOB, List.of(record(1), record(2))));
        List<SourceRecord> records = poll();
        assertEquals(List.of(record(1), record(2)), values(records));

        SourceRecord first = records.get(0);
        assertEquals("flows", first.topic());
        assertEquals("flowLogResourceID=/S_RG/NW_FL/macAddress=0022/PT1H.json", first.key());
        assertEquals(Instant.parse("2026-12-24T21:01:00.5Z").toEpochMilli(), first.timestamp());
        assertEquals("acct", first.headers().lastWithName(FlowLogSourceTask.HEADER_ACCOUNT).value());
        assertEquals(PATH, first.headers().lastWithName(FlowLogSourceTask.HEADER_BLOB).value());
        assertEquals(12L, first.headers().lastWithName(FlowLogSourceTask.HEADER_OFFSET).value());

        event(URL, store.commitRecords(BLOB, List.of(record(1), record(2), record(3))));
        assertEquals(List.of(record(3)), values(poll()));
    }

    @Test
    void finishesEventsOnlyOnceEverythingWasDelivered() throws Exception {
        long length = store.commitRecords(BLOB, List.of(record(1), record(2)));
        event(URL, length);
        List<SourceRecord> records = poll();
        // A duplicate event while the records are still in flight must not be finished early either.
        event(URL, length);
        assertEquals(List.of(), poll());
        deliver(records.subList(0, 1));
        assertEquals(0, finished());
        deliver(records.subList(1, 2));
        assertEquals(2, finished());
    }

    @Test
    void neverCommitsPastAnUnfinishedEvent() throws Exception {
        BlobRef other = BlobRef.parse(URL.replace("0022", "0033"));
        message("not json");
        event(URL, store.commitRecords(BLOB, List.of(record(1))));
        List<SourceRecord> first = poll();
        event(other.url(), store.commitRecords(other, List.of(record(2))));
        List<SourceRecord> second = poll();
        deliver(second);
        assertEquals(1, finished());
        deliver(first);
        assertEquals(3, finished());
    }

    @Test
    void resumesFromTheCommittedOffsetAfterACrash() throws Exception {
        long length = store.commitRecords(BLOB, List.of(record(1), record(2), record(3)));
        event(URL, length);
        deliver(poll().subList(0, 1));
        restart();
        event(URL, length);
        assertEquals(List.of(record(2), record(3)), values(poll()));
    }

    @Test
    void toleratesLateAndCoalescedEvents() throws Exception {
        long first = store.commitRecords(BLOB, List.of(record(1)));
        long second = store.commitRecords(BLOB, List.of(record(1), record(2)));
        event(URL, second);
        deliver(poll());
        event(URL, first);
        assertEquals(List.of(), poll());
        assertEquals(2, finished());
    }

    @Test
    void readsSameLengthReplacement() throws Exception {
        long first = store.commitRecords(BLOB, List.of(record(1)));
        event(URL, first);
        deliver(poll());
        restart();
        long second = store.commitRecords(BLOB, List.of(record(2)));
        assertEquals(first, second);
        event(URL, second);
        assertEquals(List.of(record(2)), values(poll()));
    }

    @Test
    void readsResizedBlockWhenBlobGrowsWithReusedBlockIdsAfterRestart() throws Exception {
        event(URL, store.commitRecords(BLOB, List.of(record(1))));
        deliver(poll());
        restart();
        String replacement = record(2).replace("\"n\":2", "\"n\":22");
        event(URL, store.replaceWithSameBlockIds(BLOB, "{\"records\":[", replacement, "," + record(3), "]}"));
        assertEquals(List.of(replacement, record(3)), values(poll()));
    }

    @Test
    void identicalRecommitDoesNotReplayAfterRestart() throws Exception {
        long length = store.commitRecords(BLOB, List.of(record(1)));
        event(URL, length);
        deliver(poll());
        restart();
        assertEquals(length, store.commitRecords(BLOB, List.of(record(1))));
        event(URL, length);
        assertEquals(List.of(), poll());
        assertEquals(1, finished());
    }

    @Test
    void leavesOversizedRecordEventUncommitted() throws Exception {
        restart("read.max.bytes", "1024");
        event(URL, store.commitRecords(BLOB, List.of(record(1), "{\"data\":\"" + "x".repeat(2048) + "\"}")));
        deliver(poll());
        assertTrue(assertThrows(ConnectException.class, this::poll).getMessage().contains("read.max.bytes=1024"));
        assertEquals(0, finished());
    }

    @Test
    void readsLargeBacklogBeforeFinishingTheEvent() throws Exception {
        restart("read.max.bytes", "1024");
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 40; i++) expected.add("{\"n\":" + i + ",\"pad\":\"" + "x".repeat(100) + "\"}");
        event(URL, store.commitRecords(BLOB, expected));
        List<Object> actual = new ArrayList<>();
        while (actual.size() < expected.size()) {
            assertEquals(0, finished());
            List<SourceRecord> records = poll();
            assertFalse(records.isEmpty());
            deliver(records);
            actual.addAll(values(records));
        }
        assertEquals(expected, actual);
        poll();
        assertEquals(1, finished());
    }

    @Test
    void ignoresUnrelatedEvents() throws Exception {
        event("https://acct.blob.core.windows.net/other/PT1H.json", 10);
        event("https://acct.blob.core.windows.net.evil.example/insights-logs-flowlogflowevent/x", 10);
        event(BASE.replace("https", "http") + "x", 10);
        event("https://a.blob.core.windows.net@evil.example/insights-logs-flowlogflowevent/x", 10);
        event("::", 10);
        message("[]");
        message("not json");
        assertEquals(List.of(), poll());
        assertEquals(7, finished());
    }

    @Test
    void skipsBlobsThatCanNeverBeRead() throws Exception {
        event(URL, 10);
        assertEquals(List.of(), poll());
        event(URL, store.commit(BLOB, "not a flow log"));
        assertEquals(List.of(), poll());
        assertEquals(2, finished());
        assertEquals(2, metric("skipped-blobs-total"));
    }

    @Test
    void retriesWhenStorageIsDown() throws Exception {
        restart("read.retry.ms", "100");
        event(URL, store.commitRecords(BLOB, List.of(record(1))));
        store.failure = new IllegalStateException("storage is down");
        assertEquals(List.of(), poll());
        assertEquals(0, finished());
        assertEquals(1, metric("blob-read-retries-total"));
        store.failure = null;
        Thread.sleep(150);
        assertEquals(List.of(record(1)), values(poll()));
    }

    @Test
    void failsWhenEventHubsRefusesAccess() {
        eventHub.setPollException(new SaslAuthenticationException("denied"));
        assertThrows(ConnectException.class, () -> task.poll());
    }

    @Test
    void reportsEventAgeAndCommitFailures() throws Exception {
        store.commitRecords(BLOB, List.of(record(1)));
        message("{\"eventType\":\"Microsoft.Storage.BlobCreated\",\"data\":{\"url\":\"" + URL + "\"}}",
                System.currentTimeMillis() - 3_000);
        assertEquals(0, metric("oldest-unfinished-event-age-ms"));
        List<SourceRecord> records = poll();
        assertTrue(metric("oldest-unfinished-event-age-ms") >= 3_000);
        deliver(records);
        assertEquals(0, metric("oldest-unfinished-event-age-ms"));
        failCommits = true;
        assertEquals(0, finished());
        assertEquals(1, metric("eventhub-commit-failures-total"));
        failCommits = false;
        assertEquals(1, finished());
    }

    @Test
    void failsWithoutCommittingMalformedEventMessages() throws Exception {
        restart("malformed.data.policy", "fail");
        message("not JSON");
        assertThrows(ConnectException.class, this::poll);
        assertEquals(0, finished());
        assertEquals(1, metric("malformed-event-messages-total"));
    }

    @Test
    void rejectsTrailingContentInStrictEventMessages() throws Exception {
        restart("malformed.data.policy", "fail");
        message("[] trailing");
        assertThrows(ConnectException.class, this::poll);
        assertEquals(0, finished());
    }

    @Test
    void latestCommitsTheInitialOffsetBeforeProcessingAndResumesFromIt() throws Exception {
        restart("eventhub.auto.offset.reset", "latest", "malformed.data.policy", "fail");
        eventHub.updateEndOffsets(Map.of(PARTITION, 0L));
        failCommits = true;
        assertThrows(RetriableException.class, this::poll);
        failCommits = false;
        assertEquals(List.of(), poll());
        OffsetAndMetadata checkpoint = eventHub.committed(Set.of(PARTITION)).get(PARTITION);
        assertEquals(new OffsetAndMetadata(0), checkpoint);
        message("not JSON");
        assertThrows(ConnectException.class, this::poll);

        restart("eventhub.auto.offset.reset", "latest", "malformed.data.policy", "fail");
        eventHub.updateEndOffsets(Map.of(PARTITION, 1L));
        eventHub.commitSync(Map.of(PARTITION, checkpoint));
        message("not JSON");
        assertThrows(ConnectException.class, this::poll);
        assertEquals(0, finished());
    }

    @Test
    void failsWithoutCommittingATruncatedBlob() throws Exception {
        restart("malformed.data.policy", "fail");
        event(URL, store.commit(BLOB, "{\"records\":[", record(1)));
        assertThrows(ConnectException.class, this::poll);
        assertEquals(0, finished());
        assertEquals(0, metric("skipped-blobs-total"));
    }

    @Test
    void failModeValidatesSeparatorsAndTheCompleteFooter() throws Exception {
        for (String invalid : List.of(record(1) + ",," + record(2) + "]}",
                record(1) + "]", record(1) + "]}{}")) {
            restart("malformed.data.policy", "fail");
            event(URL, store.commit(BLOB, "{\"records\":[", invalid));
            assertThrows(ConnectException.class, this::poll);
            assertEquals(0, finished());
        }
    }

    @Test
    void pausesFetchingWhileThePendingBlobLimitIsReached() throws Exception {
        restart("read.max.pending.blobs", "1", "read.retry.ms", "100");
        BlobRef other = BlobRef.parse(URL.replace("0022", "0033"));
        long firstLength = store.commitRecords(BLOB, List.of(record(1)));
        long secondLength = store.commitRecords(other, List.of(record(2)));
        store.failure = new IllegalStateException("storage is down");
        event(URL, firstLength);
        assertEquals(List.of(), poll());
        event(other.url(), secondLength);
        store.failure = null;
        List<SourceRecord> first = poll();
        if (first.isEmpty()) first = poll();
        assertEquals(List.of(record(1)), values(first));
        assertEquals(1, eventHub.position(PARTITION));
        deliver(first);
        assertEquals(List.of(record(2)), values(poll()));
    }

    @Test
    void returnsFromPollWhileStorageIsBlockedAndKeepsTheReadPending() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        store.beforeRead = () -> {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
        event(URL, store.commitRecords(BLOB, List.of(record(1))));
        try {
            assertEquals(List.of(), assertTimeoutPreemptively(Duration.ofSeconds(2), this::poll));
            assertTrue(entered.await(1, TimeUnit.SECONDS));
            assertEquals(0, finished());
        } finally {
            release.countDown();
        }
        List<SourceRecord> records = poll();
        if (records.isEmpty()) records = poll();
        assertEquals(List.of(record(1)), values(records));
        deliver(records);
        assertEquals(1, finished());
        assertEquals(1, store.reads);
    }

    @Test
    void failsWithoutCommittingAnInvalidRawRecord() throws Exception {
        restart("malformed.data.policy", "fail");
        event(URL, store.commitRecords(BLOB, List.of("{\"time\":oops}")));
        assertThrows(ConnectException.class, this::poll);
        assertEquals(0, finished());
        assertEquals(1, metric("malformed-records-total"));
    }

    @Test
    void failsWithoutCommittingAMalformedOcsfTuple() throws Exception {
        restart("output.format", "ocsf", "malformed.data.policy", "fail");
        String bad = ocsfRecord(1, 1).replace("1663146003001", "oops");
        event(URL, store.commitRecords(BLOB, List.of(bad)));
        assertThrows(ConnectException.class, this::poll);
        assertEquals(0, finished());
        assertEquals(0, metric("skipped-tuples-total"));
    }

    @Test
    void failsWithoutCommittingNonArrayOcsfTuples() throws Exception {
        restart("output.format", "ocsf", "malformed.data.policy", "fail");
        String record = ocsfRecord(1, 1).replace("\"flowTuples\":[", "\"flowTuples\":")
                .replace("0,0,0,0\"]", "0,0,0,0\"");
        event(URL, store.commitRecords(BLOB, List.of(record)));
        assertThrows(ConnectException.class, this::poll);
        assertEquals(0, finished());
        assertEquals(1, metric("malformed-records-total"));
    }

    @Test
    void skipsNegativeOcsfTupleTimestamp() throws Exception {
        restart("output.format", "ocsf");
        String bad = ocsfRecord(1, 1).replace("1663146003001", "-2");
        event(URL, store.commitRecords(BLOB, List.of(bad, ocsfRecord(2, 1))));
        assertEquals(range(2, 3), flows(poll()));
        assertEquals(1, metric("skipped-tuples-total"));
    }

    @Test
    void rawTimestampOverflowUsesTheMalformedDataPolicy() throws Exception {
        String invalid = record(1).replace("2026-12-24T21:01:00.5Z", "+999999999-12-31T23:59:59Z");
        event(URL, store.commitRecords(BLOB, List.of(invalid, record(2))));
        List<SourceRecord> records = poll();
        assertEquals(List.of(invalid, record(2)), values(records));
        assertNull(records.get(0).timestamp());
        assertEquals(1, metric("malformed-records-total"));

        restart("malformed.data.policy", "fail");
        event(URL, store.commitRecords(BLOB, List.of(invalid, record(2))));
        assertThrows(ConnectException.class, this::poll);
        assertEquals(0, finished());
    }

    private static String ocsfRecord(int first, int count) {
        List<String> tuples = new ArrayList<>();
        for (int i = first; i < first + count; i++) {
            tuples.add("\"" + (1663146003000L + i) + ",10.0.0.6,192.0.2.180,23956,443,6,O,B,NX,0,0,0,0\"");
        }
        return "{\"time\":\"2022-09-14T09:00:52Z\",\"flowRecords\":{\"flows\":[{\"flowGroups\":[{\"rule\":\"r\","
                + "\"flowTuples\":[" + String.join(",", tuples) + "]}]}]}}";
    }

    /** Which flows the events are for, by the numbers given to {@link #ocsfRecord}. */
    private static List<Integer> flows(List<SourceRecord> records) {
        return new ArrayList<>(records.stream()
                .map(r -> (int) (((Struct) r.value()).getInt64("time") - 1663146003000L)).toList());
    }

    private static List<Integer> range(int from, int to) {
        return IntStream.range(from, to).boxed().toList();
    }

    @Test
    void emitsOneOcsfEventPerFlow() throws Exception {
        restart("output.format", "ocsf");
        String first = ocsfRecord(0, 3);
        event(URL, store.commitRecords(BLOB, List.of(first, ocsfRecord(3, 0), ocsfRecord(3, 2))));
        List<SourceRecord> records = poll();
        assertEquals(range(0, 5), flows(records));
        assertEquals("flowLogResourceID=/S_RG/NW_FL/macAddress=0022/PT1H.json", records.get(1).key());
        assertEquals(1663146003001L, records.get(1).timestamp());
        assertEquals(12L, records.get(1).headers().lastWithName(FlowLogSourceTask.HEADER_OFFSET).value());
        assertEquals(5, records.stream()
                .map(r -> ((Struct) r.value()).getStruct("metadata").getString("uid")).distinct().count());

        deliver(records.subList(0, 4));
        assertEquals(0, finished());
        deliver(records.subList(4, 5));
        assertEquals(1, finished());
    }

    @Test
    void resumesAfterAnyOcsfEvent() throws Exception {
        long length = store.commitRecords(BLOB, List.of(ocsfRecord(0, 3), ocsfRecord(3, 3)));
        List<String> uids = null;
        for (int delivered = 0; delivered <= 6; delivered++) {
            committed.clear();
            restart("output.format", "ocsf");
            event(URL, length);
            List<SourceRecord> all = poll();
            if (uids == null) uids = uids(all);
            deliver(all.subList(0, delivered));
            restart("output.format", "ocsf");
            event(URL, length);
            List<SourceRecord> rest = poll();
            assertEquals(range(delivered, 6), flows(rest));
            assertEquals(uids.subList(delivered, 6), uids(rest), "the same uid when read again");
            deliver(rest);
            assertEquals(1, finished());
        }
    }

    private static List<String> uids(List<SourceRecord> records) {
        return records.stream().map(r -> ((Struct) r.value()).getStruct("metadata").getString("uid")).toList();
    }

    @Test
    void startsOverWhenTheBlobWasReplacedPartwayThroughARecord() throws Exception {
        restart("output.format", "ocsf");
        event(URL, store.commitRecords(BLOB, List.of(ocsfRecord(0, 1), ocsfRecord(1, 3))));
        deliver(poll().subList(0, 2));
        restart("output.format", "ocsf");
        event(URL, store.commitRecords(BLOB, List.of(ocsfRecord(5, 4))));
        assertEquals(range(5, 9), flows(poll()));
    }

    @Test
    void readsReplacementOfPartiallyEmittedFirstRecord() throws Exception {
        restart("output.format", "ocsf");
        event(URL, store.commitRecords(BLOB, List.of(ocsfRecord(0, 3))));
        deliver(poll().subList(0, 1));
        restart("output.format", "ocsf");
        event(URL, store.commitRecords(BLOB, List.of(ocsfRecord(5, 4))));
        assertEquals(range(5, 9), flows(poll()));
    }

    @Test
    void replacementOcsfFlowsHaveDifferentIdsAtTheSamePosition() throws Exception {
        restart("output.format", "ocsf");
        event(URL, store.commitRecords(BLOB, List.of(ocsfRecord(0, 1))));
        List<SourceRecord> first = poll();
        deliver(first);
        event(URL, store.commitRecords(BLOB, List.of(ocsfRecord(1, 1))));
        List<SourceRecord> replacement = poll();
        assertEquals(range(1, 2), flows(replacement));
        assertFalse(uids(first).equals(uids(replacement)));
    }

    @Test
    void unchangedOcsfSiblingKeepsItsIdAfterAReplacement() throws Exception {
        restart("output.format", "ocsf");
        String original = ocsfRecord(10, 2);
        event(URL, store.commitRecords(BLOB, List.of(original)));
        List<SourceRecord> first = poll();
        deliver(first);
        String replacement = original.replace("1663146003010", "1663146003012");
        event(URL, store.commitRecords(BLOB, List.of(replacement)));
        List<SourceRecord> second = poll();
        assertEquals(List.of(12, 11), flows(second));
        assertFalse(uids(first).get(0).equals(uids(second).get(0)));
        assertEquals(uids(first).get(1), uids(second).get(1));
    }

    @Test
    void replaysAnUnverifiableLegacyPartialOffset() throws Exception {
        restart("output.format", "ocsf");
        long length = store.commitRecords(BLOB, List.of(ocsfRecord(0, 3)));
        event(URL, length);
        deliver(poll().subList(0, 1));
        BlobPosition offset = BlobPosition.fromOffset(committed.get(BLOB.sourcePartition()));
        BlobPosition legacy = new BlobPosition(offset.position(), offset.blockCount(), offset.lastBlockId(), offset.flows());
        committed.put(BLOB.sourcePartition(), legacy.toOffset());
        restart("output.format", "ocsf");
        event(URL, length);
        assertEquals(range(0, 3), flows(poll()));
    }

    @Test
    void losesNothingWhenTheFormatChangesPartwayThroughARecord() throws Exception {
        String first = ocsfRecord(0, 3);
        String second = ocsfRecord(3, 3);
        long length = store.commitRecords(BLOB, List.of(first, second));
        restart("output.format", "ocsf");
        event(URL, length);
        deliver(poll().subList(0, 4));
        restart();
        event(URL, length);
        List<SourceRecord> raw = poll();
        assertEquals(List.of(second), values(raw));
        deliver(raw);
        restart("output.format", "ocsf");
        event(URL, store.commitRecords(BLOB, List.of(first, second, ocsfRecord(6, 2))));
        assertEquals(range(6, 8), flows(poll()));
    }

    @Test
    void splitsLargeRecordsOverSeveralPolls() throws Exception {
        int count = FlowLogSourceTask.MAX_EVENTS_PER_POLL + 10;
        restart("output.format", "ocsf");
        event(URL, store.commitRecords(BLOB, List.of(ocsfRecord(0, 5), ocsfRecord(5, count))));
        List<SourceRecord> first = poll();
        assertEquals(range(0, FlowLogSourceTask.MAX_EVENTS_PER_POLL), flows(first));
        deliver(first);
        assertEquals(0, finished(), "the record is only partly split up");
        List<SourceRecord> second = poll();
        assertEquals(range(FlowLogSourceTask.MAX_EVENTS_PER_POLL, count + 5), flows(second));
        deliver(second);
        assertEquals(1, finished());
    }

    @Test
    void skipsMalformedFlowsOnly() throws Exception {
        restart("output.format", "ocsf");
        String bad = ocsfRecord(1, 1).replace("[\"1663146003001", "[\"oops\",\"x,,,,,,,\",\"1663146003001")
                .replace("0,0,0,0\"]", "0,0,0,0\",\"1,2\"]");
        event(URL, store.commitRecords(BLOB, List.of(ocsfRecord(0, 1), bad, "{\"flowRecords\":nope}", ocsfRecord(2, 1))));
        List<SourceRecord> records = poll();
        assertEquals(range(0, 3), flows(records));
        deliver(records);
        assertEquals(1, finished());
        assertEquals(3, metric("skipped-tuples-total"));
        assertEquals(1, metric("malformed-records-total"));
    }

    @Test
    void validatesConfiguration() {
        assertThrows(ConfigException.class, () -> new FlowLogSourceConfig(config("output.format", "xml")));
        assertThrows(ConfigException.class, () -> new FlowLogSourceConfig(config("output.format", "ocsf",
                "value.converter", "org.apache.kafka.connect.storage.StringConverter")));
        assertThrows(ConfigException.class, () -> new FlowLogSourceConfig(config("azure.client.secret", "x")));
        assertThrows(ConfigException.class, () -> new FlowLogSourceConfig(
                config("storage.account.key", "x", "storage.sas.token", "y")));
        assertThrows(ConfigException.class, () -> new FlowLogSourceConfig(
                config("eventhub.consumer.enable.auto.commit", "TRUE")));
        new FlowLogSourceConfig(config("eventhub.consumer.enable.auto.commit", "false"));
        assertThrows(ConfigException.class, () -> new FlowLogSourceConfig(config("malformed.data.policy", "other")));
    }
}
