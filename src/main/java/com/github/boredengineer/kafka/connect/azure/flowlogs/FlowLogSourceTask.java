package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.azure.core.exception.ClientAuthenticationException;
import com.azure.core.exception.HttpResponseException;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/**
 * Consumes blob events, reads the newly committed bytes of each blob and emits one record per flow log record
 * or, as OCSF, one per flow tuple.
 */
public class FlowLogSourceTask extends SourceTask {

    private static final Logger log = LoggerFactory.getLogger(FlowLogSourceTask.class);

    static final String HEADER_ACCOUNT = "azure.storage.account";
    static final String HEADER_CONTAINER = "azure.storage.container";
    static final String HEADER_BLOB = "azure.storage.blob";
    static final String HEADER_OFFSET = "azure.storage.blob.offset";

    /** Bounds the wait for Event Hubs when there are no active blob reads. */
    private static final long POLL_WAIT_MS = 1_000;
    private static final long READ_WAIT_MS = 250;
    private static final long COMMIT_INTERVAL_MS = 5_000;
    private static final Duration COMMIT_TIMEOUT = Duration.ofSeconds(4);
    /** Bounds memory use, as an OCSF event takes many times the space of its flow tuple. */
    static final int MAX_EVENTS_PER_POLL = 5_000;
    /** Flow log blobs roll over hourly, after which they are never written to again. */
    private static final long IDLE_BLOB_MS = Duration.ofHours(2).toMillis();

    private static final JsonFactory JSON = new JsonFactory();
    private static final Pattern HOUR_PATH = Pattern.compile("/y=\\d+/m=\\d+/d=\\d+/h=\\d+/m=\\d+(?=/)");

    private FlowLogSourceConfig config;
    private String topic;
    private Set<String> containers;
    private Consumer<byte[], byte[]> consumer;
    private volatile PullNotifications pull;
    private volatile AmqpNotifications amqp;
    private BlobStore store;
    private FlowLogReader reader;
    private ExecutorService readers;
    private CompletionService<FlowLogReader.ReadResult> completedReads;
    private FlowLogMetrics metrics;
    private int maxPendingBlobs;
    private boolean initialOffsetsReady;
    private final Map<NotificationReceipt, Set<BlobRef>> handledNotifications = new LinkedHashMap<>();
    private Future<Map<Map<String, String>, Map<String, Object>>> checkpointRead;
    private Map<Map<String, String>, BlobRef> checkpointCandidates;
    private long nextCheckpointRead;

    private final BlobTracker tracker = new BlobTracker();
    /** Blobs with bytes left to read, in the order to read them, and the time from which to do so. */
    private final Map<BlobRef, Long> unread = new LinkedHashMap<>();
    private final Map<Future<FlowLogReader.ReadResult>, BlobRef> activeReads = new HashMap<>();
    /** Which blob each undelivered record came from. By identity, as records may be equal. */
    private final Map<SourceRecord, BlobRef> inFlight = Collections.synchronizedMap(new IdentityHashMap<>());
    /** With OCSF, the flow log records that were read but not completely split up yet. */
    private final Deque<Splitting> splitting = new ArrayDeque<>();

    /** Fields missing from the schema of raw records that were already logged. */
    private final Set<String> unknownFields = new HashSet<>();

    private static final class Splitting {
        final BlobRef blob;
        final FlowLogReader.FlowLogRecord record;
        OcsfFlows flows; // parsed only once it is this record's turn
        String recordDigest;
        int next;
        int malformed;

        Splitting(BlobRef blob, FlowLogReader.FlowLogRecord record) {
            this.blob = blob;
            this.record = record;
            this.next = record.before().flows();
        }
    }

    private Map<Integer, Long> committed = Map.of();
    private long lastCommit;

    @Override
    public String version() {
        return FlowLogSourceConnector.implementationVersion();
    }

    @Override
    public void start(Map<String, String> props) {
        FlowLogSourceConfig config = new FlowLogSourceConfig(props);
        BlobStore store = config.createBlobStore();
        if (config.usesAmqp()) {
            AmqpCheckpointStore checkpoints = new AzureAmqpCheckpointStore(config);
            start(config, new AzureNativeEventHub(config), checkpoints, store);
        } else if (config.usesEventHubs()) {
            start(config, config.createConsumer(), store);
        } else {
            PullTransport transport = switch (config.getString(FlowLogSourceConfig.NOTIFICATION_SOURCE)) {
                case FlowLogSourceConfig.STORAGE_QUEUE -> new StorageQueueTransport(config);
                case FlowLogSourceConfig.EVENT_GRID -> new EventGridPullTransport(config);
                default -> throw new IllegalStateException("Unknown pull notification source");
            };
            start(config, transport, store);
        }
    }

    void start(FlowLogSourceConfig config, Consumer<byte[], byte[]> consumer, BlobStore store) {
        this.consumer = consumer;
        String eventHub = config.getString(FlowLogSourceConfig.EVENTHUB_NAME);
        String partitions = config.originalsStrings().get(FlowLogSourceConfig.TASK_PARTITIONS).replace(',', '-');
        initialize(config, store, eventHub, partitions);
        this.initialOffsetsReady = !config.startsAtLatest();
        // Assigned rather than subscribed: a rebalance could move a blob while its records are in flight.
        consumer.assign(config.taskPartitions().stream().map(p -> new TopicPartition(eventHub, p)).toList());
    }

    void start(FlowLogSourceConfig config, PullTransport transport, BlobStore store) {
        String source = config.getString(FlowLogSourceConfig.NOTIFICATION_SOURCE);
        initialize(config, store, source, source);
        pull = new PullNotifications(transport,
                config.getInt(FlowLogSourceConfig.NOTIFICATION_MAX_IN_FLIGHT), metrics);
        pull.start();
    }

    void start(FlowLogSourceConfig config, NativeEventHub hub, AmqpCheckpointStore checkpoints, BlobStore store) {
        String partitions = config.originalsStrings().get(FlowLogSourceConfig.TASK_PARTITIONS).replace(',', '-');
        initialize(config, store, config.getString(FlowLogSourceConfig.EVENTHUB_NAME), partitions);
        amqp = new AmqpNotifications(hub, checkpoints, config.taskPartitions(),
                config.getInt(FlowLogSourceConfig.AMQP_MAX_IN_FLIGHT), config.startsAtLatest(), metrics);
        amqp.start();
    }

    private void initialize(FlowLogSourceConfig config, BlobStore store, String fallbackName, String partitions) {
        this.config = config;
        this.topic = config.getString(FlowLogSourceConfig.TOPIC);
        this.containers = config.containers();
        this.store = store;
        this.reader = new FlowLogReader(store, config.getInt(FlowLogSourceConfig.READ_MAX_BYTES), config.failOnMalformed());
        this.maxPendingBlobs = config.getInt(FlowLogSourceConfig.READ_MAX_PENDING_BLOBS);
        this.readers = Executors.newFixedThreadPool(
                config.getInt(FlowLogSourceConfig.READ_THREADS), daemon("flowlog-reader"));
        this.completedReads = new ExecutorCompletionService<>(readers);
        String connector = config.originalsStrings().getOrDefault("name", fallbackName);
        metrics = new FlowLogMetrics(connector, partitions, now -> {
            if (pull != null) return pull.oldestAgeMs(now);
            if (amqp != null) return amqp.oldestAgeMs(now);
            return tracker.oldestUnfinishedAgeMs(now);
        });
    }

    private static ThreadFactory daemon(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            return thread;
        };
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        if (consumer != null) {
            if (!initialOffsetsReady) initializeLatestOffsets();
            commit(false);
        } else {
            if (pull != null) {
                pull.checkFailure();
                pull.allowReceive(tracker.pendingBlobs() < maxPendingBlobs
                        && tracker.pendingCheckpoints() < maxPendingBlobs);
            } else {
                amqp.checkFailure();
            }
            settleNotifications();
        }
        List<SourceRecord> records = List.of();
        if (splitting.isEmpty()) {
            long now = System.currentTimeMillis();
            if (activeReads.isEmpty() && unread.values().stream().noneMatch(from -> from <= now)) {
                if (pull != null) {
                    acceptNotifications(pull.poll(READ_WAIT_MS));
                } else if (amqp != null) {
                    if (tracker.pendingBlobs() < maxPendingBlobs && tracker.pendingCheckpoints() < maxPendingBlobs) {
                        acceptNotifications(amqp.poll(READ_WAIT_MS));
                    } else {
                        Thread.sleep(READ_WAIT_MS);
                    }
                } else if (tracker.pendingBlobs() < maxPendingBlobs) {
                    accept(receive());
                } else {
                    long nextRead = unread.values().stream().mapToLong(Long::longValue).min().orElse(now + POLL_WAIT_MS);
                    Thread.sleep(Math.min(POLL_WAIT_MS, nextRead - now));
                }
            }
            records = readBlobs();
        }
        if (!splitting.isEmpty()) records = split();
        return records.isEmpty() ? null : records;
    }

    private void acceptNotifications(List<? extends NotificationReceipt> deliveries) {
        if (deliveries.isEmpty()) return;
        long now = System.currentTimeMillis();
        tracker.evictIdleSince(now - IDLE_BLOB_MS);
        Map<NotificationReceipt, Set<BlobRef>> accepted = new LinkedHashMap<>();
        Set<BlobRef> wanted = new LinkedHashSet<>();
        for (NotificationReceipt delivery : deliveries) {
            Set<BlobRef> blobs = new LinkedHashSet<>();
            try {
                if (delivery.payload().length == 0) throw new IOException("empty notification");
                for (BlobEvent event : BlobEvent.parse(
                        delivery.partition(), delivery.sequence(), delivery.timestamp(), delivery.payload())) {
                    BlobRef blob = blobOf(event);
                    if (blob != null) blobs.add(blob);
                }
            } catch (IOException e) {
                metrics.malformedMessages.increment();
                checkMalformed("Invalid Azure notification JSON", e);
                log.warn("Skipping malformed Azure notification", e);
            }
            wanted.addAll(blobs);
            accepted.put(delivery, blobs);
        }
        loadPositions(wanted, now);
        accepted.forEach((delivery, blobs) -> {
            int index = 0;
            for (BlobRef blob : blobs) {
                unread.putIfAbsent(blob, now);
                tracker.received(blob, new BlobEvent.Position(delivery.partition(), delivery.sequence(), index++),
                        delivery.timestamp(), now);
            }
        });
        handledNotifications.putAll(accepted);
    }

    /** Broker callbacks alone do not prove that Connect flushed a source offset. */
    private void settleNotifications() throws InterruptedException {
        if (checkpointRead != null && checkpointRead.isDone()) {
            try {
                Map<Map<String, String>, Map<String, Object>> offsets = checkpointRead.get();
                checkpointCandidates.forEach((partition, blob) -> tracker.checkpointed(blob, offsets.get(partition)));
            } catch (ExecutionException e) {
                log.warn("Could not confirm source offsets for Azure notifications, will retry", e.getCause());
            } finally {
                checkpointRead = null;
                checkpointCandidates = null;
            }
        }
        handledNotifications.entrySet().removeIf(entry -> {
            if (entry.getKey().finished()) return true;
            if (!entry.getValue().stream().allMatch(tracker::durable)) return false;
            entry.getKey().complete();
            return true;
        });
        long now = System.currentTimeMillis();
        if (checkpointRead == null && tracker.pendingCheckpoints() > 0 && now >= nextCheckpointRead) {
            Map<Map<String, String>, BlobRef> candidates = tracker.settledCheckpoints();
            if (!candidates.isEmpty()) {
                checkpointCandidates = candidates;
                checkpointRead = readers.submit(() -> context.offsetStorageReader().offsets(candidates.keySet()));
                nextCheckpointRead = now + POLL_WAIT_MS;
            }
        }
    }

    private void initializeLatestOffsets() {
        try {
            Set<TopicPartition> assigned = consumer.assignment();
            Map<TopicPartition, OffsetAndMetadata> existing = consumer.committed(assigned, COMMIT_TIMEOUT);
            Set<TopicPartition> fresh = new HashSet<>(assigned);
            fresh.removeIf(partition -> existing.get(partition) != null);
            if (!fresh.isEmpty()) {
                Map<TopicPartition, OffsetAndMetadata> starting = new HashMap<>();
                consumer.endOffsets(fresh, COMMIT_TIMEOUT).forEach((partition, offset) ->
                        starting.put(partition, new OffsetAndMetadata(offset)));
                try {
                    consumer.commitSync(starting, COMMIT_TIMEOUT);
                } catch (KafkaException e) {
                    metrics.eventHubCommitFailures.increment();
                    throw e;
                }
                starting.forEach((partition, offset) -> consumer.seek(partition, offset.offset()));
            }
            initialOffsetsReady = true;
        } catch (org.apache.kafka.common.errors.RetriableException e) {
            throw new RetriableException("Could not initialize Event Hubs offsets", e);
        } catch (KafkaException e) {
            throw new ConnectException("Could not initialize Event Hubs offsets", e);
        }
    }

    private ConsumerRecords<byte[], byte[]> receive() {
        try {
            return consumer.poll(Duration.ofMillis(POLL_WAIT_MS));
        } catch (org.apache.kafka.common.errors.RetriableException e) {
            throw new RetriableException("Failed to read from Event Hubs", e);
        } catch (KafkaException e) {
            throw new ConnectException("Cannot read from Event Hubs", e);
        }
    }

    private void accept(ConsumerRecords<byte[], byte[]> messages) {
        if (messages.isEmpty()) return;
        long now = System.currentTimeMillis();
        tracker.evictIdleSince(now - IDLE_BLOB_MS);

        Map<BlobEvent, BlobRef> wanted = new LinkedHashMap<>();
        for (ConsumerRecord<byte[], byte[]> message : messages) {
            List<BlobEvent> events;
            try {
                events = BlobEvent.parse(message.partition(), message.offset(), message.timestamp(), message.value());
            } catch (IOException e) {
                metrics.malformedMessages.increment();
                String description = "Invalid Event Hubs JSON at partition " + message.partition() + ", offset "
                        + message.offset();
                checkMalformed(description, e);
                log.warn("Ignoring message: {}", description);
                continue;
            }
            for (BlobEvent event : events) {
                BlobRef blob = blobOf(event);
                if (blob != null) wanted.put(event, blob);
            }
        }
        loadPositions(wanted.values(), now);

        wanted.forEach((event, blob) -> {
            // A replacement can keep the same length. Let the reader validate the committed blocks.
            unread.putIfAbsent(blob, now);
            tracker.received(blob, event.position(), event.timestamp(), now);
        });
        messages.forEach(message -> tracker.consumed(message.partition(), message.offset()));
    }

    /** Stores in Event Hubs which events are finished. Failing to is harmless: they are just read again. */
    void commit(boolean closing) {
        long now = System.currentTimeMillis();
        if (!closing && now - lastCommit < COMMIT_INTERVAL_MS) return;
        lastCommit = now;
        Map<Integer, Long> offsets = tracker.committable();
        if (offsets.equals(committed)) return;
        String eventHub = config.getString(FlowLogSourceConfig.EVENTHUB_NAME);
        Map<TopicPartition, OffsetAndMetadata> request = new HashMap<>();
        offsets.forEach((p, offset) -> request.put(new TopicPartition(eventHub, p), new OffsetAndMetadata(offset)));
        try {
            consumer.commitSync(request, COMMIT_TIMEOUT);
            committed = offsets;
        } catch (KafkaException e) {
            metrics.eventHubCommitFailures.increment();
            log.warn("Failed to commit offsets to Event Hubs, will retry", e);
        }
    }

    private static boolean isPermanent(Throwable e) {
        if (e instanceof ClientAuthenticationException) return true;
        if (!(e instanceof HttpResponseException) || ((HttpResponseException) e).getResponse() == null) return false;
        int status = ((HttpResponseException) e).getResponse().getStatusCode();
        return status == 401 || status == 403;
    }

    /** The flow log blob an event refers to, or null if the event is of no interest. */
    private BlobRef blobOf(BlobEvent event) {
        if (!BlobEvent.TYPE_BLOB_CREATED.equals(event.type()) || event.url() == null) {
            log.debug("Ignoring event at {} of type {}", event.position(), event.type());
            return null;
        }
        if (!config.isAllowedHost(event.url())) {
            log.warn("Ignoring event at {}: {} is not on a host listed in {}",
                    event.position(), event.url(), FlowLogSourceConfig.STORAGE_ALLOWED_HOSTS);
            return null;
        }
        BlobRef blob;
        try {
            blob = BlobRef.parse(event.url());
        } catch (IllegalArgumentException e) {
            log.warn("Ignoring event at {}: {}", event.position(), e.getMessage());
            return null;
        }
        if (!containers.contains(blob.container())) {
            log.debug("Ignoring event at {} for container {}", event.position(), blob.container());
            return null;
        }
        return blob;
    }

    private void loadPositions(Iterable<BlobRef> blobs, long now) {
        Map<Map<String, String>, BlobRef> unknown = new HashMap<>();
        for (BlobRef blob : blobs) {
            if (!tracker.knows(blob)) unknown.put(blob.sourcePartition(), blob);
        }
        if (unknown.isEmpty()) return;
        Map<Map<String, String>, Map<String, Object>> offsets =
                context.offsetStorageReader().offsets(unknown.keySet());
        unknown.forEach((partition, blob) ->
                tracker.track(blob, BlobPosition.fromOffset(offsets.get(partition)), now));
    }

    private List<SourceRecord> readBlobs() throws InterruptedException {
        // An unfinished read stays active across polls. Never block on an individual storage request.
        long now = System.currentTimeMillis();
        List<BlobRef> ready = unread.entrySet().stream().filter(e -> e.getValue() <= now).map(Map.Entry::getKey)
                .limit(config.getInt(FlowLogSourceConfig.READ_THREADS) - activeReads.size()).toList();
        for (BlobRef blob : ready) {
            unread.remove(blob);
            BlobPosition from = tracker.position(blob);
            activeReads.put(completedReads.submit(() -> reader.read(blob, from)), blob);
        }
        if (activeReads.isEmpty()) return List.of();

        List<SourceRecord> records = new ArrayList<>();
        ConnectException failure = null;
        for (Future<FlowLogReader.ReadResult> read = completedReads.poll(READ_WAIT_MS, TimeUnit.MILLISECONDS);
             read != null; read = completedReads.poll()) {
            BlobRef blob = activeReads.remove(read);
            FlowLogReader.ReadResult result;
            try {
                result = read.get();
            } catch (ExecutionException e) {
                ConnectException fatal = handleReadFailure(blob, e.getCause());
                if (failure == null) failure = fatal;
                continue;
            }
            tracker.read(blob, result.next(), result.records().size(), result.more());
            if (result.more()) unread.put(blob, now); // to the back of the queue, so other blobs get a turn
            for (FlowLogReader.FlowLogRecord record : result.records()) {
                if (config.isOcsf()) {
                    splitting.add(new Splitting(blob, record));
                    continue;
                }
                SourceRecord sourceRecord = toSourceRecord(blob, record);
                inFlight.put(sourceRecord, blob);
                records.add(sourceRecord);
            }
        }
        if (failure != null) throw failure;
        return records;
    }

    /** Converts the next flow tuples to OCSF events, resuming where the previous call stopped. */
    private List<SourceRecord> split() {
        List<SourceRecord> records = new ArrayList<>();
        while (!splitting.isEmpty() && records.size() < MAX_EVENTS_PER_POLL) {
            Splitting current = splitting.peek();
            FlowLogReader.FlowLogRecord record = current.record;
            long offset = record.before().position();
            if (current.flows == null) {
                try {
                    current.recordDigest = BlobContentDigest.hash(record.buffer(), record.offset(), record.length());
                    current.flows = new OcsfFlows(record.buffer(), record.offset(), record.length(),
                            current.blob + "@" + offset, config.failOnMalformed());
                } catch (IOException e) {
                    metrics.malformedRecords.increment();
                    checkMalformed("Malformed Azure record in blob " + current.blob + " at byte " + offset, e);
                    log.error("Skipping malformed record at byte {} of blob {}", offset, current.blob, e);
                }
            }
            int size = current.flows == null ? 0 : current.flows.size();
            while (current.next < size && records.size() < MAX_EVENTS_PER_POLL) {
                int index = current.next++;
                Struct event;
                try {
                    event = current.flows.event(index);
                } catch (IllegalArgumentException e) {
                    checkMalformed("Malformed flow tuple " + index + " in blob " + current.blob + " at byte " + offset, e);
                    metrics.skippedTuples.increment();
                    if (current.malformed++ == 0) {
                        log.error("Skipping flow tuple '{}' in the record at {} of blob {}: {}",
                                current.flows.tuple(index), offset, current.blob, e.toString());
                    }
                    continue;
                }
                BlobPosition after = current.next == size
                        ? record.after() : record.before().withFlows(current.next, current.recordDigest);
                SourceRecord sourceRecord = toSourceRecord(
                        current.blob, record, after, event.schema(), event, event.getInt64("time"));
                tracker.split(current.blob, 1);
                inFlight.put(sourceRecord, current.blob);
                records.add(sourceRecord);
            }
            if (current.next >= size) {
                if (current.malformed > 1) {
                    log.error("Skipped {} malformed flow tuples in the record at {} of blob {}",
                            current.malformed, offset, current.blob);
                }
                tracker.delivered(current.blob);
                splitting.remove();
            }
        }
        return records;
    }

    /** Skips or reschedules a blob that could not be read. Returns an exception if the task must fail. */
    private ConnectException handleReadFailure(BlobRef blob, Throwable e) {
        if (e instanceof FlowLogReader.ReadLimitException) {
            return new ConnectException("Cannot read blob " + blob + ": " + e.getMessage(), e);
        }
        if (e instanceof BlobStore.BlobNotFoundException) {
            metrics.skippedBlobs.increment();
            log.warn("Skipping blob {}: it no longer exists", blob);
            tracker.read(blob, tracker.position(blob), 0, false);
            return null;
        }
        if (e instanceof FlowLogFormatException) {
            if (e instanceof FlowLogReader.MalformedRecordException) metrics.malformedRecords.increment();
            if (config.failOnMalformed()) return new ConnectException("Malformed flow log blob " + blob, e);
            metrics.skippedBlobs.increment();
            log.error("Skipping blob {}: it is not a valid flow log", blob, e);
            tracker.read(blob, tracker.position(blob), 0, false);
            return null;
        }
        if (isPermanent(e)) {
            return new ConnectException("Not allowed to read blob " + blob, e);
        }
        long retryMs = config.getLong(FlowLogSourceConfig.READ_RETRY_MS);
        metrics.blobReadRetries.increment();
        log.warn("Failed to read blob {}, will retry in {} ms", blob, retryMs, e);
        unread.put(blob, System.currentTimeMillis() + retryMs);
        return null;
    }

    private SourceRecord toSourceRecord(BlobRef blob, FlowLogReader.FlowLogRecord record) {
        RawRecord value = new RawRecord(record.buffer(), record.offset(), record.length());
        try {
            value.parse(field -> {
                if (unknownFields.add(field)) {
                    log.warn("Azure's field {} is not in the schema. It is only written with StringConverter", field);
                }
            });
        } catch (IOException e) {
            metrics.malformedRecords.increment();
            checkMalformed("Invalid JSON in blob " + blob + " at byte " + record.before().position(), e);
            log.error("The record at {} of blob {} is not valid JSON. It is only written with StringConverter; other "
                    + "converters write an empty record", record.before().position(), blob, e);
        }
        Long timestamp = null;
        try {
            timestamp = recordTime(record);
        } catch (IllegalArgumentException e) {
            metrics.malformedRecords.increment();
            checkMalformed("Invalid timestamp in blob " + blob + " at byte " + record.before().position(), e);
            log.warn("Publishing record at byte {} of blob {} without its invalid timestamp",
                    record.before().position(), blob);
        }
        return toSourceRecord(blob, record, record.after(), value.schema(), value, timestamp);
    }

    private void checkMalformed(String description, Throwable cause) {
        if (config.failOnMalformed()) throw new ConnectException(description, cause);
    }

    private SourceRecord toSourceRecord(BlobRef blob, FlowLogReader.FlowLogRecord record, BlobPosition after,
                                        Schema schema, Object value, Long timestamp) {
        ConnectHeaders headers = new ConnectHeaders();
        headers.addString(HEADER_ACCOUNT, blob.account());
        headers.addString(HEADER_CONTAINER, blob.container());
        headers.addString(HEADER_BLOB, blob.blobName());
        headers.addLong(HEADER_OFFSET, record.before().position());
        SourceRecord source = new SourceRecord(
                blob.sourcePartition(),
                after.toOffset(),
                topic,
                null,
                Schema.STRING_SCHEMA,
                recordKey(blob),
                schema,
                value,
                timestamp,
                headers);
        if (consumer == null) tracker.emitted(blob, after);
        return source;
    }

    /**
     * The blob name without its hourly part. It identifies the flow log and network interface across hours.
     */
    static String recordKey(BlobRef blob) {
        return HOUR_PATH.matcher(blob.blobName()).replaceFirst("");
    }

    /** The record's own top-level "time", or null if it has none. */
    private static Long recordTime(FlowLogReader.FlowLogRecord record) {
        try (JsonParser parser = JSON.createParser(record.buffer(), record.offset(), record.length())) {
            if (parser.nextToken() != JsonToken.START_OBJECT) return null;
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                boolean isTime = "time".equals(parser.currentName());
                JsonToken value = parser.nextToken();
                if (isTime) {
                    if (value == JsonToken.VALUE_NULL) return null;
                    if (value != JsonToken.VALUE_STRING) throw new IllegalArgumentException("Expected a timestamp string");
                    return FlowLogTimestamp.recordTime(parser.getText());
                }
                parser.skipChildren();
            }
        } catch (IOException e) {
            log.debug("Could not determine the time of a flow log record", e);
        }
        return null;
    }

    /** Called once the record is safely in Kafka, or was dropped by a transformation or error handling. */
    @Override
    public void commitRecord(SourceRecord record, RecordMetadata metadata) {
        BlobRef blob = inFlight.remove(record);
        if (blob != null) tracker.delivered(blob);
    }

    @Override
    public void stop() {
        try {
            if (readers != null) readers.shutdownNow();
            if (pull != null) pull.close();
            if (amqp != null) amqp.close();
            if (consumer != null) {
                long closeDeadline = System.nanoTime() + COMMIT_TIMEOUT.toNanos();
                commit(true);
                consumer.close(Duration.ofNanos(Math.max(0, closeDeadline - System.nanoTime())));
            }
        } finally {
            try {
                if (store != null) store.close();
            } finally {
                if (metrics != null) metrics.close();
            }
        }
    }
}
