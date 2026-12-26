package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.azure.core.amqp.exception.AmqpException;
import com.azure.core.amqp.exception.AmqpErrorCondition;
import com.azure.core.exception.HttpResponseException;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.reactivestreams.Subscription;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.BaseSubscriber;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/** Owns the AMQP receive links and checkpoints only contiguous durable notifications. */
final class AmqpNotifications implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(AmqpNotifications.class);
    private static final long TICK_MS = 200;
    private static final long RETRY_MS = 1_000;

    private record Delivery(int partition, NativeEventHub.Event event, long timestamp,
                            AtomicBoolean done) implements NotificationReceipt {
        Delivery(int partition, NativeEventHub.Event event, long now) {
            this(partition, event, event.timestamp() < 0 ? now : Math.min(now, event.timestamp()),
                    new AtomicBoolean());
        }

        @Override
        public long sequence() {
            return event.sequence();
        }

        @Override
        public byte[] payload() {
            return event.body();
        }

        @Override
        public void complete() {
            done.set(true);
        }
    }

    private static final class Partition {
        final int id;
        final ConcurrentLinkedQueue<Delivery> pending = new ConcurrentLinkedQueue<>();
        AmqpCheckpointStore.Cursor cursor;
        volatile long nextReceived;
        volatile PartitionReceiver receiver;
        long retryAt;

        Partition(int id) {
            this.id = id;
        }
    }

    private final NativeEventHub hub;
    private final AmqpCheckpointStore store;
    private final int limit;
    private final boolean startLatest;
    private final FlowLogMetrics metrics;
    private final Map<Integer, Partition> partitions = new LinkedHashMap<>();
    private final BlockingQueue<NotificationReceipt> ready = new LinkedBlockingQueue<>();
    private final ScheduledExecutorService executor;
    private volatile boolean closed;
    private volatile ConnectException failure;

    AmqpNotifications(NativeEventHub hub, AmqpCheckpointStore store, List<Integer> partitionIds,
                      int limit, boolean startLatest, FlowLogMetrics metrics) {
        this.hub = hub;
        this.store = store;
        this.limit = limit;
        this.startLatest = startLatest;
        this.metrics = metrics;
        partitionIds.forEach(id -> partitions.put(id, new Partition(id)));
        executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "flowlog-amqp-checkpoints");
            thread.setDaemon(true);
            return thread;
        });
    }

    void start() {
        executor.scheduleWithFixedDelay(this::maintain, 0, TICK_MS, TimeUnit.MILLISECONDS);
    }

    void checkFailure() {
        if (failure != null) throw failure;
    }

    List<NotificationReceipt> poll(long timeoutMs) throws InterruptedException {
        List<NotificationReceipt> deliveries = new ArrayList<>();
        NotificationReceipt first = ready.poll(timeoutMs, TimeUnit.MILLISECONDS);
        checkFailure();
        if (first != null) {
            deliveries.add(first);
            ready.drainTo(deliveries);
        }
        return deliveries;
    }

    long oldestAgeMs(long now) {
        long oldest = partitions.values().stream().flatMap(partition -> partition.pending.stream())
                .mapToLong(Delivery::timestamp).min().orElse(now);
        return Math.max(0, now - oldest);
    }

    void maintain() {
        if (closed || failure != null) return;
        for (Partition partition : partitions.values()) {
            if (closed || failure != null) return;
            if (System.currentTimeMillis() < partition.retryAt) continue;
            try {
                if (partition.cursor == null) {
                    NativeEventHub.Bounds bounds = hub.bounds(partition.id);
                    long initial = startLatest || bounds.empty() ? Math.max(0, bounds.last() + 1) : bounds.first();
                    partition.cursor = store.claim(partition.id, initial);
                    partition.nextReceived = partition.cursor.nextSequence();
                    checkRetention(partition, bounds);
                }
                settle(partition);
                PartitionReceiver receiver = partition.receiver;
                if (receiver == null || receiver.ended) {
                    if (receiver != null) {
                        if (receiver.error != null && !retryable(receiver.error)) {
                            throw new ConnectException("AMQP receive failed for partition " + partition.id, receiver.error);
                        }
                        if (System.currentTimeMillis() < receiver.retryAt) continue;
                        checkRetention(partition, hub.bounds(partition.id));
                    }
                    PartitionReceiver next = new PartitionReceiver(partition);
                    var stream = hub.receive(partition.id, partition.nextReceived, partition.cursor.epoch());
                    partition.receiver = next;
                    if (!closed) {
                        try {
                            stream.subscribe(next);
                        } catch (RuntimeException e) {
                            partition.receiver = null;
                            next.cancel();
                            throw e;
                        }
                    }
                }
            } catch (RuntimeException e) {
                if (closed) return;
                if (retryable(e)) {
                    partition.retryAt = System.currentTimeMillis() + RETRY_MS;
                    log.warn("Event Hubs AMQP partition {} temporarily unavailable", partition.id, e);
                } else {
                    failure = new ConnectException("Cannot continue Event Hubs AMQP partition " + partition.id, e);
                }
            }
        }
    }

    private static void checkRetention(Partition partition, NativeEventHub.Bounds bounds) {
        if (!bounds.empty() && partition.nextReceived < bounds.first()) {
            throw new ConnectException("Event Hubs AMQP checkpoint " + partition.nextReceived + " for partition "
                    + partition.id + " precedes the oldest retained sequence " + bounds.first());
        }
    }

    private void settle(Partition partition) {
        int count = 0;
        long next = partition.cursor.nextSequence();
        for (Delivery delivery : partition.pending) {
            if (!delivery.done().get()) break;
            next = delivery.sequence() + 1;
            count++;
        }
        if (count == 0) return;
        try {
            partition.cursor = store.save(partition.id, partition.cursor, next);
        } catch (RuntimeException e) {
            metrics.eventHubCommitFailures.increment();
            throw e;
        }
        PartitionReceiver receiver;
        synchronized (partition) {
            for (int i = 0; i < count; i++) partition.pending.remove();
            receiver = partition.receiver != null && partition.receiver.started && !partition.receiver.ended
                    ? partition.receiver : null;
        }
        if (receiver != null) receiver.request(count);
    }

    private static boolean retryable(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof RetriableException || cause instanceof TimeoutException) return true;
            if (cause instanceof AmqpException e) {
                return e.getErrorCondition() != AmqpErrorCondition.LINK_STOLEN && e.isTransient();
            }
            if (cause instanceof HttpResponseException e && e.getResponse() != null) {
                int status = e.getResponse().getStatusCode();
                return status == 408 || status == 429 || status >= 500;
            }
        }
        return false;
    }

    private final class PartitionReceiver extends BaseSubscriber<NativeEventHub.Event> {
        private final Partition partition;
        private volatile boolean ended;
        private boolean started; // guarded by partition
        private Throwable error;
        private long retryAt;

        PartitionReceiver(Partition partition) {
            this.partition = partition;
        }

        @Override
        protected void hookOnSubscribe(Subscription subscription) {
            int available;
            synchronized (partition) {
                available = limit - partition.pending.size();
                started = true;
            }
            if (closed) cancel();
            else if (available > 0) request(available);
        }

        @Override
        protected void hookOnNext(NativeEventHub.Event event) {
            if (closed) return;
            if (event.sequence() < partition.nextReceived) {
                request(1);
                return;
            }
            Delivery delivery = new Delivery(partition.id, event, System.currentTimeMillis());
            partition.pending.add(delivery);
            partition.nextReceived = event.sequence() + 1;
            ready.add(delivery);
        }

        @Override
        protected void hookOnComplete() {
            hookOnError(null);
        }

        @Override
        protected void hookOnError(Throwable error) {
            this.error = error;
            retryAt = System.currentTimeMillis() + RETRY_MS;
            ended = true;
        }
    }

    @Override
    public void close() {
        closed = true;
        executor.shutdownNow();
        partitions.values().forEach(partition -> {
            PartitionReceiver receiver = partition.receiver;
            if (receiver != null) receiver.cancel();
        });
        hub.close();
    }
}
