package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.azure.core.exception.ClientAuthenticationException;
import com.azure.core.exception.HttpResponseException;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** Receives and renews queue leases off the Connect thread, including while a task is paused. */
final class PullNotifications implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(PullNotifications.class);
    private static final long TICK_MS = 100;
    private static final long RENEW_BEFORE_MS = 30_000;
    private static final long MAX_IDLE_MS = 10_000;
    private static final long RETRY_MS = 1_000;

    static final class Delivery implements NotificationReceipt {
        final long sequence;
        final byte[] payload;
        final long timestamp;
        private volatile boolean complete;
        private volatile boolean finished;

        Delivery(long sequence, byte[] payload, long timestamp) {
            this.sequence = sequence;
            this.payload = payload;
            this.timestamp = timestamp;
        }

        @Override
        public int partition() {
            return 0;
        }

        @Override
        public long sequence() {
            return sequence;
        }

        @Override
        public byte[] payload() {
            return payload;
        }

        @Override
        public long timestamp() {
            return timestamp;
        }

        @Override
        public void complete() {
            complete = true;
        }

        @Override
        public boolean finished() {
            return finished;
        }
    }

    private final PullTransport transport;
    private final LongSupplier clock;
    private final int limit;
    private final FlowLogMetrics metrics;
    private final BlockingQueue<Delivery> ready = new LinkedBlockingQueue<>();
    /** Owned by the intake thread. */
    private final Map<Delivery, PullTransport.Lease> leases = new LinkedHashMap<>();
    private final ScheduledExecutorService executor;
    private long sequence;
    private long nextReceive;
    private long nextRetry;
    private long idleMs = TICK_MS;
    private volatile boolean receiving;
    private volatile ConnectException failure;
    private volatile long oldestTimestamp = Long.MAX_VALUE;

    PullNotifications(PullTransport transport, int limit, FlowLogMetrics metrics) {
        this(transport, limit, metrics, System::currentTimeMillis);
    }

    PullNotifications(PullTransport transport, int limit, FlowLogMetrics metrics, LongSupplier clock) {
        this.transport = transport;
        this.limit = limit;
        this.metrics = metrics;
        this.clock = clock;
        executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "flowlog-notifications");
            thread.setDaemon(true);
            return thread;
        });
    }

    void start() {
        executor.scheduleWithFixedDelay(this::maintain, 0, TICK_MS, TimeUnit.MILLISECONDS);
    }

    void allowReceive(boolean allowed) {
        receiving = allowed;
    }

    void checkFailure() {
        if (failure != null) throw failure;
    }

    long oldestAgeMs(long now) {
        long oldest = oldestTimestamp;
        return oldest == Long.MAX_VALUE ? 0 : Math.max(0, now - oldest);
    }

    List<Delivery> poll(long timeoutMs) throws InterruptedException {
        List<Delivery> deliveries = new ArrayList<>();
        Delivery first = ready.poll(timeoutMs, TimeUnit.MILLISECONDS);
        checkFailure();
        if (first != null) {
            deliveries.add(first);
            ready.drainTo(deliveries);
        }
        deliveries.removeIf(Delivery::finished);
        return deliveries;
    }

    void maintain() {
        if (failure != null || clock.getAsLong() < nextRetry) return;
        try {
            settleLeases();
            if (receiving && leases.size() < limit && clock.getAsLong() >= nextReceive) {
                List<PullTransport.Lease> messages = transport.receive(limit - leases.size());
                for (PullTransport.Lease lease : messages) {
                    long now = clock.getAsLong();
                    long timestamp = lease.timestamp() < 0 ? now : Math.min(now, lease.timestamp());
                    Delivery delivery = new Delivery(sequence++, lease.payload(), timestamp);
                    leases.put(delivery, lease);
                    ready.add(delivery);
                }
                if (messages.isEmpty()) {
                    nextReceive = clock.getAsLong() + idleMs;
                    idleMs = Math.min(MAX_IDLE_MS, idleMs * 2);
                } else {
                    idleMs = TICK_MS;
                    nextReceive = 0;
                }
            }
        } catch (RuntimeException e) {
            if (executor.isShutdown()) return;
            if (permanent(e)) {
                failure = new ConnectException("Cannot access the Azure notification source", e);
            } else {
                nextRetry = clock.getAsLong() + RETRY_MS;
                log.warn("Azure notification operation failed, will retry", e);
            }
        } finally {
            oldestTimestamp = leases.keySet().stream().mapToLong(delivery -> delivery.timestamp)
                    .min().orElse(Long.MAX_VALUE);
        }
    }

    private void settleLeases() {
        Iterator<Map.Entry<Delivery, PullTransport.Lease>> iterator = leases.entrySet().iterator();
        while (iterator.hasNext()) {
            var entry = iterator.next();
            Delivery delivery = entry.getKey();
            PullTransport.Lease lease = entry.getValue();
            long remaining = lease.expiresAt() - clock.getAsLong();
            if (remaining > 0) {
                if (delivery.complete) {
                    try {
                        if (!transport.acknowledge(lease)) {
                            metrics.notificationAckFailures.increment();
                            metrics.notificationLeasesLost.increment();
                        }
                    } catch (RuntimeException e) {
                        metrics.notificationAckFailures.increment();
                        throw e;
                    }
                } else if (remaining > RENEW_BEFORE_MS) {
                    continue;
                } else {
                    PullTransport.Lease renewed = transport.renew(lease);
                    if (renewed != null) {
                        entry.setValue(renewed);
                        continue;
                    }
                    metrics.notificationLeasesLost.increment();
                }
            } else {
                metrics.notificationLeasesLost.increment();
            }
            delivery.finished = true;
            ready.remove(delivery);
            iterator.remove();
        }
    }

    private static boolean permanent(RuntimeException error) {
        if (error instanceof ClientAuthenticationException) return true;
        if (error instanceof HttpResponseException e && e.getResponse() != null) {
            int status = e.getResponse().getStatusCode();
            return status == 400 || status == 401 || status == 403 || status == 404;
        }
        return false;
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
