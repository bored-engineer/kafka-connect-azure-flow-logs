package com.github.boredengineer.kafka.connect.azure.flowlogs;

import org.apache.kafka.common.metrics.Gauge;
import org.apache.kafka.common.metrics.JmxReporter;
import org.apache.kafka.common.metrics.KafkaMetricsContext;
import org.apache.kafka.common.metrics.MetricConfig;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.utils.Time;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;

/** Ingestion metrics reported through the worker's platform JMX server. */
final class FlowLogMetrics implements AutoCloseable {

    static final String DOMAIN = "kafka.connect.azure.flowlogs";
    private static final String GROUP = "source-task-metrics";

    final LongAdder blobReadRetries = new LongAdder();
    final LongAdder skippedBlobs = new LongAdder();
    final LongAdder skippedTuples = new LongAdder();
    final LongAdder malformedMessages = new LongAdder();
    final LongAdder malformedRecords = new LongAdder();
    final LongAdder eventHubCommitFailures = new LongAdder();

    private final Metrics registry;

    FlowLogMetrics(String connector, String partitions, BlobTracker tracker) {
        MetricConfig config = new MetricConfig().tags(Map.of("connector", connector, "partitions", partitions));
        registry = new Metrics(config, List.of(new JmxReporter()), Time.SYSTEM, new KafkaMetricsContext(DOMAIN));
        registry.addMetric(registry.metricName("oldest-unfinished-event-age-ms", GROUP,
                "Age in milliseconds of the oldest accepted Event Hubs event still being processed"),
                (Gauge<Long>) (ignored, now) -> tracker.oldestUnfinishedAgeMs(now));
        counter("blob-read-retries-total", "Blob reads rescheduled after a storage error", blobReadRetries::sum);
        counter("skipped-blobs-total", "Blob reads skipped because the blob was missing or malformed", skippedBlobs::sum);
        counter("skipped-tuples-total", "Malformed flow tuples skipped in OCSF mode", skippedTuples::sum);
        counter("malformed-event-messages-total", "Event Hubs messages with invalid JSON", malformedMessages::sum);
        counter("malformed-records-total", "Azure records with invalid JSON, structure or timestamps", malformedRecords::sum);
        counter("eventhub-commit-failures-total", "Failed attempts to commit Event Hubs offsets",
                eventHubCommitFailures::sum);
    }

    private void counter(String name, String description, LongSupplier value) {
        registry.addMetric(registry.metricName(name, GROUP, description), (Gauge<Long>) (config, now) -> value.getAsLong());
    }

    @Override
    public void close() {
        registry.close();
    }
}
