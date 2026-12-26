package com.github.boredengineer.kafka.connect.azure.flowlogs;

/** Durable AMQP cursors and fencing epochs, separate from Kafka consumer-group offsets. */
interface AmqpCheckpointStore {
    record Cursor(long epoch, long nextSequence, String etag) {}

    Cursor claim(int partition, long initialSequence);

    Cursor save(int partition, Cursor cursor, long nextSequence);
}
