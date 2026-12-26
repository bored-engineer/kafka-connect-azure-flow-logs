package com.github.boredengineer.kafka.connect.azure.flowlogs;

import reactor.core.publisher.Flux;

import java.util.List;

/** Event Hubs partition operations, with sequence numbers in the native AMQP sequence space. */
interface NativeEventHub extends AutoCloseable {
    record Bounds(long first, long last, boolean empty) {}
    record Event(long sequence, long timestamp, byte[] body) {}

    List<Integer> partitionIds();

    Bounds bounds(int partition);

    Flux<Event> receive(int partition, long nextSequence, long epoch);

    @Override
    default void close() {}
}
