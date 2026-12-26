package com.github.boredengineer.kafka.connect.azure.flowlogs;

/** A notification awaiting durable output, before its transport may advance. */
interface NotificationReceipt {
    int partition();

    long sequence();

    byte[] payload();

    long timestamp();

    void complete();

    default boolean finished() {
        return false;
    }
}
