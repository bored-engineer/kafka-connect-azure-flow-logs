package com.github.boredengineer.kafka.connect.azure.flowlogs;

import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;

/** Converts Azure timestamps to epoch milliseconds accepted by the Kafka producer. */
final class FlowLogTimestamp {
    private FlowLogTimestamp() {}

    static long recordTime(String text) {
        long time;
        try {
            time = OffsetDateTime.parse(text).toInstant().toEpochMilli();
        } catch (DateTimeParseException | ArithmeticException e) {
            throw new IllegalArgumentException("Invalid record timestamp", e);
        }
        return nonNegative(time);
    }

    static long tupleTime(String text) {
        long time = nonNegative(Long.parseLong(text));
        // NSG logs typically use seconds and VNet logs use milliseconds.
        return time < 100_000_000_000L ? time * 1000 : time;
    }

    private static long nonNegative(long time) {
        if (time < 0) throw new IllegalArgumentException("Timestamp precedes the Unix epoch");
        return time;
    }
}
