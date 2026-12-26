package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * A Blob Storage event, as forwarded to Event Hubs by Event Grid.
 *
 * @param position      where the event was read from
 * @param type          e.g. {@code Microsoft.Storage.BlobCreated}
 * @param url           blob URL, or null if the event carried none
 * @param timestamp     timestamp of the Event Hubs message, or a negative value if absent
 */
record BlobEvent(Position position, String type, String url, long timestamp) {

    static final String TYPE_BLOB_CREATED = "Microsoft.Storage.BlobCreated";

    private static final ObjectMapper MAPPER = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    /** Where an event was read from. {@code index} is its place in the message, which may hold several. */
    record Position(int partition, long offset, int index) implements Comparable<Position> {
        @Override
        public int compareTo(Position other) {
            int result = Integer.compare(partition, other.partition);
            if (result == 0) result = Long.compare(offset, other.offset);
            return result == 0 ? Integer.compare(index, other.index) : result;
        }
    }

    /** Parses a message: one event or an array of them, in the CloudEvents or the Event Grid schema. */
    static List<BlobEvent> parse(int partition, long offset, long timestamp, byte[] message) throws IOException {
        List<BlobEvent> events = new ArrayList<>();
        JsonNode root = message == null ? null : MAPPER.readTree(message);
        if (root == null) return events;
        for (JsonNode event : root.isArray() ? root : List.of(root)) {
            JsonNode data = event.path("data");
            events.add(new BlobEvent(
                    new Position(partition, offset, events.size()),
                    event.path(event.has("specversion") ? "type" : "eventType").asText(null),
                    data.path("url").asText(null),
                    timestamp));
        }
        return events;
    }
}
