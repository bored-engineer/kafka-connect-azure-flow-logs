package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.github.boredengineer.kafka.connect.azure.flowlogs.BlobEvent.Position;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Tracks how far each blob has been read, and up to where the event hub's partitions may be committed.
 *
 * <p>An event only says "this blob grew", so several events may be satisfied by a single read. An event is
 * finished once its blob has been read to the end <em>and</em> every record emitted from that blob has
 * been delivered to Kafka. A partition is committed up to its first unfinished event, so that a crash
 * causes the event to be read again and the blob to be resumed from its last committed source offset.
 *
 * <p>Thread-safe: records are confirmed from the Kafka producer's callback thread.
 */
final class BlobTracker {

    private static final class State {
        BlobPosition position;
        BlobPosition lastEmitted;
        final Map<Integer, Position> events = new HashMap<>();
        int undelivered;
        boolean unread;
        long lastUsed;
    }

    private final Map<BlobRef, State> blobs = new HashMap<>();
    private final TreeMap<Position, Long> unfinished = new TreeMap<>();
    /** By partition, the offset after the last message that was consumed. */
    private final Map<Integer, Long> consumed = new HashMap<>();
    private int pendingBlobs;
    private final Set<BlobRef> pendingCheckpoints = new HashSet<>();

    synchronized boolean knows(BlobRef blob) {
        return blobs.containsKey(blob);
    }

    /** Starts tracking a blob from its last committed position. */
    synchronized void track(BlobRef blob, BlobPosition position, long now) {
        State state = new State();
        state.position = position;
        state.lastUsed = now;
        blobs.putIfAbsent(blob, state);
    }

    synchronized BlobPosition position(BlobRef blob) {
        return blobs.get(blob).position;
    }

    /** Registers an event and marks the blob as needing a read. */
    synchronized void received(BlobRef blob, Position event, long timestamp, long now) {
        State state = blobs.get(blob);
        if (state.events.isEmpty()) pendingBlobs++;
        // All notifications for a blob settle together. Only its earliest offset in each partition gates commits.
        Position first = state.events.computeIfAbsent(event.partition(), ignored -> event);
        unfinished.merge(first, timestamp < 0 ? now : Math.min(timestamp, now), Math::min);
        state.unread = true;
        state.lastUsed = now;
    }

    /** Notes that a message was consumed. To be called after its events were passed to {@link #received}. */
    synchronized void consumed(int partition, long offset) {
        consumed.put(partition, offset + 1);
    }

    /** Records the outcome of a read. {@code more} is whether the blob still has unread bytes. */
    synchronized void read(BlobRef blob, BlobPosition position, int records, boolean more) {
        State state = blobs.get(blob);
        state.position = position;
        state.undelivered += records;
        state.unread = more;
        settle(state);
    }

    /**
     * A record was split up, and this many of its parts are now also to be delivered. The record itself
     * remains undelivered, until {@link #delivered} is called for it once it was split up completely.
     */
    synchronized void split(BlobRef blob, int parts) {
        blobs.get(blob).undelivered += parts;
    }

    /** One record of the blob was delivered to Kafka (or deliberately dropped by the worker). */
    synchronized void delivered(BlobRef blob) {
        State state = blobs.get(blob);
        state.undelivered--;
        settle(state);
    }

    private void settle(State state) {
        if (state.undelivered == 0 && !state.unread && !state.events.isEmpty()) {
            state.events.values().forEach(unfinished::remove);
            state.events.clear();
            pendingBlobs--;
        }
    }

    synchronized int pendingBlobs() {
        return pendingBlobs;
    }

    /** A pull receipt must wait for the last emitted offset as well as Kafka delivery. */
    synchronized void emitted(BlobRef blob, BlobPosition offset) {
        State state = blobs.get(blob);
        state.lastEmitted = offset;
        pendingCheckpoints.add(blob);
    }

    synchronized int pendingCheckpoints() {
        return pendingCheckpoints.size();
    }

    synchronized Map<Map<String, String>, BlobRef> settledCheckpoints() {
        Map<Map<String, String>, BlobRef> result = new HashMap<>();
        for (BlobRef blob : pendingCheckpoints) {
            if (blobs.get(blob).events.isEmpty()) result.put(blob.sourcePartition(), blob);
        }
        return result;
    }

    synchronized void checkpointed(BlobRef blob, Map<String, Object> offset) {
        State state = blobs.get(blob);
        if (state.lastEmitted != null && state.lastEmitted.equals(BlobPosition.fromOffset(offset))) {
            state.lastEmitted = null;
            pendingCheckpoints.remove(blob);
        }
    }

    synchronized boolean durable(BlobRef blob) {
        State state = blobs.get(blob);
        return state == null || (state.events.isEmpty() && state.lastEmitted == null);
    }

    /** By partition, the offset to resume from after a restart. */
    synchronized Map<Integer, Long> committable() {
        Map<Integer, Long> offsets = new HashMap<>(consumed);
        offsets.replaceAll((partition, next) -> {
            Position first = unfinished.ceilingKey(new Position(partition, 0, 0));
            return first != null && first.partition() == partition ? first.offset() : next;
        });
        return offsets;
    }

    synchronized long oldestUnfinishedAgeMs(long now) {
        long oldest = unfinished.values().stream().mapToLong(Long::longValue).min().orElse(now);
        return Math.max(0, now - oldest);
    }

    /** Drops idle blobs. If one is seen again its position is reloaded from the committed source offset. */
    synchronized void evictIdleSince(long cutoff) {
        blobs.values().removeIf(state ->
                state.lastUsed < cutoff && state.events.isEmpty() && state.lastEmitted == null);
    }
}
