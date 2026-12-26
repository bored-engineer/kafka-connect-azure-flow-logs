package com.github.boredengineer.kafka.connect.azure.flowlogs;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * Reads the flow log records committed to a blob since a given {@link BlobPosition}.
 *
 * <p>On each call the committed block list is fetched, the stored position is validated against it (to
 * detect a blob that was deleted and re-created), and only the byte range covering blocks committed
 * after the position is downloaded, conditional on the block list's ETag so the bytes are guaranteed to
 * correspond to the block list we computed offsets from.
 */
final class FlowLogReader {

    private static final Logger log = LoggerFactory.getLogger(FlowLogReader.class);
    private static final int MAX_ATTEMPTS = 3;

    /**
     * A single flow log record and the positions around it. {@code before} says how many of its flow tuples
     * were already emitted.
     */
    record FlowLogRecord(byte[] buffer, int offset, int length, BlobPosition before, BlobPosition after) {}

    /**
     * @param records records found after the starting position, in blob order
     * @param next    position to resume from (may advance even without records, e.g. past the header)
     * @param more    whether the read stopped early because of the size limit
     */
    record ReadResult(List<FlowLogRecord> records, BlobPosition next, boolean more) {}

    static final class ReadLimitException extends RuntimeException {
        ReadLimitException(long offset, int maxBytes) {
            super("JSON at byte " + offset + " exceeds " + FlowLogSourceConfig.READ_MAX_BYTES + "=" + maxBytes
                    + "; increase the limit to resume");
        }
    }

    private final BlobStore store;
    private final int maxBytes;
    private final boolean failOnMalformed;

    /** @param maxBytes maximum size of one range read and of one complete record */
    FlowLogReader(BlobStore store, int maxBytes) {
        this(store, maxBytes, false);
    }

    FlowLogReader(BlobStore store, int maxBytes, boolean failOnMalformed) {
        this.store = store;
        this.maxBytes = maxBytes;
        this.failOnMalformed = failOnMalformed;
    }

    ReadResult read(BlobRef blob, BlobPosition from) {
        BlobStore.BlobChangedException last = null;
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            try {
                return readOnce(blob, from);
            } catch (BlobStore.BlobChangedException e) {
                // Another Put Block List landed between Get Block List and the download; just retry.
                log.debug("Blob {} changed during read (attempt {}), retrying", blob, attempt);
                last = e;
            }
        }
        throw last;
    }

    private ReadResult readOnce(BlobRef blob, BlobPosition from) {
        BlobStore.BlockList blockList = store.committedBlocks(blob);
        long total = blockList.totalSize();
        BlobPosition start = from;
        if (!start.isConsistentWith(blockList, total)) {
            log.warn("Stored position {} for blob {} cannot be verified against its committed block list ({} blocks, "
                    + "{} bytes); re-reading from the start",
                    from, blob, blockList.blocks().size(), total);
            start = BlobPosition.START;
        }

        if (total <= start.position()) {
            return new ReadResult(List.of(), start, false);
        }

        long available = total - start.position();
        long count = Math.min(available, maxBytes);
        byte[] bytes = store.read(blob, start.position(), count, blockList.etag());
        FlowLogParser.Result parsed = FlowLogParser.parse(bytes, start.position());
        boolean more = count < available && !parsed.footer();
        if (more && parsed.position() == start.position()) {
            throw new ReadLimitException(start.position(), maxBytes);
        }
        if (failOnMalformed && !more && !parsed.footer()) {
            throw new FlowLogFormatException("committed blob ends before the records array closes");
        }

        List<FlowLogRecord> records = new ArrayList<>(parsed.records().size());
        for (FlowLogParser.Span span : parsed.records()) {
            BlobPosition after = BlobPosition.at(span.end(), blockList, total);
            BlobPosition before = span.start() == start.position()
                    ? start : BlobPosition.at(span.start(), blockList, total);
            records.add(new FlowLogRecord(
                    bytes,
                    Math.toIntExact(span.start() - start.position()),
                    span.length(),
                    before,
                    after));
        }
        BlobPosition next = parsed.position() == start.position() ? start
                : BlobPosition.at(parsed.position(), blockList, total);
        return new ReadResult(records, next, more);
    }
}
