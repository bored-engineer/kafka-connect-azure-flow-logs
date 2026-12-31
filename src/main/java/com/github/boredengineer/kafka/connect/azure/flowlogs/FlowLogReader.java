package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;

/**
 * Reads the flow log records committed to a blob since a given {@link BlobPosition}.
 *
 * <p>Checkpoints are verified against the committed block list. Range reads are conditional on
 * the snapshot's ETag.
 */
final class FlowLogReader {

    private static final Logger log = LoggerFactory.getLogger(FlowLogReader.class);
    private static final JsonFactory JSON = new JsonFactory();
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

    static final class MalformedRecordException extends FlowLogFormatException {
        MalformedRecordException(long offset, IOException cause) {
            super("Invalid Azure JSON record at byte " + offset, cause);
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
        String etag = blockList.etag();
        long total = blockList.totalSize();
        boolean sameSnapshot = etag != null && !etag.isEmpty() && etag.equals(from.etag());
        boolean validated = sameSnapshot && from.validated();
        if (sameSnapshot && from.atFooter() && from.position() >= 0 && from.position() <= total
                && (!failOnMalformed || validated)) {
            return new ReadResult(List.of(), from, false);
        }

        BlobPosition start = from;
        if (start.position() < 0 || start.position() > total
                || !start.blocksMatch(blockList.blocks())) {
            log.warn("Blocks before byte {} of blob {} changed, re-reading from the start", from.position(), blob);
            start = BlobPosition.START;
        }

        if (failOnMalformed && !validated) {
            validateSnapshot(blob, etag, total);
            validated = true;
        }
        if (total <= start.position()) {
            return new ReadResult(List.of(), start, false);
        }

        long available = total - start.position();
        long count = Math.min(available, maxBytes);
        byte[] bytes = download(blob, etag, start.position(), count);
        FlowLogParser.Result parsed = FlowLogParser.parse(bytes, start.position());
        boolean more = count < available && !parsed.footer();
        if (more && parsed.position() == start.position()) {
            throw new ReadLimitException(start.position(), maxBytes);
        }
        BlobPosition next = BlobPosition.at(parsed.position(), blockList, validated, parsed.footer());
        List<FlowLogRecord> records = new ArrayList<>(parsed.records().size());
        for (FlowLogParser.Span span : parsed.records()) {
            int offset = Math.toIntExact(span.start() - start.position());
            BlobPosition before = BlobPosition.at(span.start(), blockList, validated, false);
            if (offset == 0 && start.flows() > 0 && start.recordDigest() != null
                    && start.recordDigest().equals(BlobContentDigest.hash(bytes, offset, span.length()))) {
                before = before.withFlows(start.flows(), start.recordDigest());
            }
            BlobPosition after = span.end() == parsed.position() ? next
                    : BlobPosition.at(span.end(), blockList, validated, false);
            records.add(new FlowLogRecord(bytes, offset, span.length(), before, after));
        }
        return new ReadResult(records, next, more);
    }

    private byte[] download(BlobRef blob, String etag, long offset, long count) {
        byte[] bytes = store.read(blob, offset, count, etag);
        if (bytes.length != count) {
            throw new BlobStore.BlobChangedException("Expected " + count + " bytes at offset " + offset
                    + " of " + blob + " but read " + bytes.length, null);
        }
        return bytes;
    }

    private void validateSnapshot(BlobRef blob, String etag, long size) {
        try (JsonParser parser = JSON.createParser(new SnapshotStream(blob, etag, size))) {
            if (parser.nextToken() != JsonToken.START_OBJECT || parser.nextToken() != JsonToken.FIELD_NAME
                    || !"records".equals(parser.currentName()) || parser.nextToken() != JsonToken.START_ARRAY) {
                throw new FlowLogFormatException("Expected an object containing a records array");
            }
            JsonToken token;
            while ((token = parser.nextToken()) == JsonToken.START_OBJECT) {
                long offset = parser.currentTokenLocation().getByteOffset();
                try {
                    parser.skipChildren();
                } catch (IOException e) {
                    throw new MalformedRecordException(offset, e);
                }
            }
            if (token != JsonToken.END_ARRAY || parser.nextToken() != JsonToken.END_OBJECT || parser.nextToken() != null) {
                throw new FlowLogFormatException("Expected the end of the records array and its enclosing object");
            }
        } catch (IOException e) {
            throw new FlowLogFormatException("Invalid JSON in the committed blob", e);
        }
    }

    private final class SnapshotStream extends InputStream {
        private final BlobRef blob;
        private final String etag;
        private final long size;
        private byte[] bytes = new byte[0];
        private int index;
        private long next;

        SnapshotStream(BlobRef blob, String etag, long size) {
            this.blob = blob;
            this.etag = etag;
            this.size = size;
        }

        private boolean availableBytes() {
            if (index < bytes.length) return true;
            if (next == size) return false;
            bytes = download(blob, etag, next, Math.min(Math.min(maxBytes, 64 * 1024), size - next));
            next += bytes.length;
            index = 0;
            return true;
        }

        @Override
        public int read() {
            return availableBytes() ? Byte.toUnsignedInt(bytes[index++]) : -1;
        }

        @Override
        public int read(byte[] target, int offset, int length) {
            if (length == 0) return 0;
            if (!availableBytes()) return -1;
            int count = Math.min(length, bytes.length - index);
            System.arraycopy(bytes, index, target, offset, count);
            index += count;
            return count;
        }
    }
}
