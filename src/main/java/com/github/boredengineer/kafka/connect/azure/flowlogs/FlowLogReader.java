package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads the flow log records committed to a blob since a given {@link BlobPosition}.
 *
 * <p>Range reads are conditional on the snapshot's ETag. A new ETag requires rechecking the bytes
 * before the checkpoint because Azure can commit different bytes under the same block ID.
 */
final class FlowLogReader {

    private static final Logger log = LoggerFactory.getLogger(FlowLogReader.class);
    private static final JsonFactory JSON = new JsonFactory();
    private static final int MAX_ATTEMPTS = 3;
    private static final int MAX_CACHED_PREFIXES = 64;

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

    private record CachedPrefix(String etag, long position, BlobContentDigest digest) {}

    private final BlobStore store;
    private final int maxBytes;
    private final boolean failOnMalformed;
    private final Map<BlobRef, CachedPrefix> prefixes = new LinkedHashMap<>(16, 0.75f, true);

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
        BlobPosition start = from;
        if (start.position() < 0 || start.position() > total
                || (start.contentDigest() == null && !start.legacyBlocksMatch(blockList.blocks()))) {
            start = BlobPosition.START;
        }
        BlobContentDigest digest = prefix(blob, etag, start.position());
        if (start.contentDigest() != null && !start.contentDigest().equals(digest.value())) {
            start = BlobPosition.START;
            digest = new BlobContentDigest();
        }
        if (start != from) {
            log.warn("Content before byte {} of blob {} changed, re-reading from the start", from.position(), blob);
        }

        boolean validated = etag != null && etag.equals(from.etag()) && from.validated();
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
        List<FlowLogRecord> records = new ArrayList<>(parsed.records().size());
        int cursor = 0;
        for (FlowLogParser.Span span : parsed.records()) {
            int offset = Math.toIntExact(span.start() - start.position());
            digest.update(bytes, cursor, offset - cursor);
            BlobPosition before = BlobPosition.at(span.start(), blockList, digest.value(), validated);
            if (offset == 0 && start.flows() > 0 && start.recordDigest() != null
                    && start.recordDigest().equals(BlobContentDigest.hash(bytes, offset, span.length()))) {
                before = before.withFlows(start.flows(), start.recordDigest());
            }
            digest.update(bytes, offset, span.length());
            cursor = offset + span.length();
            BlobPosition after = BlobPosition.at(span.end(), blockList, digest.value(), validated);
            records.add(new FlowLogRecord(bytes, offset, span.length(), before, after));
        }
        digest.update(bytes, cursor, Math.toIntExact(parsed.position() - start.position()) - cursor);
        BlobPosition next = BlobPosition.at(parsed.position(), blockList, digest.value(), validated);
        if (etag != null) {
            synchronized (prefixes) {
                prefixes.put(blob, new CachedPrefix(etag, next.position(), digest));
                if (prefixes.size() > MAX_CACHED_PREFIXES) prefixes.remove(prefixes.keySet().iterator().next());
            }
        }
        return new ReadResult(records, next, more);
    }

    private BlobContentDigest prefix(BlobRef blob, String etag, long position) {
        synchronized (prefixes) {
            CachedPrefix cached = prefixes.get(blob);
            if (cached != null && cached.position() == position && cached.etag().equals(etag)) {
                return cached.digest().copy();
            }
        }
        BlobContentDigest digest = new BlobContentDigest();
        for (long offset = 0; offset < position; ) {
            byte[] bytes = download(blob, etag, offset, Math.min(maxBytes, position - offset));
            digest.update(bytes, 0, bytes.length);
            offset += bytes.length;
        }
        return digest;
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
