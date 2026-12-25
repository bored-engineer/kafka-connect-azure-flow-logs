package com.github.boredengineer.kafka.connect.azure.flowlogs;

import java.util.List;

/** The subset of Blob Storage operations the connector needs; abstracted for testing. */
public interface BlobStore extends AutoCloseable {

    /** The committed block list of a block blob together with the ETag it was observed at. */
    record BlockList(String etag, List<BlockInfo> blocks) {
        public long totalSize() {
            long total = 0;
            for (BlockInfo b : blocks) total += b.size();
            return total;
        }
    }

    /**
     * Returns the committed block list (Get Block List, {@code blocklisttype=committed}).
     *
     * @throws BlobNotFoundException if the blob no longer exists
     */
    BlockList committedBlocks(BlobRef blob);

    /**
     * Reads {@code count} bytes starting at {@code offset}, conditional on the blob still having ETag
     * {@code etag}.
     *
     * @throws BlobNotFoundException if the blob no longer exists
     * @throws BlobChangedException  if the blob was re-committed since {@code etag} was observed
     */
    byte[] read(BlobRef blob, long offset, long count, String etag);

    @Override
    default void close() {}

    class BlobNotFoundException extends RuntimeException {
        public BlobNotFoundException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    class BlobChangedException extends RuntimeException {
        public BlobChangedException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
