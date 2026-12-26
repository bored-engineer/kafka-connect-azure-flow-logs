package com.github.boredengineer.kafka.connect.azure.flowlogs;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The stored source offset for a blob. A partial OCSF offset identifies both the bytes preceding the
 * Azure record and the record whose first {@code flows} tuples have already been processed.
 */
public record BlobPosition(long position, int blockCount, String lastBlockId, int flows,
                           String etag, String contentDigest, String recordDigest, boolean validated) {

    public static final BlobPosition START = new BlobPosition(0, 0, null, 0);

    public BlobPosition(long position, int blockCount, String lastBlockId, int flows) {
        this(position, blockCount, lastBlockId, flows, null, null, null, false);
    }

    static BlobPosition at(long position, BlobStore.BlockList snapshot, String contentDigest, boolean validated) {
        List<BlockInfo> blocks = snapshot.blocks();
        int count = 0;
        long end = 0;
        for (BlockInfo block : blocks) {
            long next = end + block.size();
            if (next > position) break;
            end = next;
            count++;
        }
        return new BlobPosition(position, count, count == 0 ? null : blocks.get(count - 1).id(),
                0, snapshot.etag(), contentDigest, null, validated);
    }

    BlobPosition withFlows(int flows, String recordDigest) {
        return new BlobPosition(position, blockCount, lastBlockId, flows, etag, contentDigest, recordDigest, validated);
    }

    /** The available block metadata for a checkpoint made before content fingerprints were stored. */
    boolean legacyBlocksMatch(List<BlockInfo> blocks) {
        if (blockCount < 0 || blockCount > blocks.size()) return false;
        long prefix = 0;
        for (int i = 0; i < blockCount; i++) {
            prefix += blocks.get(i).size();
        }
        return prefix <= position && (blockCount == 0 || Objects.equals(blocks.get(blockCount - 1).id(), lastBlockId));
    }

    Map<String, Object> toOffset() {
        Map<String, Object> offset = new HashMap<>();
        offset.put("position", position);
        offset.put("blocks", blockCount);
        if (lastBlockId != null) offset.put("blockId", lastBlockId);
        if (flows != 0) offset.put("flows", flows);
        if (etag != null) offset.put("etag", etag);
        if (contentDigest != null) offset.put("contentDigest", contentDigest);
        if (recordDigest != null) offset.put("recordDigest", recordDigest);
        if (validated) offset.put("validated", true);
        return offset;
    }

    static BlobPosition fromOffset(Map<String, ?> offset) {
        if (offset == null || !(offset.get("position") instanceof Number position)) return START;
        return new BlobPosition(position.longValue(),
                offset.get("blocks") instanceof Number blocks ? blocks.intValue() : 0,
                offset.get("blockId") instanceof String blockId ? blockId : null,
                offset.get("flows") instanceof Number flows ? flows.intValue() : 0,
                offset.get("etag") instanceof String etag ? etag : null,
                offset.get("contentDigest") instanceof String digest ? digest : null,
                offset.get("recordDigest") instanceof String digest ? digest : null,
                Boolean.TRUE.equals(offset.get("validated")));
    }
}
