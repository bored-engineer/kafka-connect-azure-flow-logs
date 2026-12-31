package com.github.boredengineer.kafka.connect.azure.flowlogs;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The stored source offset for a blob. A partial OCSF offset identifies both the bytes preceding the
 * Azure record and the record whose first {@code flows} tuples have already been processed.
 */
public record BlobPosition(long position, int blockCount, String lastBlockId, int flows,
                           String etag, String blocksDigest, String recordDigest, boolean validated, boolean atFooter) {

    public static final BlobPosition START = new BlobPosition(0, 0, null, 0);

    public BlobPosition(long position, int blockCount, String lastBlockId, int flows) {
        this(position, blockCount, lastBlockId, flows, null, null, null, false, false);
    }

    static BlobPosition at(long position, BlobStore.BlockList snapshot, boolean validated, boolean atFooter) {
        List<BlockInfo> blocks = snapshot.blocks();
        int count = 0;
        long end = 0;
        for (BlockInfo block : blocks) {
            if (end >= position) break;
            end += block.size();
            count++;
        }
        return new BlobPosition(position, count, count == 0 ? null : blocks.get(count - 1).id(),
                0, snapshot.etag(), count == 0 ? null : BlobContentDigest.blocks(blocks, count), null, validated, atFooter);
    }

    BlobPosition withFlows(int flows, String recordDigest) {
        return new BlobPosition(position, blockCount, lastBlockId, flows, etag, blocksDigest, recordDigest, validated, false);
    }

    boolean blocksMatch(List<BlockInfo> blocks) {
        if (position == 0) return true;
        if (blockCount <= 0 || blockCount > blocks.size()) return false;
        long end = 0;
        for (int i = 0; i < blockCount; i++) {
            end += blocks.get(i).size();
        }
        if (end < position) return false;
        if (lastBlockId != null && !lastBlockId.equals(blocks.get(blockCount - 1).id())) return false;
        // Older offsets have only the count and last ID. Their byte digest is not a block digest.
        return blocksDigest == null || blocksDigest.equals(BlobContentDigest.blocks(blocks, blockCount));
    }

    Map<String, Object> toOffset() {
        Map<String, Object> offset = new HashMap<>();
        offset.put("position", position);
        offset.put("blocks", blockCount);
        if (lastBlockId != null) offset.put("blockId", lastBlockId);
        if (flows != 0) offset.put("flows", flows);
        if (etag != null) offset.put("etag", etag);
        if (blocksDigest != null) offset.put("blocksDigest", blocksDigest);
        if (recordDigest != null) offset.put("recordDigest", recordDigest);
        if (validated) offset.put("validated", true);
        if (atFooter) offset.put("atFooter", true);
        return offset;
    }

    static BlobPosition fromOffset(Map<String, ?> offset) {
        if (offset == null || !(offset.get("position") instanceof Number position)) return START;
        return new BlobPosition(position.longValue(),
                offset.get("blocks") instanceof Number blocks ? blocks.intValue() : 0,
                offset.get("blockId") instanceof String blockId ? blockId : null,
                offset.get("flows") instanceof Number flows ? flows.intValue() : 0,
                offset.get("etag") instanceof String etag ? etag : null,
                offset.get("blocksDigest") instanceof String digest ? digest : null,
                offset.get("recordDigest") instanceof String digest ? digest : null,
                Boolean.TRUE.equals(offset.get("validated")),
                Boolean.TRUE.equals(offset.get("atFooter")));
    }
}
