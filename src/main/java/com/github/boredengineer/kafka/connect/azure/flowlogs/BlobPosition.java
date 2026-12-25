package com.github.boredengineer.kafka.connect.azure.flowlogs;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * How far into a blob we have consumed. Stored as the Kafka Connect source offset.
 *
 * @param position    absolute byte offset just after the last record emitted, or at the start of a record of
 *                    which only the first {@code flows} flow tuples were emitted
 * @param blockCount  number of committed blocks that lie entirely before {@code position}
 * @param lastBlockId id of block {@code blockCount - 1}, used to detect a blob being overwritten; null if
 *                    {@code blockCount == 0}
 * @param flows       how many flow tuples of the record at {@code position} were emitted. Only used by output
 *                    formats that split records up; others emit such a record again as a whole
 */
public record BlobPosition(long position, int blockCount, String lastBlockId, int flows) {

    static final String OFFSET_POSITION = "position";
    static final String OFFSET_BLOCKS = "blocks";
    static final String OFFSET_BLOCK_ID = "blockId";
    static final String OFFSET_FLOWS = "flows";

    public static final BlobPosition START = new BlobPosition(0, 0, null, 0);

    /** Computes the block bookkeeping for a byte position within the given committed block list. */
    static BlobPosition at(long position, List<BlockInfo> blocks) {
        int count = 0;
        long end = 0;
        for (BlockInfo block : blocks) {
            long next = end + block.size();
            if (next > position) break;
            end = next;
            count++;
        }
        return new BlobPosition(position, count, count == 0 ? null : blocks.get(count - 1).id(), 0);
    }

    BlobPosition withFlows(int flows) {
        return new BlobPosition(position, blockCount, lastBlockId, flows);
    }

    /**
     * Whether this position is still meaningful for the given committed block list, i.e. the blob has
     * only grown (blocks inserted after our position) rather than having been replaced.
     */
    boolean isConsistentWith(List<BlockInfo> blocks) {
        if (position == 0) return true;
        if (blockCount > blocks.size()) return false;
        long prefix = 0;
        for (int i = 0; i < blockCount; i++) {
            prefix += blocks.get(i).size();
        }
        if (prefix > position) return false;
        long total = prefix;
        for (int i = blockCount; i < blocks.size(); i++) {
            total += blocks.get(i).size();
        }
        if (position > total) return false;
        return blockCount == 0 || Objects.equals(blocks.get(blockCount - 1).id(), lastBlockId);
    }

    Map<String, Object> toOffset() {
        Map<String, Object> offset = new HashMap<>();
        offset.put(OFFSET_POSITION, position);
        offset.put(OFFSET_BLOCKS, blockCount);
        if (lastBlockId != null) {
            offset.put(OFFSET_BLOCK_ID, lastBlockId);
        }
        if (flows != 0) {
            offset.put(OFFSET_FLOWS, flows);
        }
        return offset;
    }

    static BlobPosition fromOffset(Map<String, ?> offset) {
        if (offset == null) return START;
        Object position = offset.get(OFFSET_POSITION);
        Object blocks = offset.get(OFFSET_BLOCKS);
        Object blockId = offset.get(OFFSET_BLOCK_ID);
        Object flows = offset.get(OFFSET_FLOWS);
        if (!(position instanceof Number)) return START;
        return new BlobPosition(
                ((Number) position).longValue(),
                blocks instanceof Number ? ((Number) blocks).intValue() : 0,
                blockId instanceof String ? (String) blockId : null,
                flows instanceof Number ? ((Number) flows).intValue() : 0);
    }
}
