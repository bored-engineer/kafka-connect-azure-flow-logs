package com.github.boredengineer.kafka.connect.azure.flowlogs;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.HexFormat;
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
 * @param checkedThrough end of the record whose blocks must match, even when only some of its flows were emitted
 * @param blockPrefix fingerprint of the block IDs and sizes through {@code checkedThrough}
 * @param snapshotSize total blob size at the time the offset was read
 * @param etag        ETag at the time the offset was read, for detecting same-size rewrites with reused block IDs
 */
public record BlobPosition(
        long position, int blockCount, String lastBlockId, int flows,
        long checkedThrough, String blockPrefix, long snapshotSize, String etag) {

    static final String OFFSET_POSITION = "position";
    static final String OFFSET_BLOCKS = "blocks";
    static final String OFFSET_BLOCK_ID = "blockId";
    static final String OFFSET_FLOWS = "flows";
    private static final String OFFSET_CHECKED_THROUGH = "checkedThrough";
    private static final String OFFSET_BLOCK_PREFIX = "blockPrefix";
    private static final String OFFSET_SNAPSHOT_SIZE = "snapshotSize";
    private static final String OFFSET_ETAG = "etag";

    public static final BlobPosition START = new BlobPosition(0, 0, null, 0);

    public BlobPosition(long position, int blockCount, String lastBlockId, int flows) {
        this(position, blockCount, lastBlockId, flows, position, null, 0, null);
    }

    /** Computes the block bookkeeping for a byte position within the given committed block list. */
    static BlobPosition at(long position, BlobStore.BlockList snapshot, long snapshotSize) {
        List<BlockInfo> blocks = snapshot.blocks();
        int count = 0;
        long end = 0;
        for (BlockInfo block : blocks) {
            long next = end + block.size();
            if (next > position) break;
            end = next;
            count++;
        }
        return new BlobPosition(position, count, count == 0 ? null : blocks.get(count - 1).id(), 0,
                position, fingerprint(position, blocks), snapshotSize, snapshot.etag());
    }

    BlobPosition withFlows(int flows, BlobPosition recordEnd) {
        return new BlobPosition(position, blockCount, lastBlockId, flows,
                recordEnd.checkedThrough, recordEnd.blockPrefix, recordEnd.snapshotSize, recordEnd.etag);
    }

    /**
     * Whether this position is still meaningful for the given committed block list, i.e. the blob has
     * only grown (blocks inserted after our position) rather than having been replaced.
     */
    boolean isConsistentWith(BlobStore.BlockList snapshot, long totalSize) {
        if (etag != null && snapshot.etag() != null && snapshotSize == totalSize && !etag.equals(snapshot.etag())) {
            return false;
        }
        List<BlockInfo> blocks = snapshot.blocks();
        if (blockPrefix != null) {
            return checkedThrough >= position && blockPrefix.equals(fingerprint(checkedThrough, blocks));
        }
        // An older partial offset identifies only the blocks before the record. Replay to avoid skipping flows.
        if (flows != 0) return false;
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

    private static String fingerprint(long through, List<BlockInfo> blocks) {
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        long end = 0;
        for (BlockInfo block : blocks) {
            if (end >= through) break;
            // Azure block IDs are Base64, so neither separator can occur in an ID.
            String entry = block.id() + ":" + block.size() + "\n";
            digest.update(entry.getBytes(StandardCharsets.UTF_8));
            end += block.size();
        }
        return end < through ? null : HexFormat.of().formatHex(digest.digest());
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
        if (blockPrefix != null) {
            offset.put(OFFSET_CHECKED_THROUGH, checkedThrough);
            offset.put(OFFSET_BLOCK_PREFIX, blockPrefix);
        }
        if (etag != null) {
            offset.put(OFFSET_SNAPSHOT_SIZE, snapshotSize);
            offset.put(OFFSET_ETAG, etag);
        }
        return offset;
    }

    static BlobPosition fromOffset(Map<String, ?> offset) {
        if (offset == null) return START;
        Object position = offset.get(OFFSET_POSITION);
        Object blocks = offset.get(OFFSET_BLOCKS);
        Object blockId = offset.get(OFFSET_BLOCK_ID);
        Object flows = offset.get(OFFSET_FLOWS);
        Object checkedThrough = offset.get(OFFSET_CHECKED_THROUGH);
        Object blockPrefix = offset.get(OFFSET_BLOCK_PREFIX);
        Object snapshotSize = offset.get(OFFSET_SNAPSHOT_SIZE);
        Object etag = offset.get(OFFSET_ETAG);
        if (!(position instanceof Number)) return START;
        return new BlobPosition(
                ((Number) position).longValue(),
                blocks instanceof Number ? ((Number) blocks).intValue() : 0,
                blockId instanceof String ? (String) blockId : null,
                flows instanceof Number ? ((Number) flows).intValue() : 0,
                checkedThrough instanceof Number ? ((Number) checkedThrough).longValue() : ((Number) position).longValue(),
                blockPrefix instanceof String ? (String) blockPrefix : null,
                snapshotSize instanceof Number ? ((Number) snapshotSize).longValue() : 0,
                etag instanceof String ? (String) etag : null);
    }
}
