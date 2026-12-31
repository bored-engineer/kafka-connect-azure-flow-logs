package com.github.boredengineer.kafka.connect.azure.flowlogs;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** In-memory block blobs that behave like the ones Network Watcher writes. */
final class FakeBlobStore implements BlobStore {

    record Block(String id, byte[] data) {}

    private record Blob(int version, List<Block> blocks) {}

    private final Map<BlobRef, Blob> blobs = new ConcurrentHashMap<>();
    volatile RuntimeException failure;
    volatile Runnable beforeRead = () -> {};
    volatile int reads;
    volatile long downloadedBytes;

    /** Put Block List, returning the new size of the blob. */
    synchronized long commit(BlobRef blob, String... blocks) {
        return commit(blob, false, blocks);
    }

    synchronized long replaceWithSameBlockIds(BlobRef blob, String... blocks) {
        return commit(blob, true, blocks);
    }

    private long commit(BlobRef blob, boolean reuseIds, String... blocks) {
        Blob old = blobs.get(blob);
        List<Block> list = new ArrayList<>();
        for (int i = 0; i < blocks.length; i++) {
            byte[] data = blocks[i].getBytes(StandardCharsets.UTF_8);
            String id = reuseIds && i < old.blocks.size() ? old.blocks.get(i).id
                    : "block-" + i + "-" + Arrays.hashCode(data);
            list.add(new Block(id, data));
        }
        blobs.put(blob, new Blob(old == null ? 1 : old.version + 1, list));
        return list.stream().mapToLong(b -> b.data.length).sum();
    }

    /** Commits a flow log blob holding these records, one block each. */
    long commitRecords(BlobRef blob, List<String> records) {
        List<String> blocks = new ArrayList<>();
        blocks.add("{\"records\":[");
        for (int i = 0; i < records.size(); i++) blocks.add((i == 0 ? "" : ",") + records.get(i));
        blocks.add("]}");
        return commit(blob, blocks.toArray(String[]::new));
    }

    void delete(BlobRef blob) {
        blobs.remove(blob);
    }

    private Blob get(BlobRef ref) {
        if (failure != null) throw failure;
        Blob blob = blobs.get(ref);
        if (blob == null) throw new BlobNotFoundException("not found", null);
        return blob;
    }

    @Override
    public BlockList committedBlocks(BlobRef ref) {
        Blob blob = get(ref);
        return new BlockList("v" + blob.version,
                blob.blocks.stream().map(b -> new BlockInfo(b.id, b.data.length)).toList());
    }

    @Override
    public byte[] read(BlobRef ref, long offset, long count, String etag) {
        beforeRead.run();
        Blob blob = get(ref);
        if (!etag.equals("v" + blob.version)) throw new BlobChangedException("changed", null);
        reads++;
        downloadedBytes += count;
        java.io.ByteArrayOutputStream all = new java.io.ByteArrayOutputStream();
        blob.blocks.forEach(b -> all.writeBytes(b.data));
        return Arrays.copyOfRange(all.toByteArray(), (int) offset, (int) Math.min(offset + count, all.size()));
    }
}
