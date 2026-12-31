package com.github.boredengineer.kafka.connect.azure.flowlogs;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FlowLogReaderTest {

    private static final BlobRef BLOB = BlobRef.parse("https://acct.blob.core.windows.net/c/PT1H.json");
    private static final String A = "{\"n\":1,\"s\":\"]}{\\\"\\\\\"}";
    private static final String B = "{\"n\":2,\"x\":[{\"é\":\"ü\"}]}";
    private static final String C = "{\"n\":3}";

    private final FakeBlobStore store = new FakeBlobStore();
    private final FlowLogReader reader = new FlowLogReader(store, 1 << 20);

    private static List<String> text(FlowLogReader.ReadResult result) {
        return result.records().stream()
                .map(r -> new String(r.buffer(), r.offset(), r.length(), StandardCharsets.UTF_8)).toList();
    }

    @Test
    void readsOnlyWhatIsNew() {
        store.commitRecords(BLOB, List.of());
        FlowLogReader.ReadResult empty = reader.read(BLOB, BlobPosition.START);
        assertEquals(List.of(), text(empty));

        store.commitRecords(BLOB, List.of(A));
        FlowLogReader.ReadResult first = reader.read(BLOB, empty.next());
        assertEquals(List.of(A), text(first));

        store.commitRecords(BLOB, List.of(A, B, C));
        assertEquals(List.of(B, C), text(reader.read(BLOB, first.next())));
    }

    @Test
    void downloadsOnlyTheSuffixAfterRestart() {
        store.commitRecords(BLOB, List.of(A));
        BlobPosition position = BlobPosition.fromOffset(reader.read(BLOB, BlobPosition.START).next().toOffset());
        long initialBytes = store.downloadedBytes;
        FlowLogReader restarted = new FlowLogReader(store, 1 << 20);
        assertEquals(List.of(), text(restarted.read(BLOB, position)));
        assertEquals(1, store.reads);

        store.commitRecords(BLOB, List.of(A, B));
        assertEquals(List.of(B), text(restarted.read(BLOB, position)));
        assertEquals(2, store.reads);
        assertEquals(("," + B + "]}").getBytes(StandardCharsets.UTF_8).length, store.downloadedBytes - initialBytes);
    }

    @Test
    void upgradesLegacyOffsetsAtBlockBoundariesWithoutDownloadingThePrefix() {
        store.commitRecords(BLOB, List.of(A));
        var offset = reader.read(BLOB, BlobPosition.START).next().toOffset();
        offset.remove("blocksDigest");
        offset.remove("atFooter");
        offset.put("contentDigest", "old byte fingerprint");
        store.commitRecords(BLOB, List.of(A, B));
        FlowLogReader.ReadResult result = reader.read(BLOB, BlobPosition.fromOffset(offset));
        assertEquals(List.of(B), text(result));
        assertEquals(2, store.reads);
        assertTrue(result.next().toOffset().containsKey("blocksDigest"));
        assertFalse(result.next().toOffset().containsKey("contentDigest"));
    }

    @Test
    void checksTheBlockContainingAMidBlockOffset() {
        store.commit(BLOB, "{\"records\":[", A + "," + C, "]}");
        BlobPosition position = reader.read(BLOB, BlobPosition.START).records().get(0).after();
        assertEquals(2, position.blockCount());
        assertEquals(List.of(C), text(reader.read(BLOB, position)));
        store.commit(BLOB, "{\"records\":[", B + "," + C, "]}");
        assertEquals(List.of(B, C), text(reader.read(BLOB, position)));
    }

    @Test
    void resumesAfterAnyRecordThroughAStoredOffset() {
        store.commitRecords(BLOB, List.of(A, B, C));
        FlowLogReader.FlowLogRecord first = reader.read(BLOB, BlobPosition.START).records().get(0);
        BlobPosition restored = BlobPosition.fromOffset(first.after().toOffset());
        assertEquals(List.of(B, C), text(reader.read(BLOB, restored)));
    }

    @Test
    void splitsLargeReadsButNeverRecords() {
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 50; i++) expected.add("{\"n\":\"" + "x".repeat(i * 7) + "\"}");
        store.commitRecords(BLOB, expected);
        for (int maxBytes : new int[] {351, 400, 1000}) {
            FlowLogReader small = new FlowLogReader(store, maxBytes);
            List<String> actual = new ArrayList<>();
            BlobPosition position = BlobPosition.START;
            FlowLogReader.ReadResult result;
            do {
                result = small.read(BLOB, position);
                actual.addAll(text(result));
                position = result.next();
            } while (result.more());
            assertEquals(expected, actual, "maxBytes=" + maxBytes);
        }
    }

    @Test
    void readsARecordExactlyAsLargeAsTheLimit() {
        int limit = 64;
        String record = "{\"data\":\"" + "x".repeat(limit - 11) + "\"}";
        assertEquals(limit, record.length());
        store.commitRecords(BLOB, List.of(A, record));
        FlowLogReader small = new FlowLogReader(store, limit);

        FlowLogReader.ReadResult first = small.read(BLOB, BlobPosition.START);
        assertEquals(List.of(A), text(first));
        FlowLogReader.ReadResult second = small.read(BLOB, first.next());
        assertEquals(List.of(record), text(second));
        assertTrue(second.more());
        assertFalse(small.read(BLOB, second.next()).more());
    }

    @Test
    void strictValidationAcceptsAFooterSplitAcrossRanges() {
        String record = "{\"data\":\"" + "x".repeat(40) + "\"}";
        store.commitRecords(BLOB, List.of(record));
        FlowLogReader.ReadResult result = new FlowLogReader(store, 64, true).read(BLOB, BlobPosition.START);
        assertEquals(List.of(record), text(result));
        assertFalse(result.more());
    }

    @Test
    void stopsAtTheReadLimitForAnOversizedRecord() {
        store.commitRecords(BLOB, List.of(A, "{\"data\":\"" + "x".repeat(300) + "\"}"));
        FlowLogReader small = new FlowLogReader(store, 64);
        FlowLogReader.ReadResult first = small.read(BLOB, BlobPosition.START);
        assertEquals(List.of(A), text(first));
        assertThrows(FlowLogReader.ReadLimitException.class, () -> small.read(BLOB, first.next()));
        assertEquals(2, store.reads);
    }

    @Test
    void startsOverWhenTheBlobWasReplaced() {
        store.commitRecords(BLOB, List.of(A, B));
        BlobPosition position = reader.read(BLOB, BlobPosition.START).next();
        store.commitRecords(BLOB, List.of(C));
        assertEquals(List.of(C), text(reader.read(BLOB, position)));
    }

    @Test
    void detectsAnEarlierChangedBlockEvenWhenTheLastReadBlockMatches() {
        store.commitRecords(BLOB, List.of(A, C));
        BlobPosition position = BlobPosition.fromOffset(reader.read(BLOB, BlobPosition.START).next().toOffset());
        String replacement = A.replace("1", "4");
        store.commitRecords(BLOB, List.of(replacement, C, B));
        assertEquals(List.of(replacement, C, B), text(reader.read(BLOB, position)));
    }

    @Test
    void retriesWhenTheBlobGrowsDuringARead() {
        store.commitRecords(BLOB, List.of(A));
        AtomicInteger calls = new AtomicInteger();
        store.beforeRead = () -> {
            if (calls.getAndIncrement() == 0) store.commitRecords(BLOB, List.of(A, B));
        };
        FlowLogReader.ReadResult result = reader.read(BLOB, BlobPosition.START);
        assertEquals(List.of(A, B), text(result));
        assertFalse(result.more());
        assertEquals(2, calls.get());
    }

    @Test
    void rejectsOtherContent() {
        store.commit(BLOB, "hello");
        assertThrows(FlowLogFormatException.class, () -> reader.read(BLOB, BlobPosition.START));
        assertTrue(assertThrows(FlowLogFormatException.class, () -> FlowLogParser.parse("{\"records\":[1]}"
                .getBytes(StandardCharsets.UTF_8), 0)).getMessage().contains("offset 12"));
    }
}
