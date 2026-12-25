package com.github.boredengineer.kafka.connect.azure.flowlogs;

import java.util.ArrayList;
import java.util.List;

/**
 * Incremental parser for the Azure flow log blob layout.
 *
 * <p>Network Watcher writes NSG / VNet flow logs as hourly block blobs (PT1H.json) shaped like:
 *
 * <pre>
 *   {"records":[        &lt;- header block
 *   {...record...}      &lt;- one block per record, appended once a minute
 *   ,{...record...}
 *   ]}                  &lt;- footer block (always kept as the last committed block)
 * </pre>
 *
 * <p>Every minute a new record block is staged with Put Block and the blob is re-committed with Put
 * Block List, inserting the new block <em>before</em> the footer. Because all previous blocks keep their
 * byte offsets, the byte position just after the last fully-parsed record is a stable resume point.
 *
 * <p>The parser is deliberately tolerant: it does not rely on the one-record-per-block convention, it
 * simply scans for top-level JSON objects inside the {@code records} array, skipping separators and
 * stopping at the footer or at an incomplete trailing object.
 */
final class FlowLogParser {

    private static final byte[] RECORDS_FIELD = "\"records\"".getBytes(java.nio.charset.StandardCharsets.US_ASCII);

    private FlowLogParser() {}

    /** A single record, as absolute byte offsets within the blob ({@code end} is exclusive). */
    record Span(long start, long end) {
        int length() {
            return Math.toIntExact(end - start);
        }
    }

    /**
     * @param records  the complete records found
     * @param position absolute blob offset to resume parsing from next time
     * @param footer   whether the closing {@code ]} of the records array was reached
     */
    record Result(List<Span> records, long position, boolean footer) {}

    /**
     * Parses {@code buf}, which holds the blob bytes starting at absolute offset {@code base}.
     *
     * @throws FlowLogFormatException if the bytes are not shaped like a flow log blob
     */
    static Result parse(byte[] buf, long base) {
        int i = 0;
        long position = base;
        if (base == 0) {
            int afterHeader = matchHeader(buf);
            if (afterHeader < 0) {
                // Not enough bytes for the header yet.
                return new Result(List.of(), 0, false);
            }
            i = afterHeader;
            position = afterHeader;
        }

        List<Span> records = new ArrayList<>();
        boolean footer = false;
        while (true) {
            i = skipSeparators(buf, i);
            if (i >= buf.length) {
                break;
            }
            byte b = buf[i];
            if (b == ']') {
                footer = true;
                break;
            }
            if (b != '{') {
                throw new FlowLogFormatException(String.format(
                        "unexpected byte 0x%02x at blob offset %d, expected '{' or ']'", b & 0xff, base + i));
            }
            int end = findValueEnd(buf, i);
            if (end < 0) {
                // Incomplete trailing object; it will be picked up once more bytes are committed.
                break;
            }
            records.add(new Span(base + i, base + end));
            i = end;
            position = base + end;
        }
        return new Result(records, position, footer);
    }

    /** Returns the index just after {@code {"records":[}, -1 if incomplete, or throws if malformed. */
    static int matchHeader(byte[] buf) {
        int i = 0;
        // Optional UTF-8 BOM.
        if (buf.length >= 3 && (buf[0] & 0xff) == 0xEF && (buf[1] & 0xff) == 0xBB && (buf[2] & 0xff) == 0xBF) {
            i = 3;
        }
        i = skipWhitespace(buf, i);
        if (i >= buf.length) return -1;
        expect(buf, i, (byte) '{');
        i = skipWhitespace(buf, i + 1);
        for (byte want : RECORDS_FIELD) {
            if (i >= buf.length) return -1;
            expect(buf, i, want);
            i++;
        }
        i = skipWhitespace(buf, i);
        if (i >= buf.length) return -1;
        expect(buf, i, (byte) ':');
        i = skipWhitespace(buf, i + 1);
        if (i >= buf.length) return -1;
        expect(buf, i, (byte) '[');
        return i + 1;
    }

    private static void expect(byte[] buf, int i, byte want) {
        if (buf[i] != want) {
            throw new FlowLogFormatException(String.format(
                    "blob does not start with {\"records\":[ (unexpected byte 0x%02x at offset %d)", buf[i] & 0xff, i));
        }
    }

    private static int skipWhitespace(byte[] buf, int i) {
        while (i < buf.length && isWhitespace(buf[i])) i++;
        return i;
    }

    private static int skipSeparators(byte[] buf, int i) {
        while (i < buf.length && (buf[i] == ',' || isWhitespace(buf[i]))) i++;
        return i;
    }

    private static boolean isWhitespace(byte b) {
        return b == ' ' || b == '\n' || b == '\r' || b == '\t';
    }

    /**
     * Given {@code buf[start] == '{'}, returns the index just past the matching '}' or -1 if the object
     * is not complete within the buffer. String contents (including escaped quotes) are skipped. UTF-8
     * continuation bytes are always &gt;= 0x80 so they can never be mistaken for structural characters.
     */
    static int findValueEnd(byte[] buf, int start) {
        int depth = 0;
        boolean inString = false;
        boolean escaped = false;
        for (int j = start; j < buf.length; j++) {
            byte c = buf[j];
            if (inString) {
                if (escaped) {
                    escaped = false;
                } else if (c == '\\') {
                    escaped = true;
                } else if (c == '"') {
                    inString = false;
                }
                continue;
            }
            switch (c) {
                case '"':
                    inString = true;
                    break;
                case '{':
                case '[':
                    depth++;
                    break;
                case '}':
                case ']':
                    depth--;
                    if (depth == 0) {
                        return j + 1;
                    }
                    if (depth < 0) {
                        throw new FlowLogFormatException("unbalanced JSON at buffer index " + j);
                    }
                    break;
                default:
                    break;
            }
        }
        return -1;
    }
}
