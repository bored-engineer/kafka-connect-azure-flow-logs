package com.github.boredengineer.kafka.connect.azure.flowlogs;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** Fingerprints prefixes independently of how the bytes were split into range reads. */
final class BlobContentDigest {
    private static final int CHUNK_BYTES = 4096;
    private static final HexFormat HEX = HexFormat.of();

    private final MessageDigest sha256 = sha256();
    private final byte[] tail = new byte[CHUNK_BYTES];
    private byte[] chain = new byte[0];
    private int tailSize;

    void update(byte[] bytes, int offset, int length) {
        while (length > 0) {
            int count = Math.min(length, tail.length - tailSize);
            System.arraycopy(bytes, offset, tail, tailSize, count);
            offset += count;
            length -= count;
            tailSize += count;
            if (tailSize == tail.length) {
                chain = hashTail();
                tailSize = 0;
            }
        }
    }

    String value() {
        return HEX.formatHex(tailSize == 0 ? chain : hashTail());
    }

    BlobContentDigest copy() {
        BlobContentDigest copy = new BlobContentDigest();
        copy.chain = chain; // Full chunk hashes are immutable.
        copy.tailSize = tailSize;
        System.arraycopy(tail, 0, copy.tail, 0, tailSize);
        return copy;
    }

    static String hash(byte[] bytes, int offset, int length) {
        MessageDigest digest = sha256();
        digest.update(bytes, offset, length);
        return HEX.formatHex(digest.digest());
    }

    private byte[] hashTail() {
        sha256.update(chain);
        sha256.update(tail, 0, tailSize);
        return sha256.digest();
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
