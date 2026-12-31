package com.github.boredengineer.kafka.connect.azure.flowlogs;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

/** SHA-256 fingerprints for committed block metadata and individual OCSF source records. */
final class BlobContentDigest {
    private static final HexFormat HEX = HexFormat.of();

    private BlobContentDigest() {}

    static String blocks(List<BlockInfo> blocks, int count) {
        MessageDigest digest = sha256();
        for (int i = 0; i < count; i++) {
            BlockInfo block = blocks.get(i);
            byte[] id = block.id().getBytes(StandardCharsets.UTF_8);
            digest.update((id.length + ":").getBytes(StandardCharsets.US_ASCII));
            digest.update(id);
            digest.update(("=" + block.size() + "\n").getBytes(StandardCharsets.US_ASCII));
        }
        return HEX.formatHex(digest.digest());
    }

    static String hash(byte[] bytes, int offset, int length) {
        MessageDigest digest = sha256();
        digest.update(bytes, offset, length);
        return HEX.formatHex(digest.digest());
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
