package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.azure.storage.blob.BlobUrlParts;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Canonical identity of a blob, independent of how its URL happened to be encoded in an event.
 *
 * @param serviceEndpoint e.g. {@code https://account.blob.core.windows.net}
 * @param account         storage account name
 * @param container       container name
 * @param blobName        decoded blob name
 * @param url             the URL as reported by the event (used for logging / record metadata)
 */
public record BlobRef(String serviceEndpoint, String account, String container, String blobName, String url) {

    static final String PARTITION_ACCOUNT = "account";
    static final String PARTITION_CONTAINER = "container";
    static final String PARTITION_BLOB = "blob";

    public static BlobRef parse(String url) {
        BlobUrlParts parts = BlobUrlParts.parse(url);
        if (parts.getAccountName() == null || parts.getBlobContainerName() == null || parts.getBlobName() == null) {
            throw new IllegalArgumentException("not a blob URL: " + url);
        }
        String endpoint = parts.getScheme() + "://" + parts.getHost();
        if (!parts.getHost().startsWith(parts.getAccountName() + ".")) {
            // Azurite / emulator style: http://127.0.0.1:10000/account/container/blob
            endpoint = endpoint + "/" + parts.getAccountName();
        }
        return new BlobRef(endpoint, parts.getAccountName(), parts.getBlobContainerName(), parts.getBlobName(), url);
    }

    /**
     * The Kafka Connect source partition for this blob. Connect finds the offsets of a partition by its serialized
     * bytes, so the order must never change. That of {@link Map#of} differs in each JVM.
     */
    public Map<String, String> sourcePartition() {
        Map<String, String> partition = new LinkedHashMap<>();
        partition.put(PARTITION_ACCOUNT, account);
        partition.put(PARTITION_CONTAINER, container);
        partition.put(PARTITION_BLOB, blobName);
        return partition;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof BlobRef)) return false;
        BlobRef other = (BlobRef) o;
        return account.equals(other.account) && container.equals(other.container) && blobName.equals(other.blobName);
    }

    @Override
    public int hashCode() {
        return java.util.Objects.hash(account, container, blobName);
    }

    @Override
    public String toString() {
        return account + "/" + container + "/" + blobName;
    }
}
