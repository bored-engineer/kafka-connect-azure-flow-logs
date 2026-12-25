package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.azure.core.credential.TokenCredential;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.rest.Response;
import com.azure.core.util.Context;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.BlobErrorCode;
import com.azure.storage.blob.models.BlobRange;
import com.azure.storage.blob.models.BlobRequestConditions;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.blob.models.BlockListType;
import com.azure.storage.blob.options.BlockBlobListBlocksOptions;
import com.azure.storage.blob.specialized.BlockBlobClient;
import com.azure.storage.common.StorageSharedKeyCredential;

import java.io.ByteArrayOutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** {@link BlobStore} backed by the Azure Storage Blob SDK. Clients are cached per storage account. */
final class AzureBlobStore implements BlobStore {

    private final TokenCredential tokenCredential;
    private final String accountKey;
    private final String sasToken;
    private final Duration timeout;
    private final Map<String, BlobServiceClient> clients = new ConcurrentHashMap<>();

    AzureBlobStore(TokenCredential tokenCredential, String accountKey, String sasToken, Duration timeout) {
        this.tokenCredential = tokenCredential;
        this.accountKey = accountKey;
        this.sasToken = sasToken;
        this.timeout = timeout;
    }

    private BlockBlobClient client(BlobRef blob) {
        BlobServiceClient service = clients.computeIfAbsent(blob.serviceEndpoint(), endpoint -> {
            BlobServiceClientBuilder builder = new BlobServiceClientBuilder().endpoint(endpoint);
            if (sasToken != null) {
                builder.sasToken(sasToken);
            } else if (accountKey != null) {
                builder.credential(new StorageSharedKeyCredential(blob.account(), accountKey));
            } else {
                builder.credential(tokenCredential);
            }
            return builder.buildClient();
        });
        return service.getBlobContainerClient(blob.container()).getBlobClient(blob.blobName()).getBlockBlobClient();
    }

    @Override
    public BlockList committedBlocks(BlobRef blob) {
        try {
            Response<com.azure.storage.blob.models.BlockList> response = client(blob).listBlocksWithResponse(
                    new BlockBlobListBlocksOptions(BlockListType.COMMITTED), timeout, Context.NONE);
            String etag = response.getHeaders().getValue(HttpHeaderName.ETAG);
            List<com.azure.storage.blob.models.Block> committed = response.getValue().getCommittedBlocks();
            List<BlockInfo> blocks = new ArrayList<>(committed == null ? 0 : committed.size());
            if (committed != null) {
                for (com.azure.storage.blob.models.Block b : committed) {
                    blocks.add(new BlockInfo(b.getName(), b.getSizeLong()));
                }
            }
            return new BlockList(etag, blocks);
        } catch (BlobStorageException e) {
            throw translate(blob, e);
        }
    }

    @Override
    public byte[] read(BlobRef blob, long offset, long count, String etag) {
        if (count <= 0) return new byte[0];
        ByteArrayOutputStream out = new ByteArrayOutputStream((int) Math.min(count, 1 << 20));
        BlobRequestConditions conditions = new BlobRequestConditions();
        if (etag != null) conditions.setIfMatch(etag);
        try {
            client(blob).downloadStreamWithResponse(
                    out, new BlobRange(offset, count), null, conditions, false, timeout, Context.NONE);
        } catch (BlobStorageException e) {
            if (e.getStatusCode() == 416) {
                // Range starts past the end of the blob: nothing new.
                return new byte[0];
            }
            throw translate(blob, e);
        }
        return out.toByteArray();
    }

    private static RuntimeException translate(BlobRef blob, BlobStorageException e) {
        if (e.getStatusCode() == 404 || BlobErrorCode.BLOB_NOT_FOUND.equals(e.getErrorCode())
                || BlobErrorCode.CONTAINER_NOT_FOUND.equals(e.getErrorCode())) {
            return new BlobNotFoundException("blob not found: " + blob, e);
        }
        if (e.getStatusCode() == 412 || BlobErrorCode.CONDITION_NOT_MET.equals(e.getErrorCode())) {
            return new BlobChangedException("blob changed while reading: " + blob, e);
        }
        return e;
    }
}
