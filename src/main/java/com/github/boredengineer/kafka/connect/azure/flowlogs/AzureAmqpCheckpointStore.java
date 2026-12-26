package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.azure.core.http.HttpHeaderName;
import com.azure.core.util.BinaryData;
import com.azure.core.util.Context;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobContainerClientBuilder;
import com.azure.storage.blob.models.BlobErrorCode;
import com.azure.storage.blob.models.BlobRequestConditions;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.blob.options.BlockBlobSimpleUploadOptions;
import com.azure.storage.blob.specialized.BlockBlobClient;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Locale;
import java.util.Map;

/** One conditionally updated checkpoint blob per consumer group and partition. */
final class AzureAmqpCheckpointStore implements AmqpCheckpointStore {
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final BinaryData EMPTY = BinaryData.fromBytes(new byte[0]);
    private static final String EPOCH = "epoch";
    private static final String NEXT_SEQUENCE = "nextsequence";
    private static final HttpHeaderName EPOCH_HEADER = HttpHeaderName.fromString("x-ms-meta-" + EPOCH);
    private static final HttpHeaderName SEQUENCE_HEADER = HttpHeaderName.fromString("x-ms-meta-" + NEXT_SEQUENCE);
    private final BlobContainerClient container;
    private final String prefix;

    AzureAmqpCheckpointStore(FlowLogSourceConfig config) {
        BlobContainerClientBuilder builder = new BlobContainerClientBuilder()
                .endpoint(config.getString(FlowLogSourceConfig.CHECKPOINT_ENDPOINT))
                .containerName(config.getString(FlowLogSourceConfig.CHECKPOINT_CONTAINER));
        String sas = config.secret(FlowLogSourceConfig.CHECKPOINT_SAS_TOKEN);
        if (sas == null) builder.credential(config.tokenCredential());
        else builder.sasToken(sas);
        this.container = builder.buildClient();
        this.prefix = "flowlogs-amqp/" + encoded(config.getString(FlowLogSourceConfig.EVENTHUB_NAMESPACE).toLowerCase(Locale.ROOT))
                + "/" + encoded(config.getString(FlowLogSourceConfig.EVENTHUB_NAME))
                + "/" + encoded(config.amqpConsumerGroup()) + "/";
    }

    @Override
    public Cursor claim(int partition, long initialSequence) {
        BlockBlobClient blob = blob(partition);
        Cursor previous = read(blob);
        try {
            return write(blob, previous, previous == null ? 1 : Math.incrementExact(previous.epoch()),
                    previous == null ? initialSequence : previous.nextSequence());
        } catch (BlobStorageException e) {
            if (conflict(e)) throw new RetriableException("AMQP checkpoint changed while claiming partition " + partition, e);
            throw e;
        }
    }

    @Override
    public Cursor save(int partition, Cursor cursor, long nextSequence) {
        BlockBlobClient blob = blob(partition);
        try {
            return write(blob, cursor, cursor.epoch(), nextSequence);
        } catch (BlobStorageException e) {
            if (!conflict(e)) throw e;
            Cursor current = read(blob);
            // The server may have accepted an earlier write whose response timed out.
            if (current != null && current.epoch() == cursor.epoch()) {
                if (current.nextSequence() == nextSequence) return current;
                if (current.nextSequence() > cursor.nextSequence() && current.nextSequence() < nextSequence) {
                    return write(blob, current, cursor.epoch(), nextSequence);
                }
            }
            throw new ConnectException("Lost AMQP checkpoint ownership of partition " + partition, e);
        }
    }

    private BlockBlobClient blob(int partition) {
        return container.getBlobClient(prefix + partition).getBlockBlobClient();
    }

    private static Cursor read(BlockBlobClient blob) {
        try {
            var headers = blob.getPropertiesWithResponse(null, TIMEOUT, Context.NONE).getHeaders();
            long epoch = Long.parseLong(headers.getValue(EPOCH_HEADER));
            long next = Long.parseLong(headers.getValue(SEQUENCE_HEADER));
            if (epoch < 1 || next < 0) throw new NumberFormatException("Invalid epoch or sequence number");
            return new Cursor(epoch, next, etag(headers.getValue(HttpHeaderName.ETAG), blob));
        } catch (BlobStorageException e) {
            if (BlobErrorCode.BLOB_NOT_FOUND.equals(e.getErrorCode())) return null;
            throw e;
        } catch (NumberFormatException e) {
            throw new ConnectException("Invalid Event Hubs AMQP checkpoint " + blob.getBlobName(), e);
        }
    }

    private static Cursor write(BlockBlobClient blob, Cursor previous, long epoch, long nextSequence) {
        BlobRequestConditions conditions = new BlobRequestConditions();
        if (previous == null) conditions.setIfNoneMatch("*");
        else conditions.setIfMatch(previous.etag());
        var options = new BlockBlobSimpleUploadOptions(EMPTY)
                .setMetadata(Map.of(EPOCH, Long.toString(epoch), NEXT_SEQUENCE, Long.toString(nextSequence)))
                .setRequestConditions(conditions);
        String etag = blob.uploadWithResponse(options, TIMEOUT, Context.NONE).getHeaders().getValue(HttpHeaderName.ETAG);
        return new Cursor(epoch, nextSequence, etag(etag, blob));
    }

    private static String etag(String etag, BlockBlobClient blob) {
        if (etag == null || etag.isBlank()) {
            throw new ConnectException("Missing ETag for Event Hubs AMQP checkpoint " + blob.getBlobName());
        }
        return etag;
    }

    private static boolean conflict(BlobStorageException e) {
        return e.getStatusCode() == 412 || BlobErrorCode.BLOB_ALREADY_EXISTS.equals(e.getErrorCode());
    }

    private static String encoded(String value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }
}
