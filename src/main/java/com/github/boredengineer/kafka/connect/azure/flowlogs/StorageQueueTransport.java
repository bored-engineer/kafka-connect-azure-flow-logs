package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.azure.core.util.Context;
import com.azure.storage.queue.QueueClient;
import com.azure.storage.queue.QueueClientBuilder;
import com.azure.storage.queue.models.QueueErrorCode;
import com.azure.storage.queue.models.QueueStorageException;
import com.azure.storage.queue.models.UpdateMessageResult;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;

/** Pulls Event Grid notifications from an Azure Storage queue. */
final class StorageQueueTransport implements PullTransport {
    private static final Duration VISIBILITY = Duration.ofMinutes(1);
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private final QueueClient queue;

    StorageQueueTransport(FlowLogSourceConfig config) {
        QueueClientBuilder builder = new QueueClientBuilder()
                .endpoint(config.getString(FlowLogSourceConfig.QUEUE_ENDPOINT))
                .queueName(config.getString(FlowLogSourceConfig.QUEUE_NAME));
        String sas = config.secret(FlowLogSourceConfig.QUEUE_SAS_TOKEN);
        if (sas == null) builder.credential(config.tokenCredential());
        else builder.sasToken(sas);
        queue = builder.buildClient();
    }

    @Override
    public List<Lease> receive(int limit) {
        return queue.receiveMessages(limit, VISIBILITY, TIMEOUT, Context.NONE).stream()
                .map(message -> new Lease(message.getMessageId(), message.getPopReceipt(),
                        decode(message.getBody() == null ? null : message.getBody().toString()),
                        message.getInsertionTime().toInstant().toEpochMilli(),
                        message.getTimeNextVisible().toInstant().toEpochMilli()))
                .toList();
    }

    /** Queue messages can carry plain JSON or base64-encoded JSON. */
    static byte[] decode(String payload) {
        if (payload == null) return new byte[0];
        String trimmed = payload.strip();
        if (!trimmed.startsWith("{") && !trimmed.startsWith("[")) {
            try {
                return Base64.getDecoder().decode(trimmed);
            } catch (IllegalArgumentException ignored) {
                // Let the notification parser apply the malformed-data policy to the original text.
            }
        }
        return payload.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public boolean acknowledge(Lease lease) {
        try {
            queue.deleteMessageWithResponse(lease.id(), lease.token(), TIMEOUT, Context.NONE);
            return true;
        } catch (QueueStorageException e) {
            if (leaseLost(e)) return false;
            throw e;
        }
    }

    @Override
    public Lease renew(Lease lease) {
        try {
            // A null body only updates visibility. The previous pop receipt becomes invalid.
            UpdateMessageResult result = queue.updateMessageWithResponse(
                    lease.id(), lease.token(), (String) null, VISIBILITY, TIMEOUT, Context.NONE).getValue();
            return new Lease(lease.id(), result.getPopReceipt(), lease.payload(), lease.timestamp(),
                    result.getTimeNextVisible().toInstant().toEpochMilli());
        } catch (QueueStorageException e) {
            if (leaseLost(e)) return null;
            throw e;
        }
    }

    private static boolean leaseLost(QueueStorageException e) {
        return QueueErrorCode.MESSAGE_NOT_FOUND.equals(e.getErrorCode())
                || QueueErrorCode.POP_RECEIPT_MISMATCH.equals(e.getErrorCode());
    }
}
