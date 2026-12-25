package com.github.boredengineer.kafka.connect.azure.flowlogs;

import org.apache.kafka.connect.json.JsonConverter;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class BlobRefTest {

    /** Connect looks offsets up by these exact bytes, so if they change, blobs are read again from the start. */
    @Test
    void sourcePartitionIsSerializedTheSameInEveryJvm() {
        BlobRef blob = BlobRef.parse("https://acct.blob.core.windows.net/logs/a/b/PT1H.json");
        try (JsonConverter converter = new JsonConverter()) {
            converter.configure(Map.of("schemas.enable", "false"), true);
            assertEquals("{\"account\":\"acct\",\"container\":\"logs\",\"blob\":\"a/b/PT1H.json\"}",
                    new String(converter.fromConnectData("", null, blob.sourcePartition()), StandardCharsets.UTF_8));
        }
    }
}
