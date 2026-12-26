package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class AmqpCheckpointHttpTest {
    @Test
    void usesConditionalWritesAndRejectsAnOlderOwner() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", new CheckpointBlob()::handle);
        server.start();
        try {
            var props = FlowLogSourceTaskTest.config(
                    "eventhub.protocol", "amqp",
                    "eventhub.checkpoint.endpoint", "http://127.0.0.1:" + server.getAddress().getPort() + "/acct",
                    "eventhub.checkpoint.container", "checkpoints",
                    "eventhub.checkpoint.sas.token", "sig=test");
            var store = new AzureAmqpCheckpointStore(new FlowLogSourceConfig(props));
            var first = store.claim(3, 10);
            var saved = store.save(3, first, 11);
            assertEquals(saved, store.save(3, first, 11));
            var advanced = store.save(3, first, 12);
            assertEquals(12, advanced.nextSequence());

            var second = store.claim(3, 99);
            assertEquals(first.epoch() + 1, second.epoch());
            assertEquals(12, second.nextSequence());
            assertThrows(ConnectException.class, () -> store.save(3, advanced, 14));
            assertEquals(13, store.save(3, second, 13).nextSequence());
        } finally {
            server.stop(0);
        }
    }

    private static final class CheckpointBlob {
        private String epoch;
        private String sequence;
        private int version;

        synchronized void handle(HttpExchange exchange) throws IOException {
            try (exchange) {
                var request = exchange.getRequestHeaders();
                var response = exchange.getResponseHeaders();
                if ("HEAD".equals(exchange.getRequestMethod())) {
                    if (version == 0) {
                        response.set("x-ms-error-code", "BlobNotFound");
                        exchange.sendResponseHeaders(404, -1);
                        return;
                    }
                    response.set("x-ms-meta-epoch", epoch);
                    response.set("x-ms-meta-nextsequence", sequence);
                    response.set("x-ms-blob-type", "BlockBlob");
                    response.set("Content-Length", "0");
                    stamp(exchange);
                    exchange.sendResponseHeaders(200, -1);
                    return;
                }
                if (!"PUT".equals(exchange.getRequestMethod())) {
                    exchange.sendResponseHeaders(405, -1);
                    return;
                }
                String ifMatch = request.getFirst("If-Match");
                if (version == 0 ? !"*".equals(request.getFirst("If-None-Match"))
                        : !etag().equals(ifMatch) && !Integer.toString(version).equals(ifMatch)) {
                    response.set("x-ms-error-code", "ConditionNotMet");
                    exchange.sendResponseHeaders(412, -1);
                    return;
                }
                epoch = request.getFirst("x-ms-meta-epoch");
                sequence = request.getFirst("x-ms-meta-nextsequence");
                version++;
                stamp(exchange);
                exchange.sendResponseHeaders(201, -1);
            }
        }

        private String etag() {
            return "\"" + version + "\"";
        }

        private void stamp(HttpExchange exchange) {
            exchange.getResponseHeaders().set("ETag", etag());
            exchange.getResponseHeaders().set("Last-Modified", "Thu, 01 Jan 2026 00:00:00 GMT");
        }
    }
}
