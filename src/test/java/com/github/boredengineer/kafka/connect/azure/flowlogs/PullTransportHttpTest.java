package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.azure.core.credential.KeyCredential;
import com.azure.core.http.HttpClient;
import com.azure.messaging.eventgrid.namespaces.EventGridReceiverClientBuilder;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PullTransportHttpTest {
    private static final String CLOUD_EVENT = """
            {"specversion":"1.0","id":"event-id","source":"/storage","time":"2026-01-01T00:00:00Z",
             "type":"Microsoft.Storage.BlobCreated","datacontenttype":"application/json",
             "data":{"url":"https://account.blob.core.windows.net/flowlogs/PT1H.json"}}
            """;

    @Test
    void queueUsesTheRenewedPopReceiptForDelete() throws Exception {
        List<String> requests = new CopyOnWriteArrayList<>();
        HttpServer server = serve(exchange -> {
            requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
            String date = DateTimeFormatter.RFC_1123_DATE_TIME.format(ZonedDateTime.now(ZoneOffset.UTC).plusMinutes(1));
            switch (exchange.getRequestMethod()) {
                case "GET" -> reply(exchange, 200, "application/xml", """
                        <QueueMessagesList><QueueMessage>
                          <MessageId>message-id</MessageId><InsertionTime>%1$s</InsertionTime>
                          <ExpirationTime>%1$s</ExpirationTime><TimeNextVisible>%1$s</TimeNextVisible>
                          <PopReceipt>original</PopReceipt><DequeueCount>1</DequeueCount>
                          <MessageText>%2$s</MessageText>
                        </QueueMessage></QueueMessagesList>
                        """.formatted(date, Base64.getEncoder().encodeToString(CLOUD_EVENT.getBytes(StandardCharsets.UTF_8))));
                case "PUT" -> {
                    exchange.getResponseHeaders().set("x-ms-popreceipt", "renewed");
                    exchange.getResponseHeaders().set("x-ms-time-next-visible", date);
                    reply(exchange, 204, "application/xml", "");
                }
                default -> reply(exchange, 204, "application/xml", "");
            }
        });
        try {
            StorageQueueTransport transport = new StorageQueueTransport(new FlowLogSourceConfig(Map.of(
                    "topic", "flowlogs", "notification.source", "storage-queue",
                    "queue.endpoint", endpoint(server) + "/account", "queue.name", "notifications",
                    "queue.sas.token", "sig=example")));
            PullTransport.Lease lease = transport.receive(1).get(0);
            assertEquals(1, BlobEvent.parse(0, 0, 0, lease.payload()).size());
            PullTransport.Lease renewed = transport.renew(lease);
            assertEquals("renewed", renewed.token());
            assertTrue(transport.acknowledge(renewed));
            assertEquals(3, requests.size());
            assertTrue(requests.get(0).startsWith("GET /account/notifications/messages?"), requests.toString());
            assertTrue(requests.get(1).contains("popreceipt=original"), requests.toString());
            assertTrue(requests.get(2).contains("popreceipt=renewed"), requests.toString());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void eventGridReadsCloudEventsAndChecksSettlementResults() throws Exception {
        List<String> requests = new CopyOnWriteArrayList<>();
        HttpServer server = serve(exchange -> {
            String path = exchange.getRequestURI().getPath();
            requests.add(path);
            if (path.endsWith(":receive")) {
                reply(exchange, 200, "application/json", """
                        {"value":[{"brokerProperties":{"lockToken":"current","deliveryCount":1},"event":%s}]}
                        """.formatted(CLOUD_EVENT));
            } else {
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                reply(exchange, 200, "application/json", body.contains("\"current\"")
                        ? "{\"succeededLockTokens\":[\"current\"],\"failedLockTokens\":[]}"
                        : """
                        {"succeededLockTokens":[],"failedLockTokens":[{"lockToken":"stale","errorCode":"TokenLost"}]}
                        """);
            }
        });
        try {
            HttpClient local = HttpClient.createDefault();
            EventGridPullTransport transport = new EventGridPullTransport(new EventGridReceiverClientBuilder()
                    .endpoint("https://example.eastus-1.eventgrid.azure.net")
                    .topicName("flowlogs")
                    .subscriptionName("connect")
                    .credential(new KeyCredential("test-key"))
                    .httpClient(request -> local.send(request.copy().setUrl(endpoint(server) + request.getUrl().getFile())))
                    .buildAsyncClient());
            PullTransport.Lease lease = transport.receive(1).get(0);
            BlobEvent event = BlobEvent.parse(0, 0, lease.timestamp(), lease.payload()).get(0);
            assertEquals(BlobEvent.TYPE_BLOB_CREATED, event.type());
            assertEquals("https://account.blob.core.windows.net/flowlogs/PT1H.json", event.url());
            assertEquals("current", transport.renew(lease).token());
            assertTrue(transport.acknowledge(lease));
            assertFalse(transport.acknowledge(new PullTransport.Lease(
                    lease.id(), "stale", lease.payload(), lease.timestamp(), lease.expiresAt())));
            assertEquals(4, requests.size());
            assertTrue(requests.get(0).contains("/topics/flowlogs/eventsubscriptions/connect:receive"), requests.toString());
            assertTrue(requests.get(1).endsWith(":renewLock"), requests.toString());
            assertTrue(requests.get(2).endsWith(":acknowledge"), requests.toString());
        } finally {
            server.stop(0);
        }
    }

    private static HttpServer serve(HttpHandler handler) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                handler.handle(exchange);
            }
        });
        server.start();
        return server;
    }

    private static String endpoint(HttpServer server) {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    private static void reply(HttpExchange exchange, int status, String contentType, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
        if (bytes.length > 0) exchange.getResponseBody().write(bytes);
    }
}
