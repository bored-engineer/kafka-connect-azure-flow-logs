package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A local stand-in for the Blob Storage REST API, so that the end-to-end test exercises the real Azure SDK
 * client. Event Hubs needs none, as the connector uses its Kafka endpoint.
 */
final class FakeAzure implements AutoCloseable {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    static final String CONTAINER = "insights-logs-flowlogflowevent";

    private final HttpServer storage;
    private final FakeBlobStore blobs = new FakeBlobStore();
    private final ConcurrentLinkedQueue<String> queue = new ConcurrentLinkedQueue<>();
    final AtomicInteger queueDeletes = new AtomicInteger();
    final List<String> ranges = new ArrayList<>();

    FakeAzure() throws IOException {
        storage = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        storage.setExecutor(Executors.newCachedThreadPool());
        storage.createContext("/", exchange -> handle(exchange, this::serveBlob));
        storage.createContext("/acct/notifications/messages", exchange -> handle(exchange, this::serveQueue));
        storage.start();
    }

    String storageHost() {
        return "127.0.0.1:" + storage.getAddress().getPort();
    }

    void enqueue(String payload) {
        queue.add(payload);
    }

    private void serveQueue(HttpExchange exchange) throws IOException {
        if ("DELETE".equals(exchange.getRequestMethod())) {
            queueDeletes.incrementAndGet();
            respond(exchange, 204, "application/xml", new byte[0]);
            return;
        }
        String message = queue.poll();
        String body = "<QueueMessagesList/>";
        if (message != null) {
            String date = DateTimeFormatter.RFC_1123_DATE_TIME.format(ZonedDateTime.now(ZoneOffset.UTC).plusMinutes(1));
            body = """
                    <QueueMessagesList><QueueMessage>
                      <MessageId>message-id</MessageId><InsertionTime>%1$s</InsertionTime>
                      <ExpirationTime>%1$s</ExpirationTime><TimeNextVisible>%1$s</TimeNextVisible>
                      <PopReceipt>receipt</PopReceipt><DequeueCount>1</DequeueCount><MessageText>%2$s</MessageText>
                    </QueueMessage></QueueMessagesList>
                    """.formatted(date, Base64.getEncoder().encodeToString(message.getBytes(StandardCharsets.UTF_8)));
        }
        respond(exchange, 200, "application/xml", body.getBytes(StandardCharsets.UTF_8));
    }

    static String url(String storageHost, String blobName) {
        return "http://" + storageHost + "/acct/" + CONTAINER + "/" + blobName;
    }

    /** Commits the records to a blob and returns the message that Event Grid would put in the event hub. */
    String write(String blobName, List<String> records) throws IOException {
        String url = url(storageHost(), blobName);
        long length = blobs.commitRecords(BlobRef.parse(url), records);
        return MAPPER.writeValueAsString(List.of(Map.of(
                "specversion", "1.0",
                "id", UUID.randomUUID().toString(),
                "source", "/subscriptions/x/resourceGroups/x/providers/Microsoft.Storage/storageAccounts/acct",
                "subject", "/blobServices/default/containers/" + CONTAINER + "/blobs/" + blobName,
                "type", "Microsoft.Storage.BlobCreated",
                "time", "2026-12-24T21:00:00Z",
                "data", Map.of("api", "PutBlockList", "url", url, "contentLength", length, "blobType", "BlockBlob"))));
    }

    private interface Handler {
        void handle(HttpExchange exchange) throws Exception;
    }

    private static void handle(HttpExchange exchange, Handler handler) {
        try (exchange) {
            handler.handle(exchange);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static void respond(HttpExchange exchange, int status, String type, byte[] body) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", type);
        exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
        if (body.length > 0) exchange.getResponseBody().write(body);
    }

    private void serveBlob(HttpExchange exchange) throws IOException {
        BlobRef blob = BlobRef.parse("http://" + storageHost() + exchange.getRequestURI().getRawPath());
        String auth = exchange.getRequestHeaders().getFirst("Authorization");
        if (auth == null || !auth.startsWith("SharedKey acct:")) {
            respond(exchange, 403, "text/plain", new byte[0]);
            return;
        }
        BlobStore.BlockList list = blobs.committedBlocks(blob);
        String etag = "\"" + list.etag() + "\"";
        exchange.getResponseHeaders().set("ETag", etag);
        exchange.getResponseHeaders().set("Last-Modified", "Thu, 24 Dec 2026 21:00:00 GMT");
        String query = exchange.getRequestURI().getQuery();
        if (query != null && query.contains("comp=blocklist")) {
            StringBuilder xml = new StringBuilder("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList><CommittedBlocks>");
            list.blocks().forEach(b -> xml.append("<Block><Name>").append(b.id()).append("</Name><Size>")
                    .append(b.size()).append("</Size></Block>"));
            xml.append("</CommittedBlocks></BlockList>");
            respond(exchange, 200, "application/xml", xml.toString().getBytes(StandardCharsets.UTF_8));
            return;
        }
        // Like the real service, accept the unquoted ETags that the SDK sends.
        String ifMatch = exchange.getRequestHeaders().getFirst("If-Match");
        if (ifMatch == null || !list.etag().equals(ifMatch.replace("\"", ""))) {
            exchange.getResponseHeaders().set("x-ms-error-code", "ConditionNotMet");
            respond(exchange, 412, "text/plain", new byte[0]);
            return;
        }
        String range = exchange.getRequestHeaders().getFirst("x-ms-range");
        synchronized (ranges) {
            ranges.add(range);
        }
        String[] bounds = range.substring("bytes=".length()).split("-");
        long start = Long.parseLong(bounds[0]);
        byte[] body = blobs.read(blob, start, Long.parseLong(bounds[1]) - start + 1, list.etag());
        exchange.getResponseHeaders().set("Content-Range",
                "bytes " + start + "-" + (start + body.length - 1) + "/" + list.totalSize());
        exchange.getResponseHeaders().set("x-ms-blob-type", "BlockBlob");
        respond(exchange, 206, "application/octet-stream", body);
    }

    @Override
    public void close() {
        storage.stop(0);
    }
}
