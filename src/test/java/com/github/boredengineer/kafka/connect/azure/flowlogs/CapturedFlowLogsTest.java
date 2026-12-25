package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Reads blobs that Azure wrote. See src/test/resources/flowlogs/README.md. */
class CapturedFlowLogsTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static List<FlowLogReader.FlowLogRecord> read(String file) throws IOException {
        BlobRef blob = BlobRef.parse(FlowLogSourceTaskTest.URL);
        FakeBlobStore store = new FakeBlobStore();
        try (InputStream in = CapturedFlowLogsTest.class.getResourceAsStream("/flowlogs/" + file)) {
            store.commit(blob, new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
        return new FlowLogReader(store, 1 << 20).read(blob, BlobPosition.START).records();
    }

    private static List<Struct> events(String file) throws IOException {
        List<Struct> events = new ArrayList<>();
        for (FlowLogReader.FlowLogRecord r : read(file)) {
            OcsfFlows flows = new OcsfFlows(r.buffer(), r.offset(), r.length(), "blob@" + r.offset());
            for (int i = 0; i < flows.size(); i++) events.add(flows.event(i));
        }
        return events;
    }

    private static Struct event(String file, long time, int sourcePort) throws IOException {
        return events(file).stream().filter(e -> e.getInt64("time") == time
                && e.getStruct("src_endpoint").getInt32("port") == sourcePort).findFirst().orElseThrow();
    }

    @ParameterizedTest
    @CsvSource({"vnet-v4.json,4,6", "vnet-v5.json,5,8"})
    void rawSchemaCoversEverything(String file, int version, int count) throws IOException {
        List<FlowLogReader.FlowLogRecord> records = read(file);
        assertEquals(count, records.size());
        JsonConverter converter = new JsonConverter();
        converter.configure(Map.of("schemas.enable", "false"), false);
        for (FlowLogReader.FlowLogRecord r : records) {
            RawRecord record = new RawRecord(r.buffer(), r.offset(), r.length());
            List<String> unknown = new ArrayList<>();
            record.parse(unknown::add);
            assertEquals(List.of(), unknown);
            assertEquals(version, record.getInt32("flowLogVersion"));
            assertEquals(MAPPER.readTree(record.toString()), OcsfFlowsTest.withoutNulls(
                    MAPPER.readTree(converter.fromConnectData("t", RawRecord.SCHEMA, record))));
        }
    }

    @ParameterizedTest
    @CsvSource({"vnet-v4.json,16", "vnet-v5.json,33"})
    void everyFlowBecomesAnOcsfEvent(String file, int count) throws IOException {
        List<Struct> events = events(file);
        assertEquals(count, events.size());
        TreeSet<String> activities = new TreeSet<>();
        for (Struct event : events) {
            OcsfFlowsTest.json(event);
            activities.add(event.getString("activity_name"));
            assertNotNull(event.getStruct("traffic"));
            assertNotNull(event.getStruct("cloud").getStruct("account"));
        }
        assertEquals("[Close, Open, Refuse, Traffic]", activities.toString());
    }

    @Test
    void mapsPrivateLinkTraffic() throws IOException {
        // The client's view, and the server's, which has the client's own address as the source.
        Struct client = event("vnet-v4.json", 1798221766030L, 41740);
        assertEquals("10.60.0.11", client.getStruct("dst_endpoint").getString("ip"));
        assertNull(client.getStruct("unmapped").getString("private_link_id"));

        Struct server = event("vnet-v5.json", 1798221760555L, 41740);
        assertEquals("10.60.0.10", server.getStruct("src_endpoint").getString("ip"));
        assertEquals("10.50.0.10", server.getStruct("dst_endpoint").getString("ip"));
        assertEquals("822134362", server.getStruct("unmapped").getString("private_link_id"));
        assertEquals("10.50.0.4", server.getStruct("unmapped").getString("source_nat_ip"));
        assertEquals(1025, server.getStruct("unmapped").getInt32("source_nat_port"));

        // Version 5 leaves the fields empty for other traffic.
        Struct other = event("vnet-v5.json", 1798221714806L, 44206);
        assertNull(other.getStruct("unmapped").getString("private_link_id"));
        assertNull(other.getStruct("unmapped").getInt32("source_nat_port"));
    }
}
