package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.storage.StringConverter;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RawRecordTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String VNET = OcsfFlowsTest.vnetRecord(0, 2);
    private static final String NSG = """
            {"time":"2018-11-13T12:00:35.3899262Z","systemId":"66aa","macAddress":"000D3AF87856",
             "category":"NetworkSecurityGroupFlowEvent","resourceId":"/SUBSCRIPTIONS/X",
             "operationName":"NetworkSecurityGroupFlowEvents","properties":{"Version":2,"flows":[
               {"rule":"R","flows":[{"mac":"000D3AF87856","flowTuples":["1542110402,192.0.2.190,10.5.16.4,28746,443,U,I,D,B,,,,"]}]}]}}""";

    private final List<String> unknown = new ArrayList<>();

    private RawRecord parse(String json) throws IOException {
        byte[] bytes = (",\u00e9" + json + "]}").getBytes(StandardCharsets.UTF_8);
        RawRecord record = new RawRecord(bytes, 3, bytes.length - 5);
        record.parse(unknown::add);
        return record;
    }

    private static JsonConverter json(boolean schemas) {
        JsonConverter converter = new JsonConverter();
        converter.configure(Map.of("schemas.enable", schemas), false);
        return converter;
    }

    @Test
    void keepsAzuresStructure() throws IOException {
        for (String json : List.of(VNET, NSG)) {
            RawRecord record = parse(json);
            record.validate();
            assertEquals(List.of(), unknown);

            // Without a schema, the converter writes Azure's JSON.
            JsonNode plain = MAPPER.readTree(json(false).fromConnectData("t", RawRecord.SCHEMA, record));
            assertEquals(MAPPER.readTree(json), OcsfFlowsTest.withoutNulls(plain));

            // With one, all of it can be restored.
            SchemaAndValue restored = json(true)
                    .toConnectData("t", json(true).fromConnectData("t", RawRecord.SCHEMA, record));
            assertEquals(RawRecord.SCHEMA, restored.schema());
            assertEquals(plain, OcsfFlowsTest.withoutNulls(MAPPER.readTree(
                    json(false).fromConnectData("t", restored.schema(), restored.value()))));
        }
    }

    @Test
    void isWrittenUnchangedAsAString() throws IOException {
        String odd = "{ \"time\" : \"é\",  \"new\":[1.50]}";
        for (String json : List.of(VNET, NSG, odd)) {
            byte[] bytes = new StringConverter().fromConnectData("t", RawRecord.SCHEMA, parse(json));
            assertEquals(json, new String(bytes, StandardCharsets.UTF_8));
        }
    }

    @Test
    void toleratesUnexpectedContent() throws IOException {
        Struct record = parse("{\"time\":5,\"new\":1,\"flowLogVersion\":\"x\",\"properties\":[],\"category\":null,"
                + "\"flowRecords\":{\"flows\":[{\"added\":{},\"flowGroups\":7}, 3]}}");
        record.validate();
        assertEquals(List.of("new", "flowRecords.flows[].added"), unknown);
        assertEquals("5", record.getString("time"));
        assertNull(record.getInt32("flowLogVersion"));
        assertNull(record.getStruct("properties"));
        assertEquals(1, record.getStruct("flowRecords").getArray("flows").size());
        assertThrows(IOException.class, () -> parse("{nope}"));
    }
}
