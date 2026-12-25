package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.confluent.connect.avro.AvroConverter;
import io.confluent.connect.json.JsonSchemaConverter;
import io.confluent.connect.protobuf.ProtobufConverter;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.storage.Converter;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/** Writes captured flow logs with the converters that use a schema registry, and reads them back. */
class SchemaRegistryConverterTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    static Stream<Arguments> converters() {
        List<Named<Supplier<Converter>>> converters = List.of(
                Named.of("Avro", AvroConverter::new),
                Named.of("Protobuf", ProtobufConverter::new),
                Named.of("JSON Schema", JsonSchemaConverter::new));
        return Stream.of("vnet-v4.json", "vnet-v5.json")
                .flatMap(file -> converters.stream().map(converter -> Arguments.of(converter, file)));
    }

    private static List<byte[]> records(String file) throws IOException {
        try (InputStream in = SchemaRegistryConverterTest.class.getResourceAsStream("/flowlogs/" + file)) {
            List<byte[]> records = new ArrayList<>();
            for (JsonNode record : MAPPER.readTree(in).get("records")) records.add(MAPPER.writeValueAsBytes(record));
            assertFalse(records.isEmpty());
            return records;
        }
    }

    @ParameterizedTest
    @MethodSource("converters")
    void raw(Supplier<Converter> converter, String file) throws IOException {
        List<Struct> values = new ArrayList<>();
        for (byte[] json : records(file)) {
            RawRecord record = new RawRecord(json, 0, json.length);
            record.parse(field -> {});
            values.add(record);
        }
        roundTrip(converter.get(), RawRecord.SCHEMA, values);
    }

    @ParameterizedTest
    @MethodSource("converters")
    void ocsf(Supplier<Converter> converter, String file) throws IOException {
        List<Struct> values = new ArrayList<>();
        for (byte[] json : records(file)) {
            OcsfFlows flows = new OcsfFlows(json, 0, json.length, "uid");
            for (int i = 0; i < flows.size(); i++) values.add(flows.event(i));
        }
        roundTrip(converter.get(), OcsfSchema.NETWORK_ACTIVITY, values);
    }

    private static void roundTrip(Converter converter, Schema schema, List<Struct> values) throws IOException {
        converter.configure(Map.of(
                "schema.registry.url", "mock://" + converter.getClass().getSimpleName(),
                // Without it, Protobuf writes unset fields as empty strings and zeros.
                "optional.for.nullables", "true"), false);
        for (Struct value : values) {
            SchemaAndValue read = converter.toConnectData("flows", converter.fromConnectData("flows", schema, value));
            JsonNode actual = json(read.schema(), read.value());
            if (converter instanceof ProtobufConverter) {
                // Protobuf cannot tell an unset list from an empty one.
                removeEmpty(actual, "networkInterfaceIP");
                removeEmpty(actual.path("unmapped"), "network_interface_ips");
            }
            assertEquals(json(schema, value), actual);
        }
    }

    private static void removeEmpty(JsonNode node, String list) {
        if (node.path(list).isArray() && node.path(list).isEmpty()) ((ObjectNode) node).remove(list);
    }

    /** As JSON, without fields that are not set. */
    private static JsonNode json(Schema schema, Object value) throws IOException {
        try (JsonConverter converter = new JsonConverter()) {
            converter.configure(Map.of("schemas.enable", "false"), false);
            return withoutNulls(MAPPER.readTree(converter.fromConnectData("flows", schema, value)));
        }
    }

    private static JsonNode withoutNulls(JsonNode node) {
        if (node instanceof ObjectNode object) {
            for (Iterator<JsonNode> i = object.elements(); i.hasNext(); ) {
                if (i.next().isNull()) i.remove();
            }
        }
        node.forEach(SchemaRegistryConverterTest::withoutNulls);
        return node;
    }
}
