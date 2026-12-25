package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * A flow log record with the structure that Azure documents for it.
 *
 * <p>Its string representation is the original JSON, unchanged, which is therefore what
 * {@link org.apache.kafka.connect.storage.StringConverter} writes.
 */
final class RawRecord extends Struct {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * Both <a href="https://learn.microsoft.com/en-us/azure/network-watcher/vnet-flow-logs-overview">VNet</a> and
     * <a href="https://learn.microsoft.com/en-us/azure/network-watcher/nsg-flow-logs-overview">NSG</a> flow logs,
     * as they may share a topic, for which a schema registry by default expects one evolving schema. Fields are
     * named as in Azure's JSON. When adding any, make them optional to remain backward compatible.
     */
    static final Schema SCHEMA = struct("FlowLogRecord")
            .field("time", Schema.OPTIONAL_STRING_SCHEMA)
            .field("category", Schema.OPTIONAL_STRING_SCHEMA)
            .field("operationName", Schema.OPTIONAL_STRING_SCHEMA)
            .field("macAddress", Schema.OPTIONAL_STRING_SCHEMA)
            // VNet flow logs
            .field("flowLogVersion", Schema.OPTIONAL_INT32_SCHEMA)
            .field("flowLogGUID", Schema.OPTIONAL_STRING_SCHEMA)
            .field("flowLogResourceID", Schema.OPTIONAL_STRING_SCHEMA)
            .field("targetResourceID", Schema.OPTIONAL_STRING_SCHEMA)
            .field("networkInterfaceIP", optionalArray(Schema.STRING_SCHEMA))
            .field("flowRecords", struct("FlowRecords")
                    .field("flows", optionalArray(struct("AclFlows")
                            .field("aclID", Schema.OPTIONAL_STRING_SCHEMA)
                            .field("flowGroups", optionalArray(struct("FlowGroup")
                                    .field("rule", Schema.OPTIONAL_STRING_SCHEMA)
                                    .field("flowTuples", optionalArray(Schema.STRING_SCHEMA))
                                    .build()))
                            .build()))
                    .optional().build())
            // NSG flow logs
            .field("systemId", Schema.OPTIONAL_STRING_SCHEMA)
            .field("resourceId", Schema.OPTIONAL_STRING_SCHEMA)
            .field("properties", struct("NsgProperties")
                    .field("Version", Schema.OPTIONAL_INT32_SCHEMA)
                    .field("flows", optionalArray(struct("NsgRuleFlows")
                            .field("rule", Schema.OPTIONAL_STRING_SCHEMA)
                            .field("flows", optionalArray(struct("NsgMacFlows")
                                    .field("mac", Schema.OPTIONAL_STRING_SCHEMA)
                                    .field("flowTuples", optionalArray(Schema.STRING_SCHEMA))
                                    .build()))
                            .build()))
                    .optional().build())
            .build();

    // Not a string, which would take up as much space again.
    private final byte[] buffer;
    private final int offset;
    private final int length;

    RawRecord(byte[] buffer, int offset, int length) {
        super(SCHEMA);
        this.buffer = buffer;
        this.offset = offset;
        this.length = length;
    }

    /**
     * Fills the fields from the JSON.
     *
     * @param unknown receives the path of each field that the schema doesn't have
     * @throws IOException if it is not valid JSON, in which case all fields remain unset
     */
    void parse(Consumer<String> unknown) throws IOException {
        fill(this, MAPPER.readTree(buffer, offset, length), "", unknown);
    }

    @Override
    public String toString() {
        return new String(buffer, offset, length, StandardCharsets.UTF_8);
    }

    private static void fill(Struct struct, JsonNode json, String path, Consumer<String> unknown) {
        json.fieldNames().forEachRemaining(name -> {
            Field field = struct.schema().field(name);
            if (field == null) {
                unknown.accept(path + name);
            } else {
                struct.put(field, value(json.get(name), field.schema(), path + name, unknown));
            }
        });
    }

    /** The value as the schema's type, or null if it has another. */
    private static Object value(JsonNode json, Schema schema, String path, Consumer<String> unknown) {
        if (json.isNull()) return null;
        switch (schema.type()) {
            case STRING:
                return json.isValueNode() ? json.asText() : json.toString();
            case INT32:
                return json.canConvertToInt() ? (Integer) json.intValue() : null;
            case ARRAY:
                if (!json.isArray()) return null;
                List<Object> list = new ArrayList<>(json.size());
                for (JsonNode item : json) {
                    Object value = value(item, schema.valueSchema(), path + "[]", unknown);
                    if (value != null) list.add(value);
                }
                return list;
            case STRUCT:
                if (!json.isObject()) return null;
                Struct struct = new Struct(schema);
                fill(struct, json, path + ".", unknown);
                return struct;
            default:
                throw new IllegalStateException("Unexpected type " + schema.type());
        }
    }

    private static SchemaBuilder struct(String name) {
        return SchemaBuilder.struct().name("com.github.boredengineer.azure.flowlogs." + name).version(1);
    }

    private static Schema optionalArray(Schema items) {
        return SchemaBuilder.array(items).optional().build();
    }
}
