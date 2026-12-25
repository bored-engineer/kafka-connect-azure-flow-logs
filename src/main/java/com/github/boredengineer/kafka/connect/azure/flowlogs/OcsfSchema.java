package com.github.boredengineer.kafka.connect.azure.flowlogs;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;

/**
 * The part of OCSF's <a href="https://schema.ocsf.io/1.3.0/classes/network_activity">Network Activity</a>
 * class (with the cloud and security_control profiles) that flow logs can fill, as Connect schemas.
 *
 * <p>All structs are named, because Avro and Protobuf converters need names. When changing a field, keep to
 * changes that a schema registry accepts as backward compatible, i.e. only add optional fields.
 */
final class OcsfSchema {

    static final String VERSION = "1.3.0";

    static final Schema CLOUD_ACCOUNT = struct("CloudAccount")
            .field("uid", Schema.STRING_SCHEMA)
            .optional().build();

    static final Schema CLOUD = struct("Cloud")
            .field("provider", Schema.STRING_SCHEMA)
            .field("account", CLOUD_ACCOUNT)
            .build();

    static final Schema FEATURE = struct("Feature")
            .field("name", Schema.STRING_SCHEMA)
            .build();

    static final Schema PRODUCT = struct("Product")
            .field("vendor_name", Schema.STRING_SCHEMA)
            .field("name", Schema.STRING_SCHEMA)
            .field("feature", FEATURE)
            .build();

    static final Schema METADATA = struct("Metadata")
            .field("version", Schema.STRING_SCHEMA)
            .field("profiles", SchemaBuilder.array(Schema.STRING_SCHEMA).build())
            .field("product", PRODUCT)
            .field("uid", Schema.STRING_SCHEMA)
            .field("log_name", Schema.OPTIONAL_STRING_SCHEMA)
            .field("log_version", Schema.OPTIONAL_STRING_SCHEMA)
            .field("original_time", Schema.STRING_SCHEMA)
            .field("logged_time", Schema.OPTIONAL_INT64_SCHEMA)
            .build();

    static final Schema ENDPOINT = struct("NetworkEndpoint")
            .field("ip", Schema.STRING_SCHEMA)
            .field("port", Schema.OPTIONAL_INT32_SCHEMA)
            .field("mac", Schema.OPTIONAL_STRING_SCHEMA)
            .field("interface_uid", Schema.OPTIONAL_STRING_SCHEMA)
            .field("subnet_uid", Schema.OPTIONAL_STRING_SCHEMA)
            .field("vpc_uid", Schema.OPTIONAL_STRING_SCHEMA)
            .build();

    static final Schema CONNECTION_INFO = struct("NetworkConnectionInfo")
            .field("direction_id", Schema.INT32_SCHEMA)
            .field("direction", Schema.STRING_SCHEMA)
            .field("protocol_num", Schema.OPTIONAL_INT32_SCHEMA)
            .field("protocol_name", Schema.OPTIONAL_STRING_SCHEMA)
            .field("protocol_ver_id", Schema.INT32_SCHEMA)
            .build();

    static final Schema TRAFFIC = struct("NetworkTraffic")
            .field("bytes", Schema.INT64_SCHEMA)
            .field("bytes_in", Schema.INT64_SCHEMA)
            .field("bytes_out", Schema.INT64_SCHEMA)
            .field("packets", Schema.INT64_SCHEMA)
            .field("packets_in", Schema.INT64_SCHEMA)
            .field("packets_out", Schema.INT64_SCHEMA)
            .optional().build();

    static final Schema FIREWALL_RULE = struct("FirewallRule")
            .field("name", Schema.STRING_SCHEMA)
            .optional().build();

    /** What Azure reports but OCSF has no field for. */
    static final Schema UNMAPPED = struct("AzureFlowLog")
            .field("flow_state", Schema.OPTIONAL_STRING_SCHEMA)
            .field("flow_encryption", Schema.OPTIONAL_STRING_SCHEMA)
            .field("acl_id", Schema.OPTIONAL_STRING_SCHEMA)
            .field("target_resource_id", Schema.OPTIONAL_STRING_SCHEMA)
            .field("flow_log_resource_id", Schema.OPTIONAL_STRING_SCHEMA)
            .field("flow_log_guid", Schema.OPTIONAL_STRING_SCHEMA)
            .field("network_interface_ips", SchemaBuilder.array(Schema.STRING_SCHEMA).optional().build())
            .field("private_link_id", Schema.OPTIONAL_STRING_SCHEMA)
            .field("source_nat_ip", Schema.OPTIONAL_STRING_SCHEMA)
            .field("source_nat_port", Schema.OPTIONAL_INT32_SCHEMA)
            .build();

    static final Schema NETWORK_ACTIVITY = struct("NetworkActivity")
            .field("category_uid", Schema.INT32_SCHEMA)
            .field("category_name", Schema.STRING_SCHEMA)
            .field("class_uid", Schema.INT32_SCHEMA)
            .field("class_name", Schema.STRING_SCHEMA)
            .field("activity_id", Schema.INT32_SCHEMA)
            .field("activity_name", Schema.STRING_SCHEMA)
            .field("type_uid", Schema.INT64_SCHEMA)
            .field("type_name", Schema.STRING_SCHEMA)
            .field("severity_id", Schema.INT32_SCHEMA)
            .field("severity", Schema.STRING_SCHEMA)
            .field("time", Schema.INT64_SCHEMA)
            .field("action_id", Schema.INT32_SCHEMA)
            .field("action", Schema.STRING_SCHEMA)
            .field("disposition_id", Schema.INT32_SCHEMA)
            .field("disposition", Schema.STRING_SCHEMA)
            .field("src_endpoint", ENDPOINT)
            .field("dst_endpoint", ENDPOINT)
            .field("connection_info", CONNECTION_INFO)
            .field("traffic", TRAFFIC)
            .field("firewall_rule", FIREWALL_RULE)
            .field("cloud", CLOUD)
            .field("metadata", METADATA)
            .field("unmapped", UNMAPPED)
            .build();

    private OcsfSchema() {}

    private static SchemaBuilder struct(String name) {
        return SchemaBuilder.struct().name("com.github.boredengineer.ocsf." + name).version(1);
    }
}
