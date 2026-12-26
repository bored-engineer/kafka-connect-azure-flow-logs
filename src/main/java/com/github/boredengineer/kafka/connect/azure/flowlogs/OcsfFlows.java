package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.connect.data.Struct;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The flow tuples of one flow log record, each convertible to an OCSF Network Activity event.
 *
 * <p>Tuples are numbered in document order. Source offsets refer to these numbers, so the order must never
 * change, and a tuple that cannot be converted still counts.
 */
final class OcsfFlows {

    /** A flow tuple and what the levels of the document above it say about it. */
    private record Flow(String aclId, String rule, String mac, String tuple) {}
    private record Occurrence(Flow flow, int number) {}

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Pattern SUBSCRIPTION = Pattern.compile("(?i)^/subscriptions/([^/]+)");
    private static final Pattern SUBNET = Pattern.compile("(?i)^(.*/virtualNetworks/[^/]+)/subnets/[^/]+$");
    private static final Pattern VNET = Pattern.compile("(?i)/virtualNetworks/[^/]+$");
    private static final Pattern INTERFACE = Pattern.compile("(?i)/networkInterfaces/[^/]+$");
    private static final Pattern BARE_MAC = Pattern.compile("[0-9A-Fa-f]{12}");
    /** IANA protocol names. Others are only given by number. */
    private static final Map<Integer, String> PROTOCOLS =
            Map.of(1, "icmp", 6, "tcp", 17, "udp", 47, "gre", 50, "esp", 51, "ah", 58, "ipv6-icmp", 132, "sctp");

    private final String uidContext;
    private final boolean vnet;
    private final String category;
    private final String version;
    private final Long loggedTime;
    private final String targetResourceId;
    private final String flowLogResourceId;
    private final String flowLogGuid;
    private final List<String> interfaceIps;
    private final Struct cloud;
    private final Struct product;
    private final List<Occurrence> flows = new ArrayList<>();

    OcsfFlows(byte[] buffer, int offset, int length, String uidPrefix) throws IOException {
        this(buffer, offset, length, uidPrefix, false);
    }

    /** @param uidPrefix identifies the blob and record position */
    OcsfFlows(byte[] buffer, int offset, int length, String uidPrefix, boolean failOnMalformed) throws IOException {
        JsonNode record = MAPPER.readTree(buffer, offset, length);
        this.vnet = record.has("flowRecords");
        this.category = text(record, "category");
        this.loggedTime = loggedTime(text(record, "time"), failOnMalformed);
        this.flowLogResourceId = text(record, "flowLogResourceID");
        this.flowLogGuid = text(record, "flowLogGUID");
        this.interfaceIps = texts(record.path("networkInterfaceIP"));
        Map<Flow, Integer> occurrences = new HashMap<>();
        if (vnet) {
            this.version = text(record, "flowLogVersion");
            this.targetResourceId = text(record, "targetResourceID");
            for (JsonNode acl : array(record.path("flowRecords"), "flows")) {
                for (JsonNode group : array(acl, "flowGroups")) {
                    add(occurrences, text(acl, "aclID"), text(group, "rule"), text(record, "macAddress"), group);
                }
            }
        } else {
            JsonNode properties = record.path("properties");
            this.version = text(properties, "Version");
            this.targetResourceId = text(record, "resourceId");
            for (JsonNode rule : array(properties, "flows")) {
                for (JsonNode group : array(rule, "flows")) {
                    add(occurrences, text(record, "systemId"), text(rule, "rule"), text(group, "mac"), group);
                }
            }
        }
        uidContext = MAPPER.writeValueAsString(Arrays.asList(uidPrefix, vnet, category, loggedTime, flowLogResourceId,
                flowLogGuid, interfaceIps, version, targetResourceId));

        this.cloud = new Struct(OcsfSchema.CLOUD).put("provider", "Azure");
        Matcher subscription = SUBSCRIPTION.matcher(targetResourceId == null ? "" : targetResourceId);
        if (subscription.find()) {
            // Azure's casing of resource ids varies between logs.
            cloud.put("account", new Struct(OcsfSchema.CLOUD_ACCOUNT)
                    .put("uid", subscription.group(1).toLowerCase(Locale.ROOT)));
        }
        this.product = new Struct(OcsfSchema.PRODUCT)
                .put("vendor_name", "Microsoft")
                .put("name", "Azure Network Watcher")
                .put("feature", new Struct(OcsfSchema.FEATURE).put("name", vnet ? "VNet flow logs" : "NSG flow logs"));
    }

    private void add(Map<Flow, Integer> occurrences, String aclId, String rule, String mac, JsonNode group)
            throws IOException {
        for (JsonNode tuple : array(group, "flowTuples")) {
            Flow flow = new Flow(aclId, rule, mac, tuple.asText());
            flows.add(new Occurrence(flow, occurrences.merge(flow, 1, Integer::sum)));
        }
    }

    private static JsonNode array(JsonNode parent, String name) throws IOException {
        JsonNode node = parent.path(name);
        if (!node.isArray()) throw new IOException("Expected an array for " + name);
        return node;
    }

    int size() {
        return flows.size();
    }

    String tuple(int index) {
        return flows.get(index).flow().tuple();
    }

    /**
     * Converts a flow tuple to an OCSF event.
     *
     * @throws IllegalArgumentException if the tuple is malformed
     */
    Struct event(int index) {
        Occurrence occurrence = flows.get(index);
        Flow flow = occurrence.flow();
        String[] f = flow.tuple().split(",", -1);
        // VNet: time,src,dst,srcPort,dstPort,protocol,direction,state,encryption,<4 counters>[,<3 private link>]
        // NSG:  time,src,dst,srcPort,dstPort,protocol,direction,decision[,state,<4 counters>]
        if (f.length < 8 || f[1].isEmpty() || f[2].isEmpty()) throw new IllegalArgumentException("missing fields");
        long time = FlowLogTimestamp.tupleTime(f[0]);

        String state = vnet ? f[7] : field(f, 8);
        Boolean allowed = switch (f[7]) { // null if unknown
            case "D" -> Boolean.FALSE;
            case "A", "B", "C", "E" -> Boolean.TRUE;
            default -> null;
        };
        int activityId;
        String activity;
        String activityName = null; // if different
        if (Boolean.FALSE.equals(allowed)) {
            // As in OCSF's own mapping of rejected AWS VPC flows. NSG flow logs also set state B on these.
            activityId = 5;
            activity = "Refuse";
        } else if ("B".equals(state)) {
            activityId = 1;
            activity = "Open";
        } else if ("E".equals(state)) {
            activityId = 2;
            activity = "Close";
        } else if ("C".equals(state) || state == null) { // version 1 of NSG flow logs has no state
            activityId = 6;
            activity = "Traffic";
        } else {
            activityId = 99;
            activity = "Other";
            activityName = state; // OCSF wants the source's own value here
        }
        int verdictId = allowed == null ? 0 : allowed ? 1 : 2; // the same for actions and dispositions

        Struct source = endpoint(f[1], f[3]);
        Struct destination = endpoint(f[2], f[4]);
        // The flow was captured at the destination if it is inbound, and at the source if it is outbound.
        if (f[6].equals("I")) {
            describeTarget(destination, flow);
        } else if (f[6].equals("O")) {
            describeTarget(source, flow);
        }

        return new Struct(OcsfSchema.NETWORK_ACTIVITY)
                .put("category_uid", 4)
                .put("category_name", "Network Activity")
                .put("class_uid", 4001)
                .put("class_name", "Network Activity")
                .put("activity_id", activityId)
                .put("activity_name", activityName == null ? activity : activityName)
                .put("type_uid", 400100L + activityId)
                .put("type_name", "Network Activity: " + activity)
                .put("severity_id", 1)
                .put("severity", "Informational")
                .put("time", time)
                .put("action_id", verdictId)
                .put("action", allowed == null ? "Unknown" : allowed ? "Allowed" : "Denied")
                .put("disposition_id", verdictId)
                .put("disposition", allowed == null ? "Unknown" : allowed ? "Allowed" : "Blocked")
                .put("src_endpoint", source)
                .put("dst_endpoint", destination)
                .put("connection_info", connectionInfo(f))
                .put("traffic", traffic(f))
                .put("firewall_rule", flow.rule() == null ? null
                        : new Struct(OcsfSchema.FIREWALL_RULE).put("name", flow.rule()))
                .put("cloud", cloud)
                .put("metadata", new Struct(OcsfSchema.METADATA)
                        .put("version", OcsfSchema.VERSION)
                        .put("profiles", List.of("cloud", "security_control"))
                        .put("product", product)
                        .put("uid", uid(occurrence))
                        .put("log_name", category)
                        .put("log_version", version)
                        .put("original_time", f[0])
                        .put("logged_time", loggedTime))
                .put("unmapped", new Struct(OcsfSchema.UNMAPPED)
                        .put("flow_state", state)
                        .put("flow_encryption", vnet ? field(f, 8) : null)
                        .put("acl_id", flow.aclId())
                        .put("target_resource_id", targetResourceId)
                        .put("flow_log_resource_id", flowLogResourceId)
                        .put("flow_log_guid", flowLogGuid)
                        .put("network_interface_ips", interfaceIps)
                        .put("private_link_id", vnet ? field(f, 13) : null)
                        .put("source_nat_ip", vnet ? field(f, 14) : null)
                        .put("source_nat_port", vnet ? natPort(field(f, 15)) : null));
    }

    private String uid(Occurrence occurrence) {
        Flow flow = occurrence.flow();
        String identity = uidContext + uidPart(flow.aclId()) + uidPart(flow.rule()) + uidPart(flow.mac())
                + uidPart(flow.tuple()) + occurrence.number();
        return UUID.nameUUIDFromBytes(identity.getBytes(StandardCharsets.UTF_8)).toString();
    }

    private static String uidPart(String value) {
        return value == null ? "-1:" : value.length() + ":" + value;
    }

    private static Struct endpoint(String ip, String port) {
        return new Struct(OcsfSchema.ENDPOINT).put("ip", ip).put("port", port.isEmpty() ? null : Integer.valueOf(port));
    }

    /** Adds what is known about the resource that the flow was captured at. */
    private void describeTarget(Struct endpoint, Flow flow) {
        if (flow.mac() != null) {
            endpoint.put("mac", BARE_MAC.matcher(flow.mac()).matches()
                    ? flow.mac().replaceAll("(..)(?!$)", "$1:") : flow.mac());
        }
        if (targetResourceId == null) return;
        Matcher subnet = SUBNET.matcher(targetResourceId);
        if (subnet.matches()) {
            endpoint.put("subnet_uid", targetResourceId).put("vpc_uid", subnet.group(1));
        } else if (VNET.matcher(targetResourceId).find()) {
            endpoint.put("vpc_uid", targetResourceId);
        } else if (INTERFACE.matcher(targetResourceId).find()) {
            endpoint.put("interface_uid", targetResourceId);
        }
    }

    private static Struct connectionInfo(String[] f) {
        Integer protocol = switch (f[5]) {
            case "T" -> 6;
            case "U" -> 17;
            case "" -> null;
            default -> Integer.valueOf(f[5]);
        };
        return new Struct(OcsfSchema.CONNECTION_INFO)
                .put("direction_id", f[6].equals("I") ? 1 : f[6].equals("O") ? 2 : 0)
                .put("direction", f[6].equals("I") ? "Inbound" : f[6].equals("O") ? "Outbound" : "Unknown")
                .put("protocol_num", protocol)
                .put("protocol_name", protocol == null ? null : PROTOCOLS.get(protocol))
                .put("protocol_ver_id", f[1].contains(":") ? 6 : 4);
    }

    /** The counters since the previous event of the same flow, or null where Azure gives none. */
    private static Struct traffic(String[] f) {
        if (field(f, 9) == null || field(f, 10) == null || field(f, 11) == null || field(f, 12) == null) return null;
        long packetsOut = Long.parseLong(f[9]);
        long bytesOut = Long.parseLong(f[10]);
        long packetsIn = Long.parseLong(f[11]);
        long bytesIn = Long.parseLong(f[12]);
        return new Struct(OcsfSchema.TRAFFIC)
                .put("bytes", bytesIn + bytesOut)
                .put("bytes_in", bytesIn)
                .put("bytes_out", bytesOut)
                .put("packets", packetsIn + packetsOut)
                .put("packets_in", packetsIn)
                .put("packets_out", packetsOut);
    }

    private static String field(String[] fields, int index) {
        return index < fields.length && !fields[index].isEmpty() ? fields[index] : null;
    }

    /** Azure doesn't document what flows without private link have here, so anything but a number is ignored. */
    private static Integer natPort(String value) {
        return value != null && value.matches("\\d{1,5}") ? Integer.valueOf(value) : null;
    }

    private static String text(JsonNode node, String field) {
        String text = node.path(field).asText("");
        return text.isEmpty() ? null : text;
    }

    private static List<String> texts(JsonNode array) {
        if (!array.isArray()) return null;
        List<String> texts = new ArrayList<>();
        array.forEach(item -> texts.add(item.asText()));
        return texts;
    }

    private static Long loggedTime(String text, boolean failOnMalformed) throws IOException {
        if (text == null) return null;
        try {
            return FlowLogTimestamp.recordTime(text);
        } catch (IllegalArgumentException e) {
            if (failOnMalformed) throw new IOException("Invalid Azure record timestamp", e);
            return null;
        }
    }
}
