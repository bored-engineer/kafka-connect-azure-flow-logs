package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** The records are based on the samples in Azure's documentation. */
class OcsfFlowsTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String VNET_ID = "/subscriptions/AAAA0A0A-bb1b-cc2c-dd3d-eeeeee4e4e4e/resourceGroups/rg"
            + "/providers/Microsoft.Network/virtualNetworks/myVNet";

    /** A record whose flows are numbered by their source port. */
    static String vnetRecord(int first, int count) {
        List<String> tuples = new ArrayList<>();
        for (int port = first; port < first + count; port++) {
            tuples.add("1663146003599,10.0.0.6,192.0.2.180," + port + ",443,6,O,B,NX,0,0,0,0");
        }
        return vnetRecord(VNET_ID, 4, tuples.toArray(String[]::new));
    }

    private static String vnetRecord(String target, int version, String... tuples) {
        return "{\"time\":\"2022-09-14T09:00:52.5625085Z\",\"flowLogVersion\":" + version
                + ",\"flowLogGUID\":\"66aa66aa-bb77-cc88-dd99-00ee00ee00ee\",\"macAddress\":\"112233445566\","
                + "\"category\":\"FlowLogFlowEvent\",\"flowLogResourceID\":\"/SUBSCRIPTIONS/X/FLOWLOGS/FL\","
                + "\"targetResourceID\":\"" + target + "\",\"operationName\":\"FlowLogFlowEvent\","
                + "\"flowRecords\":{\"flows\":[{\"aclID\":\"00aa00aa-bb11-cc22-dd33-44ee44ee44ee\",\"flowGroups\":["
                + "{\"rule\":\"MyRule\",\"flowTuples\":[\"" + String.join("\",\"", tuples) + "\"]}]}]}}";
    }

    private static String nsgRecord(int version, String... tuples) {
        return "{\"time\":\"2018-11-13T12:00:35.3899262Z\",\"systemId\":\"66aa66aa-bb77-cc88-dd99-00ee00ee00ee\","
                + "\"category\":\"NetworkSecurityGroupFlowEvent\",\"resourceId\":\"/SUBSCRIPTIONS/AAAA/RESOURCEGROUPS/RG"
                + "/PROVIDERS/MICROSOFT.NETWORK/NETWORKSECURITYGROUPS/NSG\",\"operationName\":\"NetworkSecurityGroupFlowEvents\","
                + "\"properties\":{\"Version\":" + version + ",\"flows\":[{\"rule\":\"DefaultRule_DenyAllInBound\",\"flows\":"
                + "[{\"mac\":\"000D3AF87856\",\"flowTuples\":[\"" + String.join("\",\"", tuples) + "\"]}]}]}}";
    }

    private static OcsfFlows parse(String record) throws IOException {
        byte[] bytes = record.getBytes(StandardCharsets.UTF_8);
        return new OcsfFlows(bytes, 0, bytes.length, "blob@12");
    }

    private static Struct only(String record) throws IOException {
        OcsfFlows flows = parse(record);
        assertEquals(1, flows.size());
        return flows.event(0);
    }

    private static Struct vnet(String tuple) throws IOException {
        return only(vnetRecord(VNET_ID, 4, tuple));
    }

    /** As JSON, without fields that are not set. */
    static JsonNode json(Struct event) throws IOException {
        event.validate();
        JsonConverter converter = new JsonConverter();
        converter.configure(Map.of("schemas.enable", "false"), false);
        return withoutNulls(MAPPER.readTree(converter.fromConnectData("t", event.schema(), event)));
    }

    static JsonNode withoutNulls(JsonNode node) {
        if (node instanceof ObjectNode object) {
            for (Iterator<JsonNode> i = object.elements(); i.hasNext(); ) {
                if (i.next().isNull()) i.remove();
            }
        }
        node.forEach(OcsfFlowsTest::withoutNulls);
        return node;
    }

    @Test
    void mapsAllFields() throws IOException {
        Struct event = vnet("1663146003606,10.0.0.6,192.0.2.180,23956,443,6,O,E,NX,3,767,2,1580");
        assertEquals(MAPPER.readTree("""
                {"category_uid":4,"category_name":"Network Activity","class_uid":4001,"class_name":"Network Activity",
                 "activity_id":2,"activity_name":"Close","type_uid":400102,"type_name":"Network Activity: Close",
                 "severity_id":1,"severity":"Informational","time":1663146003606,
                 "action_id":1,"action":"Allowed","disposition_id":1,"disposition":"Allowed",
                 "src_endpoint":{"ip":"10.0.0.6","port":23956,"mac":"11:22:33:44:55:66","vpc_uid":"%1$s"},
                 "dst_endpoint":{"ip":"192.0.2.180","port":443},
                 "connection_info":{"direction_id":2,"direction":"Outbound","protocol_num":6,"protocol_name":"tcp",
                   "protocol_ver_id":4},
                 "traffic":{"bytes":2347,"bytes_in":1580,"bytes_out":767,"packets":5,"packets_in":2,"packets_out":3},
                 "firewall_rule":{"name":"MyRule"},
                 "cloud":{"provider":"Azure","account":{"uid":"aaaa0a0a-bb1b-cc2c-dd3d-eeeeee4e4e4e"}},
                 "metadata":{"version":"1.3.0","profiles":["cloud","security_control"],
                   "product":{"vendor_name":"Microsoft","name":"Azure Network Watcher",
                     "feature":{"name":"VNet flow logs"}},
                   "uid":"%2$s","log_name":"FlowLogFlowEvent","log_version":"4","original_time":"1663146003606",
                   "logged_time":1663146052562},
                 "unmapped":{"flow_state":"E","flow_encryption":"NX","acl_id":"00aa00aa-bb11-cc22-dd33-44ee44ee44ee",
                   "target_resource_id":"%1$s","flow_log_resource_id":"/SUBSCRIPTIONS/X/FLOWLOGS/FL",
                   "flow_log_guid":"66aa66aa-bb77-cc88-dd99-00ee00ee00ee"}}
                """.formatted(VNET_ID, event.getStruct("metadata").getString("uid"))).toString(),
                json(event).toString());
    }

    private static List<Object> outcome(Struct event) {
        assertEquals(400100L + event.getInt32("activity_id"), event.getInt64("type_uid"));
        return List.of(event.getInt32("activity_id"), event.getString("activity_name"),
                event.getInt32("action_id"), event.getInt32("disposition_id"), event.getString("disposition"));
    }

    @Test
    void mapsFlowStates() throws IOException {
        String tuple = "1663146003599,10.0.0.6,192.0.2.180,23956,443,6,O,%s,NX,0,0,0,0";
        assertEquals(List.of(1, "Open", 1, 1, "Allowed"), outcome(vnet(tuple.formatted("B"))));
        assertEquals(List.of(6, "Traffic", 1, 1, "Allowed"), outcome(vnet(tuple.formatted("C"))));
        assertEquals(List.of(5, "Refuse", 2, 2, "Blocked"), outcome(vnet(tuple.formatted("D"))));
        assertEquals(List.of(99, "Z", 0, 0, "Unknown"), outcome(vnet(tuple.formatted("Z"))));
    }

    @Test
    void mapsNsgFlowLogs() throws IOException {
        Struct denied = only(nsgRecord(2, "1542110402,192.0.2.190,10.5.16.4,28746,443,U,I,D,B,,,,"));
        assertEquals(List.of(5, "Refuse", 2, 2, "Blocked"), outcome(denied));
        assertEquals(1542110402000L, denied.getInt64("time"));
        assertNull(denied.getStruct("traffic"));
        assertNull(denied.getStruct("src_endpoint").getString("mac"));
        assertEquals("00:0D:3A:F8:78:56", denied.getStruct("dst_endpoint").getString("mac"));
        assertEquals(17, denied.getStruct("connection_info").getInt32("protocol_num"));
        assertEquals(1, denied.getStruct("connection_info").getInt32("direction_id"));
        assertEquals("DefaultRule_DenyAllInBound", denied.getStruct("firewall_rule").getString("name"));
        assertEquals("aaaa", denied.getStruct("cloud").getStruct("account").getString("uid"));
        assertEquals("66aa66aa-bb77-cc88-dd99-00ee00ee00ee", denied.getStruct("unmapped").getString("acl_id"));
        json(denied);

        Struct traffic = only(nsgRecord(2, "1542110379,10.5.16.4,203.0.113.115,44931,443,T,O,A,C,30,16978,24,14008"));
        assertEquals(List.of(6, "Traffic", 1, 1, "Allowed"), outcome(traffic));
        assertEquals(16978 + 14008, traffic.getStruct("traffic").getInt64("bytes"));

        // Version 1 has neither a flow state nor counters.
        Struct old = only(nsgRecord(1, "1487282421,192.0.2.95,10.1.0.4,51529,5358,T,I,A"));
        assertEquals(List.of(6, "Traffic", 1, 1, "Allowed"), outcome(old));
        assertNull(old.getStruct("traffic"));
    }

    @Test
    void mapsIpv6AndPrivateLink() throws IOException {
        Struct event = only(vnetRecord(VNET_ID, 5,
                "1663146003599,2001:db8::6,2001:db8::7,0,0,58,I,B,X,0,0,0,0,822134362,10.26.252.5,4890"));
        assertEquals(6, event.getStruct("connection_info").getInt32("protocol_ver_id"));
        assertEquals("ipv6-icmp", event.getStruct("connection_info").getString("protocol_name"));
        assertEquals("822134362", event.getStruct("unmapped").getString("private_link_id"));
        assertEquals("10.26.252.5", event.getStruct("unmapped").getString("source_nat_ip"));
        assertEquals(4890, event.getStruct("unmapped").getInt32("source_nat_port"));

        for (String none : List.of(",,", "-,-,-")) {
            Struct other = only(vnetRecord(VNET_ID, 5,
                    "1663146003599,10.0.0.6,10.0.0.7,1,2,6,I,B,NX,0,0,0,0," + none));
            assertNull(other.getStruct("unmapped").getInt32("source_nat_port"));
        }
    }

    @Test
    void mapsTheTargetToTheEndpointItWasCapturedAt() throws IOException {
        String inbound = "1663146003599,192.0.2.180,10.0.0.6,23956,443,6,I,B,NX,0,0,0,0";
        Struct subnet = only(vnetRecord(VNET_ID + "/subnets/a", 4, inbound)).getStruct("dst_endpoint");
        assertEquals(VNET_ID, subnet.getString("vpc_uid"));
        assertEquals(VNET_ID + "/subnets/a", subnet.getString("subnet_uid"));
        String nic = VNET_ID.replace("virtualNetworks", "networkInterfaces");
        Struct event = only(vnetRecord(nic, 4, inbound));
        assertEquals(nic, event.getStruct("dst_endpoint").getString("interface_uid"));
        assertNull(event.getStruct("src_endpoint").getString("interface_uid"));
    }

    @Test
    void numbersFlowsAcrossGroups() throws IOException {
        String record = vnetRecord(0, 2);
        String group = record.substring(record.indexOf("{\"rule\""), record.indexOf("]}]}}"));
        OcsfFlows flows = parse(record.replace(group, group + "," + group.replace("MyRule", "Other")));
        assertEquals(4, flows.size());
        assertEquals("MyRule", flows.event(1).getStruct("firewall_rule").getString("name"));
        assertEquals("Other", flows.event(2).getStruct("firewall_rule").getString("name"));
        assertNotEquals(flows.event(0).getStruct("metadata").getString("uid"),
                flows.event(2).getStruct("metadata").getString("uid"));
    }
}
