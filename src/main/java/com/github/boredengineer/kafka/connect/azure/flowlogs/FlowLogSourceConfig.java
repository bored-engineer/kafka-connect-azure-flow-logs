package com.github.boredengineer.kafka.connect.azure.flowlogs;

import com.azure.core.credential.TokenCredential;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.identity.DefaultAzureCredentialBuilder;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Range;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule;
import org.apache.kafka.common.security.plain.PlainLoginModule;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.connect.storage.StringConverter;

import java.net.URI;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

public final class FlowLogSourceConfig extends AbstractConfig {

    static final String TOPIC = "topic";
    static final String OUTPUT_FORMAT = "output.format";
    static final String MALFORMED_DATA_POLICY = "malformed.data.policy";
    static final String FORMAT_RAW = "raw";
    static final String FORMAT_OCSF = "ocsf";
    static final String NOTIFICATION_SOURCE = "notification.source";
    static final String EVENT_HUBS = "eventhubs";
    static final String STORAGE_QUEUE = "storage-queue";
    static final String EVENT_GRID = "eventgrid";
    static final String QUEUE_ENDPOINT = "queue.endpoint";
    static final String QUEUE_NAME = "queue.name";
    static final String QUEUE_SAS_TOKEN = "queue.sas.token";
    static final String EVENTGRID_ENDPOINT = "eventgrid.endpoint";
    static final String EVENTGRID_TOPIC = "eventgrid.topic";
    static final String EVENTGRID_SUBSCRIPTION = "eventgrid.subscription";
    static final String EVENTGRID_ACCESS_KEY = "eventgrid.access.key";
    static final String NOTIFICATION_MAX_IN_FLIGHT = "notification.max.in.flight";
    static final String EVENTHUB_NAMESPACE = "eventhub.namespace";
    static final String EVENTHUB_PROTOCOL = "eventhub.protocol";
    static final String KAFKA = "kafka";
    static final String AMQP = "amqp";
    static final String EVENTHUB_NAME = "eventhub.name";
    static final String EVENTHUB_CONNECTION_STRING = "eventhub.connection.string";
    static final String EVENTHUB_GROUP_ID = "eventhub.group.id";
    static final String EVENTHUB_AUTO_OFFSET_RESET = "eventhub.auto.offset.reset";
    static final String AMQP_TRANSPORT = "eventhub.amqp.transport";
    static final String AMQP_MAX_IN_FLIGHT = "eventhub.amqp.max.in.flight.per.partition";
    static final String CHECKPOINT_ENDPOINT = "eventhub.checkpoint.endpoint";
    static final String CHECKPOINT_CONTAINER = "eventhub.checkpoint.container";
    static final String CHECKPOINT_SAS_TOKEN = "eventhub.checkpoint.sas.token";
    static final String EVENTHUB_CONSUMER_PREFIX = "eventhub.consumer.";
    private static final String EVENTHUB_ENABLE_AUTO_COMMIT =
            EVENTHUB_CONSUMER_PREFIX + ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG;
    /** Internal: which partitions a task reads. Set by the connector. */
    static final String TASK_PARTITIONS = "task.eventhub.partitions";
    static final String STORAGE_CONTAINERS = "storage.containers";
    static final String STORAGE_ALLOWED_HOSTS = "storage.allowed.hosts";
    static final String STORAGE_ACCOUNT_KEY = "storage.account.key";
    static final String STORAGE_SAS_TOKEN = "storage.sas.token";
    static final String STORAGE_TIMEOUT_MS = "storage.timeout.ms";
    static final String READ_THREADS = "read.threads";
    static final String READ_MAX_BYTES = "read.max.bytes";
    static final String READ_MAX_PENDING_BLOBS = "read.max.pending.blobs";
    static final String READ_RETRY_MS = "read.retry.ms";
    static final String AZURE_TENANT_ID = "azure.tenant.id";
    static final String AZURE_CLIENT_ID = "azure.client.id";
    static final String AZURE_CLIENT_SECRET = "azure.client.secret";

    static final Map<String, List<String>> REQUIRED_NOTIFICATION_SETTINGS = Map.of(
            EVENT_HUBS, List.of(EVENTHUB_NAMESPACE, EVENTHUB_NAME),
            STORAGE_QUEUE, List.of(QUEUE_ENDPOINT, QUEUE_NAME),
            EVENT_GRID, List.of(EVENTGRID_ENDPOINT, EVENTGRID_TOPIC, EVENTGRID_SUBSCRIPTION));
    static final List<String> REQUIRED_AMQP_SETTINGS = List.of(CHECKPOINT_ENDPOINT, CHECKPOINT_CONTAINER);

    static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(TOPIC, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, new ConfigDef.NonEmptyString(), Importance.HIGH,
                    "Kafka topic to write flow log records to.")
            .define(OUTPUT_FORMAT, Type.STRING, FORMAT_RAW, ConfigDef.ValidString.in(FORMAT_RAW, FORMAT_OCSF),
                    Importance.MEDIUM, "What to write: 'raw' for each flow log record as Azure structures it, "
                            + "or 'ocsf' for one OCSF " + OcsfSchema.VERSION + " Network Activity event per flow "
                            + "tuple. Both have a schema, and the value.converter decides whether to write it.")
            .define(MALFORMED_DATA_POLICY, Type.STRING, "skip", ConfigDef.ValidString.in("skip", "fail"),
                    Importance.MEDIUM, "How to handle malformed notification JSON, flow log blobs and records, "
                            + "and OCSF tuples. 'skip' keeps the default handling. 'fail' stops the task.")
            .define(NOTIFICATION_SOURCE, Type.STRING, EVENT_HUBS,
                    ConfigDef.ValidString.in(EVENT_HUBS, STORAGE_QUEUE, EVENT_GRID), Importance.HIGH,
                    "Azure service from which the connector receives blob notifications.")
            .define(EVENTHUB_NAMESPACE, Type.STRING, null,
                    Importance.HIGH, "Host name of the Event Hubs namespace, e.g. my-namespace.servicebus.windows.net. "
                            + "The Kafka endpoint needs the Standard tier or above.")
            .define(EVENTHUB_PROTOCOL, Type.STRING, KAFKA, ConfigDef.ValidString.in(KAFKA, AMQP), Importance.HIGH,
                    "Protocol used to receive Event Hubs notifications.")
            .define(EVENTHUB_NAME, Type.STRING, null,
                    Importance.HIGH, "Event hub that Event Grid forwards blob events to, using the blob URL "
                            + "(data.url) as the partition key.")
            .define(EVENTHUB_CONNECTION_STRING, Type.PASSWORD, null, Importance.MEDIUM,
                    "Event Hubs connection string with Listen rights. If unset, Microsoft Entra ID is used.")
            .define(EVENTHUB_GROUP_ID, Type.STRING, null, Importance.LOW,
                    "Event Hubs consumer group. Defaults to the connector name for Kafka or $Default for AMQP.")
            .define(EVENTHUB_AUTO_OFFSET_RESET, Type.STRING, "earliest",
                    ConfigDef.ValidString.in("earliest", "latest"), Importance.LOW,
                    "Where to start in the event hub if the consumer group has no stored progress.")
            .define(AMQP_TRANSPORT, Type.STRING, AMQP, ConfigDef.ValidString.in(AMQP, "websockets"),
                    Importance.LOW, "Use TCP AMQP or AMQP over WebSockets on HTTPS port 443.")
            .define(AMQP_MAX_IN_FLIGHT, Type.INT, 128, Range.between(1, 1024), Importance.MEDIUM,
                    "Maximum number of uncheckpointed AMQP notifications buffered per Event Hubs partition.")
            .define(CHECKPOINT_ENDPOINT, Type.STRING, null, FlowLogSourceConfig::validatePullEndpoint,
                    Importance.HIGH, "Blob service URL for Event Hubs AMQP checkpoints and ownership.")
            .define(CHECKPOINT_CONTAINER, Type.STRING, null, Importance.HIGH,
                    "Existing blob container dedicated to Event Hubs AMQP checkpoints.")
            .define(CHECKPOINT_SAS_TOKEN, Type.PASSWORD, null, Importance.MEDIUM,
                    "Checkpoint storage SAS token with read and write permissions. Defaults to Microsoft Entra ID.")
            .define(EVENTHUB_ENABLE_AUTO_COMMIT, Type.BOOLEAN, false, (name, value) -> {
                if (Boolean.TRUE.equals(value)) {
                    throw new ConfigException(name, value, "The connector commits events after their records are delivered");
                }
            }, Importance.LOW, "Must be false. The connector manages Event Hubs offsets.")
            .define(QUEUE_ENDPOINT, Type.STRING, null, FlowLogSourceConfig::validatePullEndpoint, Importance.HIGH,
                    "Queue Storage service endpoint, e.g. https://mystorage.queue.core.windows.net.")
            .define(QUEUE_NAME, Type.STRING, null, Importance.HIGH, "Queue receiving the Event Grid notifications.")
            .define(QUEUE_SAS_TOKEN, Type.PASSWORD, null, Importance.MEDIUM,
                    "Queue SAS token with process and update permissions. Defaults to Microsoft Entra ID.")
            .define(EVENTGRID_ENDPOINT, Type.STRING, null, FlowLogSourceConfig::validatePullEndpoint, Importance.HIGH,
                    "HTTPS endpoint of the Event Grid namespace.")
            .define(EVENTGRID_TOPIC, Type.STRING, null, Importance.HIGH, "Event Grid namespace topic.")
            .define(EVENTGRID_SUBSCRIPTION, Type.STRING, null, Importance.HIGH,
                    "Queue-mode subscription on the Event Grid namespace topic.")
            .define(EVENTGRID_ACCESS_KEY, Type.PASSWORD, null, Importance.MEDIUM,
                    "Event Grid namespace access key. Defaults to Microsoft Entra ID.")
            .define(NOTIFICATION_MAX_IN_FLIGHT, Type.INT, 32, Range.between(1, 32), Importance.MEDIUM,
                    "Maximum number of leased notifications for Queue Storage and Event Grid pull.")
            .define(STORAGE_CONTAINERS, Type.LIST,
                    "insights-logs-flowlogflowevent,insights-logs-networksecuritygroupflowevent", Importance.MEDIUM,
                    "Containers holding flow logs. Events for any other container are ignored.")
            .define(STORAGE_ALLOWED_HOSTS, Type.LIST, ".blob.core.windows.net,.blob.storage.azure.net",
                    Importance.LOW, "Hosts that blobs may be read from, so that a forged event cannot send Azure "
                            + "credentials elsewhere. Entries starting with '.' match any subdomain over https; "
                            + "other entries match host[:port] exactly, over http or https.")
            .define(STORAGE_ACCOUNT_KEY, Type.PASSWORD, null, Importance.MEDIUM,
                    "Storage account key. If neither this nor a SAS token is set, Microsoft Entra ID is used.")
            .define(STORAGE_SAS_TOKEN, Type.PASSWORD, null, Importance.MEDIUM,
                    "Storage SAS token with read permission.")
            .define(STORAGE_TIMEOUT_MS, Type.LONG, 60_000L, Range.atLeast(1_000), Importance.LOW,
                    "Timeout of each Blob Storage request.")
            .define(READ_THREADS, Type.INT, 8, Range.between(1, 256), Importance.MEDIUM,
                    "Number of blobs to read in parallel.")
            .define(READ_MAX_BYTES, Type.INT, 8 * 1024 * 1024, Range.between(1024, 512 * 1024 * 1024),
                    Importance.LOW, "Maximum bytes in a single blob read. Larger backlogs are read in several steps. "
                            + "A single record must fit in this limit or the task fails.")
            .define(READ_MAX_PENDING_BLOBS, Type.INT, 1024, Range.atLeast(1), Importance.MEDIUM,
                    "Pause fetching new notifications at this many unfinished blobs per task. A fetched "
                            + "batch may add blobs beyond the threshold.")
            .define(READ_RETRY_MS, Type.LONG, 10_000L, Range.atLeast(1), Importance.LOW,
                    "How long to wait before retrying a blob that could not be read.")
            .define(AZURE_TENANT_ID, Type.STRING, null, Importance.MEDIUM,
                    "Entra tenant of the service principal to authenticate as.")
            .define(AZURE_CLIENT_ID, Type.STRING, null, Importance.MEDIUM,
                    "Client id of the service principal (with azure.client.secret) or of a user-assigned managed "
                            + "identity (without). If unset, DefaultAzureCredential is used as is.")
            .define(AZURE_CLIENT_SECRET, Type.PASSWORD, null, Importance.MEDIUM,
                    "Client secret of the service principal.");

    private TokenCredential tokenCredential;

    public FlowLogSourceConfig(Map<String, String> props) {
        super(CONFIG_DEF, props);
        for (String required : REQUIRED_NOTIFICATION_SETTINGS.get(getString(NOTIFICATION_SOURCE))) {
            if (getString(required) == null || getString(required).isBlank()) {
                throw new ConfigException(required + " is required for notification.source=" + getString(NOTIFICATION_SOURCE));
            }
        }
        if (usesAmqp()) {
            for (String required : REQUIRED_AMQP_SETTINGS) {
                if (getString(required) == null || getString(required).isBlank()) {
                    throw new ConfigException(required + " is required for eventhub.protocol=amqp");
                }
            }
        }
        if (getPassword(STORAGE_ACCOUNT_KEY) != null && getPassword(STORAGE_SAS_TOKEN) != null) {
            throw new ConfigException("Set only one of " + STORAGE_ACCOUNT_KEY + " and " + STORAGE_SAS_TOKEN);
        }
        if (getPassword(AZURE_CLIENT_SECRET) != null
                && (getString(AZURE_CLIENT_ID) == null || getString(AZURE_TENANT_ID) == null)) {
            throw new ConfigException(
                    AZURE_CLIENT_SECRET + " requires " + AZURE_CLIENT_ID + " and " + AZURE_TENANT_ID);
        }
        // It would silently write Java's string representation of the events.
        if (isOcsf() && StringConverter.class.getName().equals(props.get("value.converter"))) {
            throw new ConfigException(OUTPUT_FORMAT + "=" + FORMAT_OCSF
                    + " needs a value.converter that supports schemas, such as an Avro converter or JsonConverter");
        }
    }

    private static void validatePullEndpoint(String name, Object value) {
        if (value == null) return;
        URI uri;
        try {
            uri = URI.create((String) value);
        } catch (IllegalArgumentException e) {
            throw new ConfigException(name + " must be a valid HTTPS endpoint");
        }
        String host = uri.getHost();
        boolean localStorage = (QUEUE_ENDPOINT.equals(name) || CHECKPOINT_ENDPOINT.equals(name))
                && ("localhost".equalsIgnoreCase(host) || "127.0.0.1".equals(host) || "[::1]".equals(host));
        if (host == null || uri.getRawUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null
                || !("https".equalsIgnoreCase(uri.getScheme()) || (localStorage && "http".equalsIgnoreCase(uri.getScheme())))) {
            throw new ConfigException(name + " must be an HTTPS endpoint without embedded credentials");
        }
    }

    boolean usesEventHubs() {
        return EVENT_HUBS.equals(getString(NOTIFICATION_SOURCE));
    }

    boolean usesAmqp() {
        return usesEventHubs() && AMQP.equals(getString(EVENTHUB_PROTOCOL));
    }

    String amqpConsumerGroup() {
        String configured = getString(EVENTHUB_GROUP_ID);
        return configured == null ? "$Default" : configured;
    }

    boolean isOcsf() {
        return FORMAT_OCSF.equals(getString(OUTPUT_FORMAT));
    }

    boolean failOnMalformed() {
        return "fail".equals(getString(MALFORMED_DATA_POLICY));
    }

    boolean startsAtLatest() {
        String override = usesAmqp() ? null
                : originalsStrings().get(EVENTHUB_CONSUMER_PREFIX + ConsumerConfig.AUTO_OFFSET_RESET_CONFIG);
        return "latest".equals(override == null ? getString(EVENTHUB_AUTO_OFFSET_RESET) : override);
    }

    Set<String> containers() {
        return new HashSet<>(getList(STORAGE_CONTAINERS));
    }

    /** The event hub partitions this task reads. */
    List<Integer> taskPartitions() {
        return Arrays.stream(originalsStrings().get(TASK_PARTITIONS).split(",")).map(Integer::valueOf).toList();
    }

    /** Whether credentials may be sent to the host of this blob URL. */
    boolean isAllowedHost(String blobUrl) {
        URI uri;
        try {
            uri = URI.create(blobUrl);
        } catch (IllegalArgumentException e) {
            return false;
        }
        if (uri.getHost() == null || uri.getRawUserInfo() != null) return false;
        String host = uri.getHost().toLowerCase(Locale.ROOT);
        String authority = uri.getPort() == -1 ? host : host + ":" + uri.getPort();
        for (String entry : getList(STORAGE_ALLOWED_HOSTS)) {
            String allowed = entry.toLowerCase(Locale.ROOT);
            if (allowed.startsWith(".")) {
                if ("https".equalsIgnoreCase(uri.getScheme()) && uri.getPort() == -1 && host.endsWith(allowed)) {
                    return true;
                }
            } else if (authority.equals(allowed)) {
                return true;
            }
        }
        return false;
    }

    /** Creates a consumer for the event hub, through its Kafka endpoint. */
    Consumer<byte[], byte[]> createConsumer() {
        String namespace = getString(EVENTHUB_NAMESPACE);
        String host = namespace.replaceFirst(":\\d+$", "");
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, host.equals(namespace) ? host + ":9093" : namespace);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, getString(EVENTHUB_GROUP_ID));
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, getString(EVENTHUB_AUTO_OFFSET_RESET));
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        // As recommended for Event Hubs, which drops connections that are idle for 4 minutes.
        props.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, 180_000);
        props.put(ConsumerConfig.CONNECTIONS_MAX_IDLE_MS_CONFIG, 180_000);
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, 60_000);
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        String connectionString = secret(EVENTHUB_CONNECTION_STRING);
        if (connectionString != null) {
            props.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
            props.put(SaslConfigs.SASL_JAAS_CONFIG, new Password(PlainLoginModule.class.getName()
                    + " required username=\"$ConnectionString\" password=\""
                    + connectionString.replace("\\", "\\\\").replace("\"", "\\\"") + "\";"));
        } else {
            props.put(SaslConfigs.SASL_MECHANISM, "OAUTHBEARER");
            // Kafka shares logins between clients with equal JAAS configs, but other connectors in this
            // worker may use another identity.
            props.put(SaslConfigs.SASL_JAAS_CONFIG, new Password(OAuthBearerLoginModule.class.getName()
                    + " required id=\"" + UUID.randomUUID() + "\";"));
            props.put(SaslConfigs.SASL_LOGIN_CALLBACK_HANDLER_CLASS, EntraLoginCallbackHandler.class);
            props.put(EntraLoginCallbackHandler.CREDENTIAL, tokenCredential());
            props.put(EntraLoginCallbackHandler.SCOPE, "https://" + host + "/.default");
        }
        props.putAll(originalsWithPrefix(EVENTHUB_CONSUMER_PREFIX));
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // The task commits an explicit starting position for a new partition. An expired checkpoint must fail.
        if (startsAtLatest()) props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        return new KafkaConsumer<>(props);
    }

    BlobStore createBlobStore() {
        String accountKey = secret(STORAGE_ACCOUNT_KEY);
        String sasToken = secret(STORAGE_SAS_TOKEN);
        return new AzureBlobStore(
                accountKey == null && sasToken == null ? tokenCredential() : null,
                accountKey,
                sasToken,
                Duration.ofMillis(getLong(STORAGE_TIMEOUT_MS)));
    }

    TokenCredential tokenCredential() {
        if (tokenCredential == null) {
            String tenantId = getString(AZURE_TENANT_ID);
            String clientId = getString(AZURE_CLIENT_ID);
            String clientSecret = secret(AZURE_CLIENT_SECRET);
            if (clientSecret != null) {
                tokenCredential = new ClientSecretCredentialBuilder()
                        .tenantId(tenantId).clientId(clientId).clientSecret(clientSecret).build();
            } else {
                DefaultAzureCredentialBuilder builder = new DefaultAzureCredentialBuilder();
                if (tenantId != null) builder.tenantId(tenantId);
                if (clientId != null) builder.managedIdentityClientId(clientId).workloadIdentityClientId(clientId);
                tokenCredential = builder.build();
            }
        }
        return tokenCredential;
    }

    String secret(String name) {
        Password password = getPassword(name);
        return password == null ? null : password.value();
    }
}
