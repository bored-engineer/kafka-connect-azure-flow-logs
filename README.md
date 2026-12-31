# kafka-connect-azure-flow-logs

A Kafka Connect source connector that streams Azure Network Watcher flow logs (VNet and NSG) into Kafka as they are written to Blob Storage. Each element of a blob's `records` array becomes one Kafka record, structured as in Azure. Optionally, each flow becomes one [OCSF](#ocsf-output) event instead. Both have a schema, which the [converter](#with-or-without-a-schema) can write or leave out.

## Why flow logs need their own connector

Most Azure logs don't need this connector. Resource logs, such as database logs, can be [sent straight to an event hub](https://learn.microsoft.com/en-us/azure/azure-monitor/platform/diagnostic-settings) with a diagnostic setting. Event Hubs [speaks the Kafka protocol](https://learn.microsoft.com/en-us/azure/event-hubs/azure-event-hubs-apache-kafka-overview) on the Standard tier and above, so any Kafka consumer, or MirrorMaker, can read them from there.

Flow logs don't have that route: Network Watcher [writes them to a storage account](https://learn.microsoft.com/en-us/azure/network-watcher/vnet-flow-logs-overview). They are also stored differently from other logs:

| | Flow logs | Resource logs sent to storage |
| --- | --- | --- |
| Blob type | Block blob | [Append blob](https://learn.microsoft.com/en-us/previous-versions/azure/azure-monitor/essentials/resource-logs-blob-format) |
| Content | One JSON document, `{"records":[…]}` | One JSON record per line |
| How it grows | A new block is committed about once a minute, before the closing `]}` | Data is appended to the end |
| [`BlobCreated` event](https://learn.microsoft.com/en-us/azure/event-grid/event-schema-blob-storage) | On every commit | Only when the blob is created, not when data is appended |

This has two consequences:

- **A generic blob or file source is a poor fit.** The file keeps changing for an hour. Waiting until it is complete delays the data by up to an hour, and re-reading it on each change downloads and emits the same records again.
- **This connector can't read other logs from storage.** It relies on the event for each commit and on the flow log layout.

The event behavior was tested on Azure: five commits to a block blob raised five events, while creating an append blob and appending to it five times raised only one, for the creation.

## How it works

Network Watcher keeps one `PT1H.json` blob per network interface per hour. Each commit replaces the blob's block list with the same blocks plus one new one:

```text
after minute 1:  {"records":[ | {record 1} | ]}
after minute 2:  {"records":[ | {record 1} | ,{record 2} | ]}
after minute 3:  {"records":[ | {record 1} | ,{record 2} | ,{record 3} | ]}
```

The connector uses byte offsets to emit records added before the closing `]}`:

1. The commit (Put Block List) raises a `Microsoft.Storage.BlobCreated` event. Despite its name, it is raised on every commit, not only the first.
2. Event Grid forwards the event to the configured notification service. With Event Hubs, the blob URL is the partition key. Event Grid can deliver notifications out of order.
3. The connector receives the notification and fetches the blob's list of committed blocks.
4. It compares the stored digest of the ordered block IDs and sizes covering the consumed bytes with the current block list, without downloading those bytes again. A mismatch restarts the read from the beginning. This assumes that a block with the same ID and size still contains the same bytes. A partial OCSF offset also verifies the record before skipping previously emitted tuples.
5. It reads the bytes at and after the stored position. Each range read is conditional on the ETag from step 3. If the blob changes during the read, it starts again from step 3.
6. It emits each new record to Kafka, and stops before the closing `]}`, which is where the next block will go.
7. The Kafka Event Hubs consumer commits notification offsets after the records are published. AMQP checkpoints and pull acknowledgments also wait for Connect to persist the corresponding source offsets.

### How close to real time

Network Watcher sets the pace, with one commit per minute for each interface. In a test on Azure, each record was committed about 50 seconds after its `time`. The connector waits for events, then verifies and reads the current blob.

### Scaling and delivery

With Event Hubs, partitions are divided among up to `tasks.max` tasks, so no two tasks read the same blob. Each Queue Storage or Event Grid pull connector uses one task, which can still read several blobs in parallel. Give each deployment its own queue or queue-mode subscription. The Connect workers need no inbound endpoint.

The position in each blob is the Connect source offset, down to the flow with OCSF output, so the connector resumes there after a restart. Late, duplicate and merged events trigger a check of the current blob. The pull modes provide at-least-once delivery and renew leases while records or checkpoints are pending. Event Hubs over AMQP provides at-least-once delivery. Event Hubs over Kafka also supports exactly-once delivery when workers run with `exactly.once.source.support=enabled`.

## Setup

[VNet flow logs](https://learn.microsoft.com/en-us/azure/network-watcher/vnet-flow-logs-manage) must already be enabled and written to a storage account. Existing NSG flow logs work too, but Azure no longer lets new ones be created.

All modes need **Storage Blob Data Reader** on the flow log storage account. Choose a notification input when creating the connector:

| Input | When to use it | Example |
| --- | --- | --- |
| **Queue Storage** | Recommended for cost-sensitive deployments. Event Grid Basic and Queue Storage charge for usage, with no provisioned throughput unit | [connector-storage-queue.json](examples/connector-storage-queue.json) |
| **Event Grid pull** | Use an Event Grid Standard namespace you already operate or need for native HTTP pull | [connector-eventgrid.json](examples/connector-eventgrid.json) |
| **Event Hubs over Kafka** | Use partition-based scaling and retained notifications on Standard or higher, with support for exactly-once Kafka delivery | [connector.json](examples/connector.json) |
| **Event Hubs over AMQP** | Use partition-based scaling and retained notifications with Azure's native protocol | [connector-eventhub-amqp.json](examples/connector-eventhub-amqp.json) |

### Queue Storage

Create an Azure Storage queue. Give the connector **Storage Queue Data Contributor** on the queue so it can receive, update visibility, and delete messages. The connector also supports a queue SAS token with process and update permissions.

Create an Event Grid subscription on the flow log storage account. Set `storage_id` to its Azure resource ID and `queue_id` to the destination queue resource ID in the form `<queue-storage-account-id>/queueServices/default/queues/<queue-name>`.

```bash
az eventgrid event-subscription create --source-resource-id "$storage_id" \
  --name kafka-flowlogs-queue --endpoint-type storagequeue --endpoint "$queue_id" \
  --event-delivery-schema cloudeventschemav1_0 \
  --included-event-types Microsoft.Storage.BlobCreated \
  --subject-begins-with /blobServices/default/containers/insights-logs- \
  --subject-ends-with /PT1H.json --advanced-filter data.api StringIn PutBlockList
```

For a restricted queue account, follow [Azure's managed identity and networking requirements](https://learn.microsoft.com/en-us/azure/event-grid/handler-storage-queues).

### Event Grid pull

Create an Event Grid Standard namespace and a namespace topic. [Forward the storage account's system topic to the namespace topic](https://learn.microsoft.com/en-us/azure/event-grid/handler-event-grid-namespace-topic) using its managed identity. Apply the same event type, subject and API filters shown above to the forwarding subscription. Then [create a queue-mode subscription](https://learn.microsoft.com/en-us/azure/event-grid/create-view-manage-event-subscriptions) on the namespace topic. Use its namespace endpoint, topic and subscription names in the connector. Grant the connector identity the [`Microsoft.EventGrid/events/receive/action` data permission](https://learn.microsoft.com/en-us/azure/role-based-access-control/permissions/integration#microsofteventgrid) or configure a namespace access key.

### Event Hubs

The connector uses Kafka to consume Event Hubs by default. That endpoint requires Standard or above. [`examples/setup.sh`](examples/setup.sh) creates a Standard event hub, forwarding and role assignments for an existing storage account. The provisioned event hub works with either protocol:

```bash
examples/setup.sh <resource-group> <storage-account> <event-hubs-namespace> <connector-object-id>
```

It creates 32 partitions, the Standard tier's maximum. That caps the number of tasks and can't be changed later on that tier. The connector's identity needs **Azure Event Hubs Data Receiver** on the event hub.

If you set up the forwarding yourself, `PartitionKey` must be the dynamic value `data.url`. Without it, tasks can read the same blob at once and emit duplicates.

For AMQP, set `eventhub.protocol=amqp` and create a checkpoint container. Give the connector **Storage Blob Data Contributor** on that container, or provide a SAS with permission to read, create, and write checkpoint blobs. Configure its Blob service endpoint and container name with `eventhub.checkpoint.endpoint` and `eventhub.checkpoint.container`. All tasks for the connector use the same container. Give each connector deployment its own Event Hubs consumer group for the hub it reads. Each partition uses an exclusive AMQP receiver and advances its checkpoint in order after Connect has stored the source offsets.

For a Basic namespace, create the event hub and configure the same Event Grid forwarding and role assignments. Basic has one consumer group (`$Default`) and retains events for up to 24 hours. Verify that Event Grid delivers notifications with the blob URL as the partition key in your Basic setup before relying on it. [Azure Event Hubs tier limits](https://learn.microsoft.com/en-us/azure/event-hubs/compare-tiers), [Event Grid delivery properties](https://learn.microsoft.com/en-us/azure/event-grid/delivery-properties).

### Install the connector

Download the plugin zip from the [latest release](https://github.com/bored-engineer/kafka-connect-azure-flow-logs/releases/latest), or build it. Building needs JDK 17 and also runs the tests:

```bash
./gradlew build
```

The zip is then in `build/distributions`. Unzip it into a directory on the workers' `plugin.path`, then create a connector using the example for your notification input. The examples use `StringConverter` to write Azure's JSON unchanged. See [converter options](#with-or-without-a-schema) for typed output.

## Records

| Part | Content |
| --- | --- |
| Key | Blob name without its `y=/m=/d=/h=/m=` part, so each interface's records use the same key across hours |
| Value | The flow log record, structured as in Azure. It still holds many flow tuples; they are only split up with [OCSF output](#ocsf-output) |
| Timestamp | The record's `time` field |
| Headers | `azure.storage.account`, `azure.storage.container`, `azure.storage.blob`, `azure.storage.blob.offset` |

### With or without a schema

The connector gives Kafka Connect typed records, and `value.converter` decides what is written:

| `value.converter` | Written |
| --- | --- |
| `StringConverter` | Azure's JSON, byte for byte, without a schema |
| `JsonConverter` with `value.converter.schemas.enable=false` | Plain JSON of the fields in the schema, without a schema. Fields that aren't set are `null` |
| `JsonConverter` | The same, with the schema in every record |
| Avro, Protobuf or JSON Schema converter | Typed records, with their schema in a schema registry |

With Confluent's `ProtobufConverter`, also set `value.converter.optional.for.nullables=true`. Otherwise, fields that aren't set can't be told from empty strings and zeros. Lists that aren't set are always read back as empty.

The [schema](src/main/java/com/github/boredengineer/kafka/connect/azure/flowlogs/RawRecord.java) has the names and nesting that Azure documents for [VNet](https://learn.microsoft.com/en-us/azure/network-watcher/vnet-flow-logs-overview#log-format) and [NSG](https://learn.microsoft.com/en-us/azure/network-watcher/nsg-flow-logs-overview#log-format) flow logs. It is one schema for both, as they may share a topic, so all fields are optional. Flow tuples remain comma-separated strings.

If Azure adds a field, only `StringConverter` writes it until the schema has it too. The connector logs a warning when it first sees one. `StringConverter` also only writes the original JSON if no transformation has changed the value.

## OCSF output

With `output.format=ocsf`, the connector writes one [OCSF 1.3.0 Network Activity](https://schema.ocsf.io/1.3.0/classes/network_activity) event for each flow tuple, instead of Azure's records. OCSF is a vendor-neutral schema for security events. Version 1.3.0 is used because it is the latest that [Amazon Security Lake accepts from custom sources](https://docs.aws.amazon.com/security-lake/latest/userguide/custom-sources.html).

Use a value converter that supports schemas, for example Avro with a schema registry, whose converter has to be installed on the workers:

```json
"output.format": "ocsf",
"value.converter": "io.confluent.connect.avro.AvroConverter",
"value.converter.schema.registry.url": "http://schema-registry:8081"
```

`JsonConverter` works too. With `value.converter.schemas.enable=false` it writes plain OCSF JSON, in which fields that aren't set are `null`. `StringConverter` doesn't work: the connector refuses it in its own configuration, but can't see it if it is the worker's default.

The key and headers are the same as for raw records, and the timestamp is the flow's own time.

| Azure | OCSF |
| --- | --- |
| State B, C, E | `activity_id` Open, Traffic, Close, with `action_id` and `disposition_id` Allowed |
| Denied | `activity_id` Refuse, `action_id` Denied, `disposition_id` Blocked, as in [OCSF's mapping of AWS VPC flow logs](https://github.com/ocsf/examples/tree/main/mappings/markdown/AWS/v1.1.0/VPC%20Flowlogs) |
| Version 1 NSG flow logs, which have no state | `activity_id` Traffic if allowed, Refuse if denied |
| Source, destination, protocol, direction | `src_endpoint`, `dst_endpoint`, `connection_info` |
| MAC address and target resource | `mac` and `vpc_uid`, `subnet_uid` or `interface_uid` of the endpoint that the flow was captured at |
| Sent, received | `traffic.*_out`, `traffic.*_in`. They count since the flow's previous event, so sum them up |
| Rule | `firewall_rule.name` |
| Subscription | `cloud.account.uid` |
| Record's `time` | `metadata.logged_time` |
| Encryption, ACL, resource IDs, private link | `unmapped` |

- **Duplicates.** `metadata.uid` identifies an individual tuple in its blob, record, and rule context. Unchanged tuples keep their IDs when another tuple in the same record changes. Identical tuples within the same context have separate IDs.
- **Volume.** A raw record can hold thousands of flows, so expect many more, smaller records.
- **Malformed flows** are logged and skipped by default. Set `malformed.data.policy=fail` to stop at the first malformed tuple.
- **Private link fields** come from version 5 flow logs. In our test on Azure, inbound IPv6 traffic without any private link also had values in them, such as `0.0.0.17` as `source_nat_ip`. They are passed on as Azure wrote them.
- **Switching formats** on a running connector continues where it was. A raw record that was only partly written as OCSF is written again as a whole. Use a new `topic`, so that the formats don't mix.

## Configuration

| Property | Default | |
| --- | --- | --- |
| `topic` | required | Kafka topic to write to |
| `output.format` | `raw` | `raw` for Azure's structure, or `ocsf` for [OCSF events](#ocsf-output) |
| `malformed.data.policy` | `skip` | `skip` keeps the default handling described below. `fail` stops the task on malformed input |
| `notification.source` | `eventhubs` | `eventhubs`, `storage-queue`, or `eventgrid` |
| `notification.max.in.flight` | `32` | Maximum number of leased notifications in either pull mode |
| `queue.endpoint`, `queue.name` | required for `storage-queue` | Queue service URL and queue name |
| `queue.sas.token` | | Defaults to Microsoft Entra ID |
| `eventgrid.endpoint`, `eventgrid.topic`, `eventgrid.subscription` | required for `eventgrid` | Namespace URL, topic and queue-mode subscription |
| `eventgrid.access.key` | | Defaults to Microsoft Entra ID |
| `eventhub.protocol` | `kafka` | `kafka` or `amqp` for Event Hubs notifications |
| `eventhub.namespace` | required for `eventhubs` | `<name>.servicebus.windows.net` |
| `eventhub.name` | required for `eventhubs` | Event hub that receives the events |
| `eventhub.connection.string` | | Instead of Entra ID. Needs Listen rights |
| `eventhub.group.id` | connector name for Kafka, `$Default` for AMQP | Event Hubs consumer group |
| `eventhub.auto.offset.reset` | `earliest` | Where to start without stored progress |
| `eventhub.consumer.*` | | Extra settings for the Kafka consumer. `enable.auto.commit` must be false |
| `eventhub.amqp.transport` | `amqp` | TCP AMQP or `websockets` over port 443 |
| `eventhub.amqp.max.in.flight.per.partition` | `128` | Maximum number of received notifications waiting for a checkpoint per partition |
| `eventhub.checkpoint.endpoint`, `eventhub.checkpoint.container` | required for `amqp` | Blob service URL and existing checkpoint container |
| `eventhub.checkpoint.sas.token` | | Defaults to Microsoft Entra ID |
| `storage.containers` | both flow log containers | Events for other containers are ignored |
| `storage.allowed.hosts` | `.blob.core.windows.net`, `.blob.storage.azure.net` | Hosts that Azure credentials may be sent to. Change for sovereign clouds |
| `storage.account.key`, `storage.sas.token` | | Instead of Entra ID |
| `storage.timeout.ms` | `60000` | Per request |
| `read.threads` | `8` | Blobs each task reads in parallel |
| `read.max.bytes` | `8388608` | Maximum size of a blob read and of an individual Azure JSON record. Larger backlogs take several reads |
| `read.max.pending.blobs` | `1024` | Pauses notification fetches when this many blobs are unfinished per task. A fetched batch can add blobs beyond the threshold |
| `read.retry.ms` | `10000` | Delay before retrying a blob that could not be read |
| `azure.tenant.id`, `azure.client.id`, `azure.client.secret` | | Service principal, or `azure.client.id` alone for a user-assigned managed identity. Otherwise `DefaultAzureCredential` |

## Behaviour to know about

- **First start.** Pull modes read notifications still available on their queue or subscription. For Event Hubs, `earliest` starts with retained events, and `latest` saves each new partition's end position before processing new messages. AMQP fails the task if its checkpoint falls behind the oldest retained sequence. The Kafka consumer also fails on an expired checkpoint when configured for `latest`.
- **Errors.** Being denied access to the event hub or a blob fails the task. Other storage errors are retried. If an Azure JSON record exceeds `read.max.bytes`, increase the limit and restart the task to resume.
- **Malformed data.** By default, invalid notification JSON, malformed blobs, and malformed OCSF records or tuples are logged and skipped. In raw mode, invalid JSON still produces its original text with `StringConverter` or an empty struct with a typed converter. Raw records with an invalid timestamp are published without a source timestamp. With `malformed.data.policy=fail`, the task validates each changed blob as a complete JSON document and stops before acknowledging or committing the affected notification.
- **Pull redelivery.** Notifications whose leases expire become eligible for redelivery. Connect uses its stored blob offset to resume and can replay records whose offsets were still pending when the task stopped.
- **More Event Hubs partitions.** After adding partitions (Premium or Dedicated tier), restart the connector so that they are read.
- **Hourly rollover.** The last minute of an hour is written to the old blob about 30 seconds into the next hour. Records are read in order within each blob. Records from different hours can arrive out of timestamp order.
- **Offsets** accumulate at one small key per blob, so one per interface per hour, in the Connect offsets topic.

## Monitoring

Each task exposes JMX metrics on its Connect worker under `kafka.connect.azure.flowlogs:type=source-task-metrics,connector=<name>,partitions=<scope>`. The scope is the assigned Event Hubs partition IDs joined with hyphens, or the pull input name. Counters reset when the task restarts.

| Metric | Meaning |
| --- | --- |
| `oldest-unfinished-event-age-ms` | Age of the oldest accepted notification still pending. Uses the message timestamp when available and reports zero when all accepted events are finished |
| `blob-read-retries-total` | Blob reads rescheduled after a storage error |
| `skipped-blobs-total` | Blob reads skipped because the blob was missing or malformed |
| `skipped-tuples-total` | Malformed flow tuples skipped in OCSF mode |
| `malformed-event-messages-total` | Notifications that could not be parsed as JSON |
| `malformed-records-total` | Azure records with invalid JSON, structure, or timestamps |
| `eventhub-commit-failures-total` | Failed attempts to commit Kafka offsets or save AMQP checkpoints |
| `notification-ack-failures-total` | Failed requests to acknowledge pull notifications |
| `notification-leases-lost-total` | Pull notification leases that expired or were lost |

## What has been tested

On Azure, with the plugin zip of a release candidate of 0.1.0 in Kafka Connect 4.1.0: VNet flow logs of versions 4 and 5, streamed as Network Watcher wrote them, as raw records with and without a schema and as OCSF. The worker used exactly-once delivery and was killed three times. Every record and flow arrived once, in order and unchanged. The Azure setup was created by [`examples/setup.sh`](examples/setup.sh), and the worker was signed in to Entra ID through the Azure CLI.

In the automated tests:

- Raw and OCSF output of VNet flow logs of versions 4 and 5 that were [captured on Azure](src/test/resources/flowlogs/README.md), including with Confluent's Avro, Protobuf and JSON Schema converters and a mock schema registry.
- A Kafka broker and Connect worker with a simulated Azure, both at-least-once and exactly-once.
- NSG flow logs, but only with records based on Microsoft's documentation.

Not tested on Azure yet: signing in with a connection string, managed identity, service principal, account key or SAS token; and runs long enough to renew the sign-in token.

## Releasing

Push a tag such as `v0.2.0`. GitHub Actions then runs all tests and publishes a release with the plugin zip, whose version is taken from the tag. A tag with a hyphen, such as `v0.2.0-rc1`, becomes a pre-release.

Dependabot proposes an update once a version has been out for 7 days. Minor and patch updates are [merged automatically](.github/workflows/dependabot.yml) if CI passes. If that changes a library in the plugin zip, the next patch version is released right away, from everything that is on `main`. Major updates are left open for review.

## License

[MIT](LICENSE). The libraries in the plugin zip have [their own licenses](licenses/README.md), which are included in it. Some of the records in the tests are adapted from the samples in Microsoft's documentation of [VNet](https://learn.microsoft.com/en-us/azure/network-watcher/vnet-flow-logs-overview) and [NSG](https://learn.microsoft.com/en-us/azure/network-watcher/nsg-flow-logs-overview) flow logs, © Microsoft, whose code samples are under the [MIT license](https://github.com/MicrosoftDocs/azure-docs/blob/main/LICENSE-CODE) too.
