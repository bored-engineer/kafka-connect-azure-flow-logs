# kafka-connect-azure-flow-logs

A Kafka Connect source connector that streams Azure Network Watcher flow logs (VNet and NSG) into Kafka as they are written to Blob Storage. Each element of a blob's `records` array becomes one Kafka record, with its JSON unchanged.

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

Everything before the closing `]}` stays the same, so the connector only has to fetch what was added:

1. The commit (Put Block List) raises a `Microsoft.Storage.BlobCreated` event. Despite its name, it is raised on every commit, not only the first.
2. Event Grid forwards the event to an event hub, with the blob's URL as the partition key. All events of a blob therefore land in one partition, in order.
3. The connector reads the event through the event hub's Kafka endpoint, and fetches the blob's list of committed blocks.
4. It checks that the blocks it has already read are still there. If they aren't, the blob was replaced and is read again from the start.
5. It downloads only the bytes after the last record it emitted, on the condition that the blob hasn't changed since step 3. If it has, it starts again from step 3.
6. It emits each new record to Kafka, and stops before the closing `]}`, which is where the next block will go.
7. The event is committed once all of those records are in Kafka.

### How close to real time

Network Watcher sets the pace, with one commit per minute for each interface. In a test on Azure, each record was committed about 50 seconds after its `time`. The connector waits for events rather than polling storage, so it adds only the time for the event to arrive and the new bytes to be read, normally seconds.

### Scaling and delivery

The event hub's partitions are divided among up to `tasks.max` tasks, so no two tasks read the same blob. The Connect workers need no inbound endpoint.

The position in each blob is the Connect source offset, so the connector resumes there after a restart. Late, duplicate and merged events are harmless, because an event only means "this blob grew". Delivery is at-least-once, or exactly-once if the workers run with `exactly.once.source.support=enabled`.

## Setup

[`examples/setup.sh`](examples/setup.sh) creates the event hub, the Event Grid forwarding and the role assignments for an existing storage account:

```bash
examples/setup.sh <resource-group> <storage-account> <event-hubs-namespace> <connector-object-id>
```

It creates 32 partitions, the Standard tier's maximum. That caps the number of tasks and can't be changed later on that tier. The connector's identity needs **Azure Event Hubs Data Receiver** on the event hub and **Storage Blob Data Reader** on the storage account.

If you set up the forwarding yourself, `PartitionKey` must be the dynamic value `data.url`. Without it, tasks can read the same blob at once and emit duplicates.

Build the plugin (Gradle, with JDK 17 installed for the tests):

```bash
gradle build
```

Unzip `build/distributions/kafka-connect-azure-flow-logs-0.1.0.zip` into a directory on the workers' `plugin.path`, then create a connector from [`examples/connector.json`](examples/connector.json). Use `StringConverter` for values: `JsonConverter` would wrap each record in a quoted string.

## Records

| Part | Content |
| --- | --- |
| Key | Blob name without its `y=/m=/d=/h=/m=` part, so each interface's records stay in order in one partition |
| Value | The flow log record's JSON, as a string. It still holds many flow tuples; they are not split up |
| Timestamp | The record's `time` field |
| Headers | `azure.storage.account`, `azure.storage.container`, `azure.storage.blob`, `azure.storage.blob.offset` |

## Configuration

| Property | Default | |
| --- | --- | --- |
| `topic` | required | Kafka topic to write to |
| `eventhub.namespace` | required | `<name>.servicebus.windows.net`, Standard tier or above |
| `eventhub.name` | required | Event hub that receives the events |
| `eventhub.connection.string` | | Instead of Entra ID. Needs Listen rights |
| `eventhub.group.id` | connector name | Consumer group that progress is stored under |
| `eventhub.auto.offset.reset` | `earliest` | Where to start without stored progress |
| `eventhub.consumer.*` | | Extra settings for the Kafka consumer |
| `storage.containers` | both flow log containers | Events for other containers are ignored |
| `storage.allowed.hosts` | `.blob.core.windows.net`, `.blob.storage.azure.net` | Hosts that Azure credentials may be sent to. Change for sovereign clouds |
| `storage.account.key`, `storage.sas.token` | | Instead of Entra ID |
| `storage.timeout.ms` | `60000` | Per request |
| `read.threads` | `8` | Blobs each task reads in parallel |
| `read.max.bytes` | `8388608` | Largest single read; bigger backlogs take several |
| `read.retry.ms` | `10000` | Delay before retrying a blob that could not be read |
| `azure.tenant.id`, `azure.client.id`, `azure.client.secret` | | Service principal, or `azure.client.id` alone for a user-assigned managed identity. Otherwise `DefaultAzureCredential` |

## Behaviour to know about

- **First start.** Events still retained in the event hub are read, and each of their blobs from its beginning. Blobs without a retained event are not.
- **Errors.** Being denied access to the event hub or a blob fails the task. Other storage errors are retried. A blob that isn't a valid flow log is logged and skipped.
- **More partitions.** After adding partitions (Premium or Dedicated tier), restart the connector so that they are read.
- **Hourly rollover.** The last minute of an hour is written to the old blob about 30 seconds into the next hour. Nothing marks a blob as finished, and the connector doesn't need it to.
- **Offsets** accumulate at one small key per blob, so one per interface per hour, in the Connect offsets topic.
