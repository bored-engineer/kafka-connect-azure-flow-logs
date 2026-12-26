#!/usr/bin/env bash
# Forwards flow log events of an existing storage account to a new event hub, and lets the connector's
# identity read both. Needs the Azure CLI, signed in as an Owner of the resource group.
#
# Usage: setup.sh <resource-group> <storage-account> <event-hubs-namespace> <connector-object-id> [partitions]
set -euo pipefail

rg=$1 storage=$2 namespace=$3 principal=$4
partitions=${5:-32} # cannot be changed later on the Standard tier, and limits the number of tasks
hub=flowlogs

read -r storage_id location < <(
  az storage account show -g "$rg" -n "$storage" --query '[id,primaryLocation]' -o tsv | paste -s -)

# Use Standard so the event hub can be read over either Kafka or AMQP.
az eventhubs namespace create -g "$rg" -n "$namespace" -l "$location" --sku Standard -o none
az eventhubs eventhub create -g "$rg" --namespace-name "$namespace" -n "$hub" \
  --partition-count "$partitions" --cleanup-policy Delete --retention-time-in-hours 168 -o none
hub_id=$(az eventhubs eventhub show -g "$rg" --namespace-name "$namespace" -n "$hub" --query id -o tsv)

az role assignment create --assignee "$principal" --scope "$hub_id" \
  --role "Azure Event Hubs Data Receiver" -o none
az role assignment create --assignee "$principal" --scope "$storage_id" \
  --role "Storage Blob Data Reader" -o none

# Subscribing at the source lets Event Grid use the storage account's system topic.
# The partition key keeps all events of a blob in one partition. The connector relies on it.
az eventgrid event-subscription create --source-resource-id "$storage_id" -n kafka-flowlogs \
  --endpoint-type eventhub --endpoint "$hub_id" \
  --delivery-attribute-mapping PartitionKey dynamic data.url \
  --event-delivery-schema cloudeventschemav1_0 \
  --included-event-types Microsoft.Storage.BlobCreated \
  --subject-begins-with /blobServices/default/containers/insights-logs- \
  --subject-ends-with /PT1H.json \
  --advanced-filter data.api StringIn PutBlockList -o none

echo "eventhub.namespace=$namespace.servicebus.windows.net"
echo "eventhub.name=$hub"
