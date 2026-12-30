# Azure Service Bus

You can run events and commands over Azure Service Bus from .NET, Python, TypeScript and Go, choose between creating the entities or verifying existing ones, and give each application only the permissions it needs.

## At a glance

- **Events and commands:** events use a topic per contract and a subscription per application; commands go to the receiving endpoint's queue.
- **Create or verify:** `VerifyExisting` is the default and creates nothing; `CreateIfMissing` creates missing entities and needs the management API.
- **Least privilege:** give each application only Send and Listen on its own entities, preferably through a managed identity.
- **Same wire everywhere:** the same entity names and headers (as application properties) in .NET, Python, TypeScript and Go.
- **Lock renewal built in:** the transport renews the message lock while a handler runs, up to a limit you set.
- **Honest limits:** no broker-native scheduling (scheduled messages go through the [scheduling gateway](/guide/scheduling), which can dispatch to Azure Service Bus), and delivery is at-least-once.

## Install

::: code-group

```bash [.NET]
dotnet add package PolyTransit.AzureServiceBus --prerelease
```

```bash [Python]
pip install --pre "polytransit[azure]"
```

```bash [TypeScript]
npm install @azure/service-bus @azure/identity
# then: import { AzureServiceBusTransport } from "polytransit/azure-servicebus"
```

```bash [Go]
go get github.com/tomlazelle/PolyTransitProject/go/azureservicebus
```

:::

::: warning Support
The Go adapter is its own module, tagged with the core at each release (`go/azureservicebus/v0.1.0-alpha.4` is the current one): `go get github.com/tomlazelle/PolyTransitProject/go/azureservicebus@v0.1.0-alpha.4`. See [Installation](/getting-started/installation).
:::

Importing the adapter without its SDK fails with an error that names the missing package. `import polytransit`, or the core package in any SDK, never loads the Azure SDK.

## Configure

The application name is also the subscription name, so it can be at most 50 characters.

::: code-group

```csharp [.NET]
using Azure.Identity;
using PolyTransit.Client.Hosting;
using PolyTransit.AzureServiceBus;
using PolyTransit.Transport;

builder.Services.AddMessaging(o =>
{
    o.ApplicationName = "billing";
    o.UseContractRegistry("https://registry.example.com");
    o.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>();
    o.UseAzureServiceBus(b =>
    {
        b.FullyQualifiedNamespace = "mynamespace.servicebus.windows.net";
        b.Credential = new DefaultAzureCredential();            // or b.ConnectionString = "..."
        b.ProvisioningMode = TransportProvisioningMode.VerifyExisting;   // default
        b.MaxConcurrentCalls = 4;
    });
});
```

```python [Python]
from azure.identity.aio import DefaultAzureCredential
from polytransit import Messaging
from polytransit.azure_servicebus import AzureServiceBusOptions, AzureServiceBusTransport

transport = AzureServiceBusTransport("billing", AzureServiceBusOptions(
    fully_qualified_namespace="mynamespace.servicebus.windows.net",
    credential=DefaultAzureCredential(),          # or connection_string="Endpoint=sb://..."
))
m = Messaging("billing", transport=transport, registry_url="https://registry.example.com")
m.publishes("billing.invoice-issued:1.0")
m.consumes("orders.order-submitted:1.0", on_order_submitted)
async with m:
    await m.publish("billing.invoice-issued", {"orderId": "o-1"})
```

```ts [TypeScript]
import { DefaultAzureCredential } from "@azure/identity";
import { Messaging } from "polytransit";
import { AzureServiceBusTransport } from "polytransit/azure-servicebus";

const transport = new AzureServiceBusTransport("billing", {
  fullyQualifiedNamespace: "mynamespace.servicebus.windows.net",
  credential: new DefaultAzureCredential(),       // or connectionString: "Endpoint=sb://..."
});
const m = new Messaging({ applicationName: "billing", transport, registryUrl: "https://registry.example.com" });
m.publishes("billing.invoice-issued:1.0");
m.consumes("orders.order-submitted:1.0", onOrderSubmitted);
await m.start();
await m.publish("billing.invoice-issued", { orderId: "o-1" });
```

```go [Go]
import (
    "github.com/Azure/azure-sdk-for-go/sdk/azidentity"
    polytransit "github.com/tomlazelle/PolyTransitProject/go"
    "github.com/tomlazelle/PolyTransitProject/go/azureservicebus"
)

cred, _ := azidentity.NewDefaultAzureCredential(nil)
transport, err := azureservicebus.New("billing", azureservicebus.Options{
    FullyQualifiedNamespace: "mynamespace.servicebus.windows.net",
    Credential:              cred,                // or ConnectionString: "Endpoint=sb://..."
})
m, err := polytransit.New(polytransit.Config{ApplicationName: "billing", Transport: transport, RegistryURL: "https://registry.example.com"})
m.Publishes("billing.invoice-issued:1.0")
m.Consumes("orders.order-submitted:1.0", onOrderSubmitted)
err = m.Start(ctx)
id, err := m.Publish(ctx, "billing.invoice-issued", map[string]string{"orderId": "o-1"})
```

:::

Set exactly one of a connection string or a namespace with a credential. Use a managed identity (`DefaultAzureCredential`) in production. In .NET, settings also come from the `AzureServiceBus` configuration section.

You pass the transport to `Messaging`; it is not chosen from a URL. RabbitMQ options such as `prefetch`, `queue_type` and `confirm_timeout` are refused together with a custom transport: set Service Bus settings on the transport options.

Frequently used options (defaults in parentheses):

| Setting | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- |
| Concurrent messages per subscription (1) | `MaxConcurrentCalls` | `max_concurrent_calls` | `maxConcurrentCalls` | `MaxConcurrentCalls` |
| Longest lock renewal while a handler runs (5 min) | `MaxAutoLockRenewalDuration` | `max_auto_lock_renewal_duration` (s) | `maxAutoLockRenewalMs` | `MaxLockRenewal` |
| Lock duration of entities it creates (60 s) | `LockDuration` | `lock_duration` | `lockDurationSeconds` | `LockDuration` |
| Deliveries before the broker dead-letters (10) | `MaxDeliveryCount` | `max_delivery_count` | `maxDeliveryCount` | `MaxDeliveryCount` |
| Send timeout, then outcome unknown (30 s) | `OperationTimeout` | `operation_timeout` | `operationTimeoutMs` | `OperationTimeout` |
| Use the management API (on) | `UseManagementApi` | `use_management_api` | `useManagementApi` | `DisableManagementAPI` (inverted) |

Set the lock renewal above your longest handler. A handler that outlives it loses the lock and the message is delivered again.

## Entities and provisioning

Which topics, subscriptions and queues exist, who creates them, and which rights each identity needs are on [Azure Service Bus: entities and topology](/transports/azure-service-bus-topology).

## Commands

A command goes to the queue of the receiving endpoint. The receiving application creates (or verifies) that queue when it registers its command handler. A sender needs only Send on the queue and never creates it, so a mistyped endpoint is an error, not a new queue.

| Situation | Result |
| --- | --- |
| The queue does not exist | endpoint-not-found error (unroutable); the command is never sent as an event |
| The queue exists and holds the command | accepted, whether or not a worker is running |
| The topic for an event does not exist | not sent (resource-missing error) |
| Timeout or communication failure | unknown outcome; a retry is a new message, so consumers must be idempotent |

See [Commands](/guide/commands) for the sending and handling API.

## Limits

::: warning Support
Request and response work in all four SDKs through a session-enabled reply queue. Native scheduling is not supported on this transport in any SDK and fails with an unsupported-capability error. Registry notifications are announced on the topic `polytransit.contracts` (set `Notifications:Transport=azureservicebus` on the registry) and .NET listens with `UseAzureContractNotifications` / `RefreshContractsOnAzureNotification`: each instance creates its own `ntf-<id>` subscription (needs Manage on the topic, deleted at stop) or reads a named subscription (`NotificationSubscription`); Python (`notification_subscription`), TypeScript (`notificationSubscription`) and Go (`NotificationSubscription`) listen the same way; to schedule, use the [scheduling gateway](/guide/scheduling) with `Gateway__Transport=azureservicebus`. A topic with no subscription accepts and drops a message, so there is no unroutable detection. Sessions, partitioning and duplicate-detection features are not used. Per-language details are in `docs/feature-matrix.json`.
:::

- Delivery is at-least-once. Make handlers idempotent or turn on the [inbox](/guide/idempotency).
- Subscription names are limited to 50 characters.
- Failed messages go to the entity's dead-letter queue, with reason `fault` or `invalid`. The `polytransit-admin` tool does not read them; in all four SDKs a library (`AzureFailedMessageAdmin`; in Go `FailedMessageAdmin`) inspects, counts and replays them (see [Inspecting and replaying failures](/operations/replay)).
- The [outbox](/guide/outbox) dispatches events and commands through this transport.

## Next

- [Azure Service Bus: entities and topology](/transports/azure-service-bus-topology)
- [Choosing a transport](/transports/overview)
- [Commands](/guide/commands)
- [Running in production](/operations/running)
- [Cloud operations: permissions, costs and shutdown](/operations/cloud-operations)

## Going deeper

- [Azure Service Bus (.NET)](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus.md)
- [Python](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus-python.md), [TypeScript](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus-typescript.md), [Go](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus-go.md)
