# Azure Service Bus transport

Events over Azure Service Bus topics and subscriptions, with the same publish, consume and settlement behaviour as the other transports ([transports](transports.md), [ADR 016](adr/016-azure-service-bus-events.md)).
Package: `PolyTransit.AzureServiceBus` (a separate package; RabbitMQ-only applications pull in no Azure SDK). **Events only**: commands, request/response and native scheduling are not supported and fail at startup.

```csharp
builder.Services.AddMessaging(o =>
{
    o.ApplicationName = "billing";                       // also the subscription name: at most 50 characters
    o.UseContractRegistry("https://registry.example.com");
    o.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>();
    o.UseAzureServiceBus(b =>
    {
        b.FullyQualifiedNamespace = "mynamespace.servicebus.windows.net";
        b.Credential = new DefaultAzureCredential();     // managed identity / Microsoft Entra ID; or b.ConnectionString = "..."
        b.ProvisioningMode = TransportProvisioningMode.VerifyExisting;   // default
        b.MaxConcurrentCalls = 4;
    });
});
```

Settings can also come from the `AzureServiceBus` configuration section (`ConnectionString`, `FullyQualifiedNamespace`, `ProvisioningMode`, `UseManagementApi`, `MaxConcurrentCalls`, `PrefetchCount`, `MaxAutoLockRenewalDuration`, `LockDuration`, `MaxDeliveryCount`, `MaxRetries`, `OperationTimeout`, `ShutdownTimeout`). `CreateIfMissing` requires `UseManagementApi` (checked at configuration time).

## Mapping

| PolyTransit | Service Bus |
| --- | --- |
| event contract `orders.order-submitted` | topic `orders.order-submitted` (up to 260 characters) |
| consuming application `billing` | subscription `billing` on each topic it consumes (up to 50 characters) |
| workers of one application | compete on that application's subscription |
| two applications | each gets its own copy |

## Provisioning and permissions

| Mode | Behaviour | Needs |
| --- | --- | --- |
| `VerifyExisting` (default) | creates nothing; fails at start naming a missing subscription (and a missing topic when the management API is used) | **Send** on the topics, **Listen** on the subscriptions (Azure RBAC: *Azure Service Bus Data Sender* and *Receiver*); **Manage** only for the topic check through the management API (`UseManagementApi`) |
| `CreateIfMissing` | creates missing topics and subscriptions, never alters existing ones | **Manage** on the namespace |

Create the entities in your infrastructure code. For each subscription, add the **target rule** (and remove the default rule) so retry copies reach only the failing application:

```
rule name   polytransit-target
SQL filter  [x-target-application] IS NULL OR [x-target-application] = '<application name>'
```

The transport also drops a copy addressed to another application, so a missing rule only wastes deliveries. Recommended subscription settings: lock duration 30-60 s (the SDK renews it), max delivery count 10, dead-lettering on.

## Behaviour

* **Publish:** returning means Service Bus accepted the message, not that anyone processed it. A timeout or communication failure is an *unknown* outcome (`PublishOutcomeUnknownException`): the message may exist; retry with the same message id and consumers deduplicate. A missing topic is *not sent* (`TransportResourceMissingException`).
* **Locks:** peek-lock; the SDK renews the lock while the handler runs, up to `MaxAutoLockRenewalDuration` (default 5 minutes). A handler that outlives it loses the lock; the message is delivered again and `polytransit.asb.lock_lost` counts it. Set it above your longest handler. `PrefetchCount` defaults to 0 because a prefetched message's lock is already ticking.
* **Retry:** a failing handler gets the configured retry schedule (initial delay, factor, jitter, max attempts): a copy is scheduled for that application's subscription and the original completed. `x-retry-count` counts attempts; deferral keeps the count.
* **Poison:** `Fault` and `Invalid` messages are dead-lettered with reason `fault` / `invalid` on that subscription; read them from its dead-letter queue. A message abandoned by failures reaches the subscription's max delivery count and is dead-lettered by the broker.
* **Shutdown:** in-flight handlers get `ShutdownTimeout`; then they are cancelled and their messages abandoned (delivered again immediately).
* **Health:** `ITransportStatus.IsConnected` (used by the host health check) is false before start, after a processor stops, and for 30 seconds after the last connection problem a receiver or sender reported (the SDK reconnects by itself).
* **Metrics** (meter `PolyTransit.AzureServiceBus`): `polytransit.asb.published`, `.publish_failed` (outcome), `.settled` (disposition), `.abandoned`, `.lock_lost`.
* **Correlation, causation, trace context, contract version and source** are application properties, delivered unchanged.

## Limitations

* Events only (PT-804 adds commands). No request/response, native scheduling, sessions, partitioned or duplicate-detection features.
* A topic with no subscription accepts and drops a message (no unroutable detection).
* Retry copies get a fresh broker message id (the PolyTransit id stays in the `x-message-id` property), so a pre-provisioned topic with duplicate detection on does not drop them; the original publish uses the PolyTransit id as the broker id, so a publisher retry after an unknown outcome is de-duplicated by such a topic.
* Subscription names are limited to 50 characters, so `ApplicationName` must be too.
* At-least-once: a crash between scheduling a retry copy and completing the original delivers the message twice, with the same message id.

## Tests

* `dotnet test dotnet/tests/PolyTransit.AzureServiceBus.Tests`: options, names, registration, capability reporting.
* `dotnet test dotnet/tests/PolyTransit.IntegrationTests --filter "FullyQualifiedName~AzureServiceBusTransportConformance"`: the shared [conformance suite](transport-conformance.md) against the **Service Bus emulator** in a container (Docker; the emulator needs a SQL Server container, started for you, and a licence acceptance that Testcontainers sets). The emulator has no management API, so it runs `VerifyExisting` over pre-created entities.
* `AzureServiceBusRealNamespaceTests` (`CreateIfMissing` against a real namespace) runs only when `POLYTRANSIT_ASB_CONNECTION_STRING` is set to a disposable Standard-tier namespace connection string with Manage rights; it creates and deletes a uniquely named topic.
