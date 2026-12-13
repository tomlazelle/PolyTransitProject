# Azure Service Bus transport

Events over Azure Service Bus topics and subscriptions and point-to-point commands over queues, with the same publish, consume and settlement behaviour as the other transports ([transports](transports.md), [ADR 016](adr/016-azure-service-bus-events.md)).
Package: `PolyTransit.AzureServiceBus` (a separate package; RabbitMQ-only applications pull in no Azure SDK). Events and commands; request/response and native scheduling are not supported and fail at startup.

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
| command contract `orders.cancel-order` to endpoint `billing` | queue `billing/orders.cancel-order._command` (up to 260 characters) |
| workers of endpoint `billing` | compete on that queue |

## Commands

`ICommandSender.SendAsync("billing", command)` sends to the queue `<endpoint>/<contract>._command`, and the application named `billing` consumes it when it registers a command handler (`AddCommandHandler`). Differences from RabbitMQ:

* **Queue name.** The endpoint and contract are joined with `/`, which an endpoint name cannot contain, so two (endpoint, contract) pairs never share a queue. (The RabbitMQ name joins them with `.`; the queues are separate brokers' resources, so the difference is invisible to applications.)
* **Missing endpoint.** RabbitMQ returns a *mandatory* publish whose queue does not exist; Service Bus refuses a send to an entity that does not exist (*entity not found*). Both surface as `EndpointNotFoundException` (publish outcome *unroutable*), never silently dropped and never sent as an event. Once the queue exists, a send is *accepted* when Service Bus holds it, whether or not a worker is running: acceptance is not processing, and a command waits (up to the queue's time to live) for a worker.
* **Who creates the queue.** The *receiving* application, when it starts its command handler: `CreateIfMissing` creates it (Manage rights), `VerifyExisting` (default) fails startup naming it if infrastructure code has not (Listen rights). A sender needs only **Send** on the queue and never creates one, so a typo in an endpoint name is an error, not a new queue.
* **Competition.** Workers of one endpoint share the queue, so each command goes to exactly one of them. Command queues carry no application filter or target rule.
* **Settlement.** The same as events: `Ack` completes; `Retry` and `Defer` schedule a copy back onto the queue and complete the original; `Fault` and `Invalid` dead-letter with reason `fault` / `invalid` (read them from the queue's dead-letter queue); a handler cancelled at shutdown abandons the message for another worker. At-least-once: a crash between scheduling a copy and completing can deliver twice with the same message id.
* **Provisioned queue settings.** Lock duration 30-60 s, max delivery count 10, dead-lettering on message expiry as you prefer; sessions and duplicate detection are not used. No `UnroutableDetection` capability is declared: it describes publishes to something with no receivers, and a command to a missing queue is always reported.
* Request/response stays unsupported until the base send and receive semantics are proven.

## Provisioning and permissions

| Mode | Behaviour | Needs |
| --- | --- | --- |
| `VerifyExisting` (default) | creates nothing; fails at start naming a missing subscription (and a missing topic when the management API is used) | **Send** on the topics and command queues, **Listen** on the subscriptions and the application's own command queues (Azure RBAC: *Azure Service Bus Data Sender* and *Receiver*); **Manage** only for the topic check through the management API (`UseManagementApi`) |
| `CreateIfMissing` | creates missing topics, subscriptions and command queues, never alters existing ones | **Manage** on the namespace |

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

* No request/response, native scheduling, sessions, partitioned or duplicate-detection features.
* A topic with no subscription accepts and drops a message (no unroutable detection).
* Retry copies get a fresh broker message id (the PolyTransit id stays in the `x-message-id` property), so a pre-provisioned topic with duplicate detection on does not drop them; the original publish uses the PolyTransit id as the broker id, so a publisher retry after an unknown outcome is de-duplicated by such a topic.
* Subscription names are limited to 50 characters, so `ApplicationName` must be too.
* At-least-once: a crash between scheduling a retry copy and completing the original delivers the message twice, with the same message id.

## Tests

* `dotnet test dotnet/tests/PolyTransit.AzureServiceBus.Tests`: options, names, registration, capability reporting.
* `dotnet test dotnet/tests/PolyTransit.IntegrationTests --filter "FullyQualifiedName~AzureServiceBusTransportConformance"`: the shared [conformance suite](transport-conformance.md) against the **Service Bus emulator** in a container (Docker; the emulator needs a SQL Server container, started for you, and a licence acceptance that Testcontainers sets). The emulator has no management API, so it runs `VerifyExisting` over pre-created entities.
* `AzureServiceBusRealNamespaceTests` (`CreateIfMissing` against a real namespace) runs only when `POLYTRANSIT_ASB_CONNECTION_STRING` is set to a disposable Standard-tier namespace connection string with Manage rights; it creates and deletes a uniquely named topic.
