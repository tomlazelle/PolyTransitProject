# Azure Service Bus transport

Events over Azure Service Bus topics and subscriptions and point-to-point commands over queues, with the same publish, consume and settlement behaviour as the other transports ([transports](transports.md), ADR 016).
Package: `PolyTransit.AzureServiceBus` (a separate package; RabbitMQ-only applications pull in no Azure SDK). The Go SDK has an events and commands adapter in its own module ([Azure Service Bus (Go)](azure-service-bus-go.md)), the TypeScript SDK has an events and commands adapter ([Azure Service Bus (TypeScript)](azure-service-bus-typescript.md)), and the Python SDK has an events and commands adapter with the same entity names and wire format: [Azure Service Bus (Python)](azure-service-bus-python.md). The .NET adapter carries events, commands and request/response; native scheduling is not supported and fails at startup.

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
* Request/response is supported in .NET, Python, TypeScript and Go, see [Request/response](#requestresponse) below.

## Request/response

The .NET, Python, TypeScript and Go adapters implement request/response as designed in [request-response-cloud-design.md](request-response-cloud-design.md). A request is a command to `<endpoint>/<contract>._command` with the request timeout as the message's time to live. Replies go through **one session-enabled queue per application**, `<application>._reply`, and **one session per process**: the reply address stays the protocol string `<application>._reply.<32 hex>` and the hex part is the session id. Only the process that owns the session receives the reply, so several instances of the same application never see each other's replies.

* **Who creates the queue.** The *requesting* application, when it starts: `CreateIfMissing` creates it (`RequiresSession = true`, time to live 1 hour, max delivery count 1, no dead-lettering on expiry; needs Manage), `VerifyExisting` fails startup naming the queue if it is missing or does not require sessions (Listen). A *responder* needs only **Send** on the requester's reply queue and never creates it; a reply to a queue that does not exist is a failed reply (logged), never a created queue.
* **Reply address safety.** A responder replies only to an address matching `<application>._reply.<32 lower-case hex>`; the queue and session are derived from the validated address, so a hostile `x-reply-to` cannot name any other entity.
* **Durable replies.** Service Bus has no transient messages: a reply is durable until its time to live: one minute (a live caller receives it in milliseconds), or the time left until `x-expires-at` when a response carries that header (1 second to 1 hour). A reply to a caller that is gone cannot be detected at send time: it expires unread (dead-lettering on expiry is off). The reply queue's max delivery count is 1, so a reply abandoned by the receiver (a lost session lock, a cancelled callback at shutdown) goes to the queue's dead-letter queue: nothing reads it, and it counts as a lost reply, i.e. a timeout.
* **Requests keep their deadline.** A request is sent with the request timeout as its time to live, and a retry copy of it lives only for what is left. Keep dead-lettering on expiry off on command queues that serve requests: otherwise an expired request lands in the dead-letter queue, where the failed-message replay would run it for a caller that is long gone.
* **A reply that cannot be sent.** A reply to an application whose `<application>._reply` queue does not exist is dropped and logged (nobody is waiting, and the queue is never created); any other failure (authorization, unavailable broker) is an error of the handler delivery, which is retried like any other.
* **Unmatched or late replies** are dropped by `Messaging` (no pending request), exactly as on RabbitMQ.
* **Emulator.** The emulator supports session queues; its entities come from the configuration file (`RequiresSession: true` on `<application>._reply`). Tests: `AzureRequestResponseTests` (the whole stack) and the shared transport conformance scenarios, which RabbitMQ also passes; Python: `python/tests/test_azure_servicebus.py`.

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

## Reliability: how settlement maps to Service Bus

| PolyTransit result | Service Bus action | Notes |
| --- | --- | --- |
| `Ack` | complete | |
| `Retry` (attempts left) | schedule a copy for the retry delay, then complete the original | `x-retry-count` counts PolyTransit attempts; the copy is a new broker delivery |
| `Defer` | schedule a copy, then complete; no attempt is spent | |
| `Fault` (attempts exhausted) | dead-letter, reason `fault` | description is the failure reason; `x-error-consumer`, `x-error-timestamp` (UTC) added |
| `Invalid` | dead-letter, reason `invalid` | description is the reason; `x-invalid-errors` (JSON path/message list), `x-invalid-consumer`, `x-invalid-timestamp` (UTC) added |
| `Discard` | complete | dropped on purpose, by the handler's decision |
| handler throws, connection or lock lost | abandon (after a 1 second pause) | the broker redelivers; its own delivery count applies |
| shutdown timeout elapsed | abandon | another worker gets it immediately |

* **Two counters, no conflict.** PolyTransit's retry count (`x-retry-count`, the configured schedule) governs *handler* failures: each retry is a fresh copy, so the broker's delivery count restarts at 1. The broker's *max delivery count* governs *infrastructure* failures (a crash, a lost lock, an exception that escapes the handler): the message is abandoned, redelivered, and dead-lettered by the broker with reason `MaxDeliveryCountExceeded` after that many deliveries. A message therefore ends up in the dead-letter queue either way and is never dropped silently. The 1 second pause before an abandon bounds the redelivery rate of a broken dependency; a lower bound on the time to dead-letter is `MaxDeliveryCount` seconds.
* **Lock expiry.** Locks are renewed while a handler runs (up to `MaxAutoLockRenewalDuration`). If renewal fails or the handler outlives it, the broker redelivers; the old handler's completion is refused and logged, and `polytransit.asb.lock_lost` counts it. The same message id arrives again, so handlers must tolerate duplicates: use the [inbox](idempotency.md), which acknowledges a duplicate without running the handler. Tested: a handler more than twice as long as the lock is not redelivered while it runs; with renewal off, the redelivery carries the same message id.
* **Settlement ambiguity.** A completion that fails after the handler succeeded (a connection loss) leaves the message to be delivered again; a scheduled retry copy followed by a failed completion delivers twice. Both are at-least-once with the same message id, never loss.
* **Outbox.** Both the built-in and the standalone outbox dispatch events and commands through this transport; an unknown publish outcome keeps the row pending and the retry reuses the message id (tested by the shared conformance suite). A command row for an endpoint whose queue does not exist is reported unroutable and retried or failed by the outbox policy.
* **Native scheduled messages are not the scheduling API.** The transport schedules only its own retry copies. `IMessageScheduler` and the schedule providers are unchanged; scheduled messages reach Azure Service Bus through the scheduling gateway (`Gateway__Transport=azureservicebus`, [scheduling-gateway.md](scheduling-gateway.md)), which publishes through this transport at the due time, and `DelayedDelivery` is not declared.

## Operating it

**Dead-letter queues.** Every subscription and command queue has its own dead-letter queue (`<entity>/$deadletterqueue`; a subscription's is `topic/Subscriptions/<app>/$deadletterqueue`). Reasons: `fault`, `invalid` (PolyTransit, with the diagnostic properties above and the body unchanged), `MaxDeliveryCountExceeded`, `TTLExpiredException` (only when dead-lettering on expiry is enabled). The `x-message-id` property identifies the original message in every case.

**Inspect and count (.NET library).** `PolyTransit.AzureServiceBus.Admin.AzureFailedMessageAdmin` lists and counts failed messages, read-only, using *peek* (nothing is locked, delivered again or removed):

```csharp
await using var admin = new AzureFailedMessageAdmin(new AzureServiceBusOptions { ConnectionString = cs });   // or FullyQualifiedNamespace + Credential
IReadOnlyList<FailedMessageRecord> failed = await admin.InspectEventsAsync("orders.order-submitted", application: "shipping", limit: 20);
IReadOnlyList<FailedMessageRecord> commands = await admin.InspectCommandsAsync(endpoint: "shipping", contract: "orders.ship");
FailedMessageCount depth = await admin.CountEventsAsync("orders.order-submitted", "shipping");
```

Each `FailedMessageRecord` is the normalized record of [failed-messages-design.md](failed-messages-design.md): the canonical `messageId`, contract and version, consumer, original destination (`topic/Subscriptions/app` or the command queue), the native address (`.../$deadletterqueue`), `failureStage`, the native reason and description, correlation and trace ids, replay history and size. A value the broker does not give is `null`: a message the broker moved itself (`MaxDeliveryCountExceeded`, TTL expiry) has no `failureStage` and no consumer, and Service Bus gives no first-failure or dead-letter time. The body is only included with `showPayload: true`, and for an `invalid` message the validation text (which can quote payload values) shows only the failing paths unless the payload was asked for. `nativeDescription` is the text the consumer reported as the reason (RabbitMQ's `x-error-reason` is shown the same way), so never put payload values in a reason. `source: FailedMessageSource.TransferDeadLetter` reads the transfer dead-letter queue (not verifiable on the emulator, which cannot peek it; checked on a real namespace by #295).

Permissions: **receive rights on the entity** (the `Azure Service Bus Data Receiver` role) are enough to inspect. An exact count from the management API (`UseManagementApi = true`, the default) needs **Manage** rights and says `management-api`; with `UseManagementApi = false` the count is made by peeking (up to 10,000 messages) and says `peek`, with `Exact = false` when it hit that limit. Without the right permission the call throws `UnsupportedTransportCapabilityException` naming it. The transport reports `FailedMessageInspect`, `FailedMessageCount` and `FailedMessageReplay`; **purge is not offered** (reserved), and `polytransit-admin` still reads RabbitMQ only.

**Replay (.NET library).** The same class replays, in bounded batches and never in a loop of its own:

```csharp
await using var admin = new AzureFailedMessageAdmin(options, audit: line => logger.LogWarning("{Audit}", line));
ReplayReport dry = await admin.ReplayEventsAsync("orders.order-submitted", "shipping", new ReplayOptions(Limit: 10, DryRun: true));   // lists, sends and settles nothing
ReplayReport run = await admin.ReplayEventsAsync("orders.order-submitted", "shipping", new ReplayOptions(["<message id>"]));       // only these ids
ReplayReport cmds = await admin.ReplayCommandsAsync("shipping", "orders.ship");                                                    // back into the command queue
if (run.Failure is not null) { /* the run stopped: treat as failed */ }
```

For each message it sends a copy and completes the dead-lettered original **only after the broker accepted the copy**. The copy keeps `x-message-id`, correlation, causation, trace and source, gets a fresh broker `MessageId`, loses `x-retry-*`, `x-error-*`, `x-invalid-*` and the dead-letter reason, gains `x-replay-count`, `x-replayed-at` and `x-replayed-from`, and an event copy is addressed to the failing application only (`x-target-application`). If a copy is not accepted the original stays, the run stops and `ReplayReport.Failure` says so; if the copy was accepted but the original could not be completed (lock lost) the run also stops and a second run can replay it again, which at-least-once delivery and the inbox tolerate. A message another operator holds locked is not returned by the broker, so two operators never replay the same message twice. A run takes at most `Limit` messages (default 10, at most 1000) and sets `Incomplete` when more may remain. `audit` receives one line per replayed message and per stop. Permissions: receive rights on the dead-letter queue and **send** rights on the topic or queue (the `Data Receiver` and `Data Sender` roles); without them the call throws `UnsupportedTransportCapabilityException`. A dry run peeks (no lock); selecting by id releases the other messages, which raises their broker delivery count by one. Purge is deliberately not implemented.

**Recovery and replay policy.**
1. Alert on any dead-letter queue depth above zero (metric *Dead-lettered messages* on the entity, or `polytransit.asb.settled{disposition=Fault|Invalid}`).
2. Read the reason and properties (`Azure Service Bus Explorer` in the portal, or `ServiceBusReceiver` with `SubQueue.DeadLetter`). For `invalid` messages, fix the producer or the contract; for `fault`, fix the consumer or its dependency.
3. Replay by sending the parked body again to the *same entity* with the *same* `x-message-id` and headers (the inbox then suppresses it if it was in fact processed) but a *fresh broker `MessageId`* (see [message identity](transports.md#message-identity-and-replay): the canonical identity is the `x-message-id` property, and a duplicate-detecting topic would otherwise drop the replay), without the retry-count and failure properties (`x-retry-*`, `x-error-*`, `x-invalid-*`) so the replay gets a full set of attempts, and complete the dead-lettered copy only after the send succeeds. For an event on a topic, send to the topic with `x-target-application` set to the failing application so other subscribers do not receive it again:

```csharp
await using var dead = client.CreateReceiver("orders.order-submitted", "billing", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
await using var sender = client.CreateSender("orders.order-submitted");
while (true)
{
    var batch = await dead.ReceiveMessagesAsync(50, TimeSpan.FromSeconds(5));
    if (batch.Count == 0) break;                       // drained: the script ends
    foreach (var parked in batch)
    {
        var copy = new ServiceBusMessage(parked.Body) { ContentType = parked.ContentType, MessageId = Guid.NewGuid().ToString("N"), CorrelationId = parked.CorrelationId };
        foreach (var (key, value) in parked.ApplicationProperties)   // keep the identity and trace headers; drop retry and failure state so the replay gets a full set of attempts
            if (key is not ("x-retry-count" or "x-retry-reason" or "x-retry-timestamp" or "DeadLetterReason" or "DeadLetterErrorDescription") && !key.StartsWith("x-error-") && !key.StartsWith("x-invalid-"))
                copy.ApplicationProperties[key] = value;
        copy.ApplicationProperties["x-target-application"] = "billing";
        var replays = parked.ApplicationProperties.TryGetValue("x-replay-count", out var n) && int.TryParse(n?.ToString(), out var c) ? c : 0;
        copy.ApplicationProperties["x-replay-count"] = (replays + 1).ToString();                                   // the audit trail the RabbitMQ admin tool also writes (protocol 6.4)
        copy.ApplicationProperties["x-replayed-at"] = DateTimeOffset.UtcNow.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'");
        copy.ApplicationProperties["x-replayed-from"] = "orders.order-submitted/Subscriptions/billing/$deadletterqueue";
        await sender.SendMessageAsync(copy);
        await dead.CompleteMessageAsync(parked);       // only after the send succeeded
    }
}
```

For a command queue, send to the queue itself (`billing/orders.cancel-order._command`) and omit the target property. Do not replay in bulk before the cause is fixed: the messages will park again.

**Monitoring.** Entity metrics: active, scheduled and dead-lettered message counts and incoming/outgoing messages per queue and subscription; PolyTransit metrics (`PolyTransit.AzureServiceBus` meter): `published`, `publish_failed{outcome}`, `settled{disposition}`, `abandoned`, `lock_lost`. Alert on growing active count with no throughput (no workers or stuck handlers), on `lock_lost` (handlers outlive the lock renewal), on `publish_failed{outcome=unknown}`, and on `ITransportStatus.IsConnected` through the host health check.

**IAM / RBAC.** Give each application identity the least it needs, scoped to the entities rather than the namespace:

| Role (built-in) | Scope | For |
| --- | --- | --- |
| *Azure Service Bus Data Sender* | topics it publishes to, command queues it sends to | publishing, sending commands, and the retry copies it schedules back onto its own entities |
| *Azure Service Bus Data Receiver* | its own subscriptions and command queues, and their dead-letter queues | consuming, settling, dead-lettering |
| *Azure Service Bus Data Owner* (or custom *Manage*) | namespace | only `CreateIfMissing` and the management-API topic check; use it in development or in a provisioning job, not in production application identities |

An application that consumes and retries needs **both** Sender and Receiver on its own entities: a retry copy is a send. Missing rights surface as `TransportResourceMissingException` ("Not authorized to ...") at startup, or as a *rejected* publish.

**Topology migration.** Entities are never altered by the transport. To change one (a lock duration, a rule, a rename): create the new entity alongside, deploy consumers that read it, switch publishers, drain the old entity (zero active and scheduled messages, dead letters handled), then delete it. Renaming an application renames its subscription and command queue, so treat it as a migration. Never delete a subscription with messages you still need: they go with it.

## Limitations

* No native scheduling, partitioned or duplicate-detection features; sessions are used only by the request/response reply queue.
* A topic with no subscription accepts and drops a message (no unroutable detection).
* Retry copies get a fresh broker message id (the PolyTransit id stays in the `x-message-id` property), so a pre-provisioned topic with duplicate detection on does not drop them; the original publish uses the PolyTransit id as the broker id, so a publisher retry after an unknown outcome is de-duplicated by such a topic.
* Subscription names are limited to 50 characters, so `ApplicationName` must be too.
* At-least-once: a crash between scheduling a retry copy and completing the original delivers the message twice, with the same message id.

## Tests

* `dotnet test dotnet/tests/PolyTransit.AzureServiceBus.Tests`: options, names, registration, capability reporting.
* `dotnet test dotnet/tests/PolyTransit.IntegrationTests --filter "FullyQualifiedName~AzureServiceBusTransportConformance"`: the shared [conformance suite](transport-conformance.md) against the **Service Bus emulator** in a container (Docker; the emulator needs a SQL Server container, started for you, and a licence acceptance that Testcontainers sets). The emulator has no management API, so it runs `VerifyExisting` over pre-created entities.
* `AzureServiceBusReliabilityTests` (same emulator): lock loss, native delivery counting and pacing, dead-letter reasons and diagnostics, inbox duplicate suppression. Entities in the emulator lock deliveries for 5 seconds and allow 10 deliveries.
* `AzureServiceBusRealNamespaceTests` (`CreateIfMissing` events and commands, missing endpoint and dead-lettering against a real namespace) runs only when `POLYTRANSIT_ASB_CONNECTION_STRING` is set to a disposable Standard-tier namespace connection string with Manage rights; it creates and deletes a uniquely named topic.

## Contract notifications (.NET listener; other SDKs follow)

The registry announces a published contract on the topic `polytransit.contracts` (`Notifications:Transport=azureservicebus`; design `docs/contract-notifications-cloud-design.md`; the topic is created by your infrastructure code). A .NET application that calls `UseAzureContractNotifications(handler)` or `RefreshContractsOnAzureNotification()` listens on its own subscription `ntf-<32 hex>` (auto-delete after one hour idle, message time to live 10 minutes, deleted at a graceful stop, recreated if the broker removed it). Creating it needs `CreateIfMissing` with the management API and Manage on the topic. With `AzureServiceBusOptions.NotificationSubscription` it listens on an existing subscription (Listen is enough) and creates nothing; this is the only mode on the emulator, which has no management API. Notifications are best effort (duplicates and malformed bodies are dropped; a resync reconciles with the registry at most once a minute). The adapter declares `TransportCapabilities.ContractNotifications` while a listener is configured.
