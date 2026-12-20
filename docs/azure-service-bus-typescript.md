# Azure Service Bus transport (TypeScript)

Contract-governed **events** over Azure Service Bus topics and subscriptions (PT-933) and point-to-point **commands** over queues (PT-934) for the TypeScript SDK. It uses the same entity names, message properties and settlement behaviour as the
.NET adapter ([Azure Service Bus (.NET)](azure-service-bus.md), ADR 016) and the [Python adapter](azure-service-bus-python.md), so a TypeScript producer and a .NET or
Python consumer (or the reverse) exchange real Service Bus messages. **Native scheduling is not supported** here (request/response and registry notifications are, [below](#requestresponse)) and fails
explicitly (`UnsupportedTransportCapabilityError`); settlement, retry, dead-lettering and the PostgreSQL outbox through this adapter are covered below (PT-935).

The adapter is a separate entry point with an optional peer dependency: `npm install @azure/service-bus` (and `@azure/identity` for managed identity or Microsoft Entra ID), then
`import { AzureServiceBusTransport } from "polytransit/azure-servicebus"`. `import "polytransit"` never loads an Azure SDK, so a RabbitMQ-only application is unaffected; importing the subpath without
`@azure/service-bus` fails with the module-not-found error naming it.

```ts
import { DefaultAzureCredential } from "@azure/identity";
import { Messaging } from "polytransit";
import { AzureServiceBusTransport } from "polytransit/azure-servicebus";

const transport = new AzureServiceBusTransport("billing", {       // "billing" is also the subscription name: at most 50 characters
  fullyQualifiedNamespace: "mynamespace.servicebus.windows.net",
  credential: new DefaultAzureCredential(),                        // managed identity / Entra ID; or connectionString: "Endpoint=sb://..."
});
const m = new Messaging({ applicationName: "billing", transport, registryUrl: "https://registry.example.com" });
m.publishes("billing.invoice-issued:1.0");
m.consumes("orders.order-submitted:1.0", onOrderSubmitted);
await m.start();
await m.publish("billing.invoice-issued", { orderId: "o-1" });
```

`Messaging` is unchanged: contract loading and validation, the canonical envelope, correlation and trace headers, retry policy, the inbox and handler dispatch are the same as on RabbitMQ.
Messaging options that configure the RabbitMQ adapter (`prefetch`, `queueType`, `confirmTimeoutMs`, ...) are refused with a custom transport; set Service Bus settings on the transport options.

## Mapping

| PolyTransit | Service Bus |
| --- | --- |
| event contract `orders.order-submitted` | topic `orders.order-submitted` (up to 260 characters; letters, digits, `. _ - /`) |
| consuming application `billing` | subscription `billing` on each topic it consumes (up to 50 characters; letters, digits, `. _ -`) |
| workers of one application | compete on that application's subscription |
| two applications | each gets its own copy (at-least-once: a copy may repeat, with the same message id) |
| `x-message-id` | the broker `MessageId` and the application property |
| headers (`x-correlation-id`, `traceparent`, `x-contract-version`, ...) | application properties, delivered unchanged; the correlation id is also the broker `CorrelationId` |
| body | the canonical envelope JSON as bytes, content type `application/json` |

A name that can never be a topic or subscription throws a `RangeError` naming it and the rule it breaks (at startup), and a publish of such a contract is *rejected* (`PublishRejectedError`) before anything is sent; it is not a missing resource.

## Provisioning and permissions

| Mode | Behaviour | Needs |
| --- | --- | --- |
| `verify-existing` (default) | creates nothing; a consumer fails at start naming a missing subscription, and a publisher a missing topic (checked at start through the management API when `useManagementApi` and the identity has Manage rights; a Send-only identity skips the check with a warning, and the first publish reports a missing topic) | **Send** on the topics, **Listen** on the application's subscriptions (*Azure Service Bus Data Sender* and *Receiver*); **Manage** only for the topic check |
| `create-if-missing` | creates missing topics and subscriptions (the `polytransit-target` rule replaces the default match-everything rule; a subscription whose rule could not be created is deleted again), never alters existing ones | **Manage** on the namespace |

`TransportProvisioningMode` (`VerifyExisting`, `CreateIfMissing`) is the same on every transport. `create-if-missing` requires `useManagementApi: true`. **The development emulator has no management API:** set
`useManagementApi: false` and `verify-existing` there (the adapter then does not claim `CreatesResources`). Create the entities in your infrastructure code; for each subscription add the **target rule** (and remove the default rule):

```
rule name   polytransit-target
SQL filter  [x-target-application] IS NULL OR [x-target-application] = '<application name>'
```

## Behaviour

* **Publish outcomes** (the neutral vocabulary of [delivery semantics](delivery-semantics.md), `classifyPublishOutcome`):

  | Situation | Thrown | Outcome |
  | --- | --- | --- |
  | Service Bus accepted the message | resolves | accepted (not that anyone processed it) |
  | the topic does not exist | `TransportResourceMissingError` (names the topic) | not sent |
  | the transport is not started or stopped; the namespace is busy or the quota is exceeded | `TransportUnavailableError` | not sent |
  | not authorized, message too large, entity disabled | `PublishRejectedError` | rejected |
  | a timeout or communication failure | `PublishOutcomeUnknownError` | unknown: the message may exist; retry with the same message id and consumers deduplicate |

  An unreachable namespace does not fail a publisher's start without the management API (the SDK connects on first use); its first publish says what happened. A consumer's startup fails with a transient `StartupError` that `startupRetryTimeoutMs` retries.
* **Consume:** peek-lock with `autoCompleteMessages: false`; the SDK renews the lock while the handler runs, up to `maxAutoLockRenewalMs` (default 5 minutes). `maxConcurrentCalls` handlers run at once per subscription.
* **Settlement:** `ack`/`discard` complete; `retry` and `defer` schedule a copy addressed to this application's subscription (`x-target-application`, a fresh broker id, `x-retry-count`) and complete the original;
  `invalid` and `fault` dead-letter with reason `invalid` / `fault`, and the diagnostics (`x-error-*`, `x-invalid-*`) are **properties** of the dead-lettered message as in .NET (and also in the description). A handler that
  throws past the pipeline, a lost lock or a failure to settle abandons the message after a one second pause; the broker redelivers and its max delivery count applies.
* **Shutdown:** `stop()` stops taking deliveries, lets in-flight handlers finish within `shutdownTimeoutMs`, then returns; what is still running is delivered again.
* **Health:** `isReady` is false before start, after stop, and for 10 seconds after the last problem a receiver reported (a connection error, or a deleted subscription or lost role, which is logged as an error). A publish in the window still tries; one that fails is unknown or not sent as above.
* **Counters:** `transport.stats` (`published`, `publishFailed` by neutral outcome, `settled` by disposition, `abandoned`, `lockLost`). There are no OpenTelemetry meters yet; `traceparent` propagation is the core's.

## Configuration reference

| Option | Default | Meaning |
| --- | --- | --- |
| `connectionString` **or** `fullyQualifiedNamespace` + `credential` | | exactly one |
| `provisioningMode` | `verify-existing` | or `create-if-missing` |
| `useManagementApi` | `true` | the management API (create, topic check); `false` for the emulator |
| `maxConcurrentCalls` | 1 | handlers per subscription at once |
| `maxAutoLockRenewalMs` | 300000 | how long a running handler's lock is renewed |
| `lockDurationSeconds` | 60 | lock duration of subscriptions this transport creates (5-300) |
| `maxDeliveryCount` | 10 | deliveries before the broker dead-letters, on subscriptions this transport creates |
| `operationTimeoutMs` | 30000 | one send; past it the outcome is unknown |
| `maxRetries` | 3 | retries inside the SDK |

## Commands (point-to-point)

`m.sends("orders.cancel-order:1.0")` then `await m.send("orders.cancel-order", "billing", payload)` sends a command to the endpoint `billing`; `m.handles(...)` in the `billing` application consumes it.

* **One queue per endpoint and contract**: `<endpoint>/<contract>._command` (the .NET name; `/` cannot occur in an endpoint, so two pairs never share a queue). Workers of the endpoint compete on it: each command goes to exactly one worker and is never
  delivered to event subscribers, even if an event topic of the same contract name exists.
* **The receiving application owns the queue.** `create-if-missing` creates it at startup (needs Manage); `verify-existing` (default) fails the startup with `TransportResourceMissingError` naming the queue. A sender needs only Send and never creates a
  queue: a missing one is `EndpointNotFoundError` (an *unroutable* outcome, so a typo in an endpoint is an error, not a new queue). An existing queue is never altered.
* **Accepted is not handled.** `send` resolves when the broker holds the command, whether or not a worker is running; handling happens later, with the retry and dead-letter behaviour below. A timeout is an *unknown* outcome.
* **Identity is preserved**: the broker `MessageId` is `x-message-id`, `x-message-kind=command` and `x-endpoint` travel as properties with the contract, version, correlation and trace headers; the inbox consumer key is `<application>.<contract>._command`.
* **Settlement**: a retry or deferral puts a copy back on the same queue (fresh broker id, same `x-message-id`, scheduled for the delay); an invalid or repeatedly failing command is dead-lettered on the queue's own dead-letter queue with the
  reason and diagnostics.
* **At-least-once.** A delivery can repeat (a lost lock, a stop mid-handler, a publisher retry after an unknown outcome); use the inbox to suppress duplicates by message id. `ttlMs` becomes time-to-live; `persistent: false` is ignored (always durable).

## Reliability: how settlement maps to Service Bus

The mapping is the .NET one ([reliability](azure-service-bus.md#reliability-how-settlement-maps-to-service-bus)) and the [Python adapter](azure-service-bus-python.md#reliability-how-settlement-maps-to-service-bus)'s; this is what the TypeScript adapter does and what `azure-servicebus-reliability.test.ts` proves. The settlement code is shared by an event subscription and a command queue; the dispositions and the delivery limit are tested on a subscription, and retry then dead-letter on a command queue in `azure-servicebus.test.ts`.

| PolyTransit result | Service Bus action | Notes |
| --- | --- | --- |
| `ack` | complete | |
| `retry` (attempts left) | schedule a copy for the retry delay, then complete the original | `x-retry-count`, `x-retry-reason`, `x-retry-timestamp` (UTC) are set; the canonical `x-message-id` is unchanged, the copy has a fresh broker id |
| `defer` | schedule a copy, then complete | `x-retry-count` is **not** advanced: no attempt is spent; `x-retry-reason` says why |
| `fault` (attempts exhausted) | dead-letter, reason `fault` | the description holds the reason and `x-error-timestamp=...; x-error-consumer=...` |
| `invalid` | dead-letter, reason `invalid` | the description holds the reason, `x-invalid-errors=[{path,message}]`, timestamp and consumer |
| `discard` | complete | dropped on purpose, by the handler's decision; nothing is parked |
| the handler's exception escapes the pipeline, the connection or lock is lost, settling fails | abandon, then a 1 second pause before the next delivery | the broker redelivers; at its max delivery count it dead-letters with reason `MaxDeliveryCountExceeded` |
| shutdown timeout elapsed | the receiver is closed with the handler still running, so the message goes back to the broker | another worker takes it (tested: a stop mid-handler) |

* **Two counters, no conflict.** `x-retry-count` governs handler failures: each retry is a new copy, so the broker's delivery count restarts. The broker's max delivery count governs infrastructure failures, ending in the dead-letter queue, never in silent loss. Tested: ten abandoned deliveries of one message, then `MaxDeliveryCountExceeded` with the original `x-message-id`.
* **Lock expiry.** The SDK renews the lock while the handler runs (up to `maxAutoLockRenewalMs`): a 13 second handler on a 5 second lock is delivered once. A handler that outlives it loses the lock; the broker delivers the message again **with the same message id** while the first handler is still running, the first handler's completion is refused and counted in `stats.lockLost`. Use the [inbox](idempotency.md): a handler must tolerate being run twice.
* **Settlement ambiguity.** A completion that fails after the handler succeeded leaves the message to be delivered again, and a scheduled retry copy followed by a failed completion delivers twice. Both are at-least-once with the same message id, never loss.
* **Duplicates.** A message published twice under one id (a publisher retry after an unknown outcome) is delivered twice with that id; the inbox runs the handler once.
* **Replay identity.** Replay a dead-lettered message with the recipe in the [.NET guide](azure-service-bus.md#operating-it): the same `x-message-id`, a fresh broker `MessageId`, without `x-retry-*`, `x-error-*` and `x-invalid-*`, with `x-target-application` set to the failing application and `x-replay-count` incremented. Tested: the replay reaches only that application, with the original canonical id and a full set of attempts (retry count 0). The recipe is now a library, `AzureFailedMessageAdmin` ([below](#failed-messages-inspect-count-replay)); `polytransit-admin` does not read Service Bus.
* **Transient connection failure and unknown outcomes.** A paused broker makes a publish *unknown* (counted in `stats.publishFailed.unknown`, tested through the outbox) and the transport reports itself not ready for 10 seconds; the SDK reconnects by itself and a later publish succeeds. A row whose outcome was unknown stays pending in the outbox, and its retry reuses the message id (tested with a paused emulator).
* **Counters.** `transport.stats` (`TransportStats`): `published`, `publishFailed` by neutral outcome (`not-sent`, `rejected`, `unknown`), `settled` by disposition, `abandoned`, `lockLost`. The .NET adapter's OpenTelemetry meter has no TypeScript counterpart; export the counters yourself.

### Outbox

The [TypeScript outbox](outbox-typescript.md) dispatches events and commands through this transport like any other (it creates the event route on demand and calls `publish` with the stored bytes and id). Tested against the emulator and PostgreSQL: a row is delivered with its stored message id; an unknown outcome leaves the row pending and the retry reuses the id; a dispatcher that dies after the broker accepted a row (before recording "sent") publishes it again after its lease expires, with the same id, so the consumer sees it twice and the inbox once, and the row is never lost. A missing topic is *not sent* but, by design, is charged against `maxAttempts` (a configuration problem), unlike an unreachable broker (`TransportUnavailableError`); no outbox test covers a missing topic. The .NET standalone outbox dispatcher writes the same messages (the same wire format) to the same entities; a live run of the .NET dispatcher against a TypeScript consumer is not part of CI.

## Request/response

`requests`, `responds` and `request` work as on RabbitMQ ([request-response.md](request-response.md)), with the design and wire of [request-response-cloud-design.md](request-response-cloud-design.md) and the .NET adapter ([Request/response](azure-service-bus.md#requestresponse)): a request is a command to `<endpoint>/<contract>._command` with the request timeout as the message's time to live; the reply goes into **one session-enabled queue per application**, `<application>._reply`, and **one session per process** (`<application>._reply.<32 hex>`, the hex being the session id), so instances of one application never see each other's replies.

* **Who creates the queue.** The requesting application, when it starts: `create-if-missing` creates it (`requiresSession`, time to live one hour, max delivery count 1, no dead-lettering on expiry; Manage), `verify-existing` opens a probe session and fails startup naming the queue if it is missing or does not require sessions (Listen). A responder needs only **Send** on the requester's reply queue and never creates it.
* **Replies.** A reply lives one minute, or the time left until `x-expires-at` when the response carries it (1 second to 1 hour). A reply to an application whose reply queue does not exist is dropped and logged; a reply to a caller that stopped expires unread. Replies are received and deleted (never retried: a lost reply is a timeout). A session that is lost is opened again.
* **Tests.** `typescript/test/azure-servicebus.test.ts` on the emulator: round trip, rejection, twin processes, a stopped caller, timeout with a late reply, a missing endpoint, and a requester and a responder written the way the .NET transport writes its messages (raw wire, not the .NET assembly). The emulator needs `<application>._reply` queues with sessions (`azapp1` and `azapp2` in `conformance/servicebus/emulator-config.json`). No real-namespace run yet (#295).

## Registry notifications

`new Messaging({ ..., refreshOnNotification: true })` or `m.onContractPublished(handler)` works on this transport: the process listens on the topic `polytransit.contracts` that a registry with `Notifications:Transport=azureservicebus` announces on (design `docs/contract-notifications-cloud-design.md`, wire `docs/azure-service-bus.md`; the topic is created by your infrastructure code, never by the transport). Each process gets its own subscription `ntf-<32 hex>` (auto-delete after an hour idle, deleted at stop, created again if the broker removed it), which needs `provisioningMode: "create-if-missing"` with the management API and Manage on the topic. `notificationSubscription: "name"` listens on an existing subscription instead (Listen is enough, nothing is created; the only mode on the emulator). Notifications are hints; the runtime reconciles with the registry after the listener starts and after a receive problem (at most once a minute). Tested on a Service Bus emulator of its own (`conformance/servicebus/notifications-emulator-config.json`, port 5674, `typescript/test/azure-servicebus-notifications.test.ts`); the per-process subscription is not exercised there and nothing ran on a real namespace.

## Tests

`typescript/test/azure-servicebus.test.ts`: unit tests (names, options, outcome mapping) need no broker; the rest run against the Service Bus **emulator** (`docker compose -f docker-compose.servicebus.yml up -d --wait`,
`POLYTRANSIT_ASB_CONNECTION_STRING`; entities from `conformance/servicebus/emulator-config.json`; restart it between local runs): fan-out to independent applications, work sharing, the wire format both ways (a message written the way
.NET writes one is consumed), validation and dead-lettering, `verify-existing` against missing resources, retry then fault, and a stop mid-handler; for commands: competing workers on one endpoint (each command once, never fanned out as an event), the .NET wire shape both ways, a missing endpoint, a missing queue at startup, a duplicate suppressed by the inbox, and retry then dead-letter on the queue. `typescript/test/azure-servicebus-reliability.test.ts` covers every disposition, lock renewal and loss, the broker's delivery limit, replay identity, duplicates, the counters and the outbox (it also needs PostgreSQL, `POLYTRANSIT_POSTGRES_URL`, and for the unknown-outcome test `POLYTRANSIT_ASB_PAUSE_CMD`/`POLYTRANSIT_ASB_UNPAUSE_CMD`, for example `docker pause polytransit-servicebus-servicebus-1`). CI job `typescript-azure-servicebus`. The real-namespace test runs only with `POLYTRANSIT_ASB_REAL_CONNECTION_STRING` ([live cloud](live-cloud.md)); no real-cloud run is recorded.

## Failed messages: inspect, count, replay

`AzureFailedMessageAdmin` (exported from `polytransit/azure-servicebus`, same optional peer) is the TypeScript counterpart of the .NET class of that name ([azure-service-bus.md](azure-service-bus.md#operating-it)) and the Python one, with the same record, limits, audit lines and refusals ([design](failed-messages-design.md)). Inspect and count read the dead-letter queue by **peek**: nothing is locked, redelivered or removed. Replay sends each selected message back (events: to the topic with `x-target-application` set to the failing application; commands: to their queue) and completes the dead-letter original only after the broker accepted the copy.

```ts
import { DefaultAzureCredential } from "@azure/identity";
import { AzureFailedMessageAdmin } from "polytransit/azure-servicebus";

const admin = new AzureFailedMessageAdmin({ fullyQualifiedNamespace: "ns.servicebus.windows.net", credential: new DefaultAzureCredential() }, console.log);
const records = await admin.inspectEvents("orders.placed", "billing", { limit: 20 });   // FailedMessageRecord[]; payload hidden unless showPayload: true
const count = await admin.countEvents("orders.placed", "billing");                      // exact via the management API, else by peek (the emulator has none)
const report = await admin.replayEvents("orders.placed", "billing", { limit: 5, dryRun: true });
await admin.replayCommands("billing", "orders.charge", { messageIds: ["..."] });
await admin.close();
```

* **Read both diagnostic forms.** This adapter and .NET write `x-error-consumer`, `x-invalid-errors` and the like as properties; the Python adapter writes them into the description. The record reads either. A description cut at 4096 characters yields no diagnostics rather than a guess.
* **Replay rules.** The copy keeps `x-message-id`, correlation, causation and trace headers and gets a fresh broker id; `x-retry-*`, `x-error-*`, `x-invalid-*` and the dead-letter properties are dropped; `x-replay-count`, `x-replayed-at` and `x-replayed-from` are added. `{ messageIds, limit = 10, dryRun }`: naming ids takes exactly those, the limit is 1 to 1000, a dry run peeks and changes nothing. Messages a run does not take are released, which raises their broker delivery count by one.
* **Stops, never loses.** A copy the broker refuses stops the run and leaves the original; a lock lost after the copy was accepted is reported as a possible duplicate (the inbox absorbs it); a refused permission after some messages were replayed is a report with `failure` listing who got through. A refusal before anything was replayed throws `UnsupportedTransportCapabilityError` naming the capability (`FailedMessageInspect`, `FailedMessageCount`, `FailedMessageReplay`); a missing entity throws `TransportResourceMissingError`.
* **Rights.** Inspect and a peek-count need the *Azure Service Bus Data Receiver* role; an exact count needs Manage; replay needs Receiver and *Data Sender*.
* **One client per operation.** The SDK remembers the last peeked position per entity on a client, so the admin opens a fresh client for every call and a second look starts at the oldest message again.
* **Transport capabilities.** `AzureServiceBusTransport.capabilities` now includes `FailedMessageInspect | FailedMessageCount | FailedMessageReplay`; purge is reserved and not offered.
* **Tests.** `typescript/test/azure-servicebus-admin.test.ts`: fake-client tests of a refused permission, a copy rejected midway and a lost lock, and emulator tests of a real failing consumer inspected, counted and replayed (dry run, by id, two operators). The emulator cannot peek the transfer dead-letter queue, so it is only exercised against a real namespace (#295).

## Limitations

* Events, commands, requests and registry notifications; native scheduling is not supported. The real-namespace smoke tests passed on 2026-12-16 ([run](https://github.com/tomlazelle/PolyTransitProject/actions/runs/49862018507)) for events and commands, and a later real-namespace run ([run](https://github.com/tomlazelle/PolyTransitProject/actions/runs/49916154018)) also covered retry, poison/redrive, inbox duplicates and the outbox redelivery identity (not the paused-broker scenarios), there is no command-line failed-message tool (the library is [below](#failed-messages-inspect-count-replay)) and no OpenTelemetry meter, and the .NET standalone outbox dispatcher is not run against the TypeScript adapter in CI.
* The emulator has no management API, so `create-if-missing` is tested only by the gated real-namespace test.
