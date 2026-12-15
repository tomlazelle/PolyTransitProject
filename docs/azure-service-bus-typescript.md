# Azure Service Bus transport (TypeScript)

Contract-governed **events** over Azure Service Bus topics and subscriptions (PT-933) and point-to-point **commands** over queues (PT-934) for the TypeScript SDK. It uses the same entity names, message properties and settlement behaviour as the
.NET adapter ([Azure Service Bus (.NET)](azure-service-bus.md), [ADR 016](adr/016-azure-service-bus-events.md)) and the [Python adapter](azure-service-bus-python.md), so a TypeScript producer and a .NET or
Python consumer (or the reverse) exchange real Service Bus messages. **Request/response, registry notifications and native scheduling are not supported** here and fail
explicitly (`UnsupportedTransportCapabilityError`); reliability and the inbox/outbox through this adapter are separate stories (PT-935).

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

## Tests

`typescript/test/azure-servicebus.test.ts`: unit tests (names, options, outcome mapping) need no broker; the rest run against the Service Bus **emulator** (`docker compose -f docker-compose.servicebus.yml up -d --wait`,
`POLYTRANSIT_ASB_CONNECTION_STRING`; entities from `conformance/servicebus/emulator-config.json`; restart it between local runs): fan-out to independent applications, work sharing, the wire format both ways (a message written the way
.NET writes one is consumed), validation and dead-lettering, `verify-existing` against missing resources, retry then fault, and a stop mid-handler; for commands: competing workers on one endpoint (each command once, never fanned out as an event), the .NET wire shape both ways, a missing endpoint, a missing queue at startup, a duplicate suppressed by the inbox, and retry then dead-letter on the queue. CI job `typescript-azure-servicebus`. The real-namespace test runs only with `POLYTRANSIT_ASB_REAL_CONNECTION_STRING` ([live cloud](live-cloud.md)); no real-cloud run is recorded.

## Limitations

* Events and commands only: the inbox and outbox through this adapter and the failure and recovery tests (PT-935) are separate stories; request/response, notifications and native scheduling are not supported.
* The emulator has no management API, so `create-if-missing` is tested only by the gated real-namespace test.
