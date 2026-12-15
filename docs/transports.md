# Transports

A transport carries prepared messages between applications and a broker. PolyTransit keeps the broker behind a small neutral contract
([ADR 015](adr/015-transport-providers.md)); each broker is a separate, isolated package.

| Package | Status |
| --- | --- |
| `PolyTransit.RabbitMQ` | shipped |
| `PolyTransit.AzureServiceBus` | events and commands shipped ([guide](azure-service-bus.md)); reliability and operations documented |
| `PolyTransit.AwsSnsSqs` | Standard events and commands shipped ([guide](aws-sns-sqs.md)), reliability and operations documented |

No package references another provider or a broker SDK it does not own; applications that use RabbitMQ pull in no cloud SDK.

For SDK-specific support and verification evidence, see the [feature parity matrix](feature-matrix.md). The capability table below describes the .NET adapters.

## Capabilities

| Capability | Provided by | RabbitMQ | Azure Service Bus | AWS SNS/SQS |
| --- | --- | --- | --- | --- |
| `Events` | `IMessageTransport` | yes | yes | yes |
| `Consuming` | `IConsumerTransport` | yes | yes | yes |
| `Commands` | `ICommandTransport` | yes | yes (queue per endpoint and contract) | yes (queue per endpoint and contract) |
| `RequestReply` | `IRequestTransport` | yes | no | no |
| `EventRouteProvisioning` | `IEventRouteTransport` | yes | yes | yes |
| `UnroutableDetection` | declared | when `FailOnUnroutable` is on (commands to a missing endpoint are always reported) | no | no |
| `CreatesResources` | declared | yes | yes (`CreateIfMissing`) | yes (`CreateIfMissing`) |
| `DelayedDelivery` | declared | no (retry delays only) | no | no |
| `PreprovisionedResources` | declared | no | yes (`VerifyExisting`, default) | yes (`VerifyExisting`, default) |

Using a feature the transport lacks fails deterministically: at startup when commands or requests are registered, otherwise at the call
(`UnsupportedTransportCapabilityException` naming the adapter and the capability). Nothing is emulated: a command is never published as an event, and a scheduled
message is never delivered immediately.

For a transport author: implement `IMessageTransport` plus the interfaces you can honour, add `ITransportCapabilities` to name the adapter and declare the rest, and
read the neutral meanings below.

## Publish outcomes

`PublishAsync` returns normally when the broker accepted the message. `PublishOutcomeClassifier.Classify(exception)` gives the same meaning for every provider:

| Outcome | Meaning | Retry |
| --- | --- | --- |
| `Accepted` | the broker took responsibility; **not** that anyone processed it | no   |
| `NotSent` | contract invalid or broker unreachable | safe   |
| `Rejected` | the broker refused it | decide   |
| `Unroutable` | accepted, nowhere to deliver (only where detectable) | decide   |
| `Unknown` | no answer arrived; it may exist | may duplicate; consumers deduplicate on `messageId`   |

## Settlement

A handler returns an intent (`Ack`, `Retry`, `Defer`, `Invalid`, `Fault`, `Discard`); each adapter maps it onto its broker (acknowledge, redeliver, dead-letter, visibility timeout). Lock
renewal and dead-letter configuration are adapter features documented with the adapter.

## Provisioning

`TransportProvisioningMode.CreateIfMissing` creates what is missing (idempotent; an incompatible existing resource is a conflict and is never changed). `VerifyExisting` creates
nothing, needs no create permission, and fails at startup naming any missing resource (`TransportResourceMissingException`). An adapter refuses a mode it does not support. The
adapter's page lists the exact permissions each mode needs.

## Message identity and replay

**Policy.** A message's *canonical identity* is the envelope `messageId`, carried in the `x-message-id` header on every transport. It is what consumers, the inbox, the outbox and operators use, and it never changes
across publish retries, delayed retries, parking and replay. A broker's own message id is *transport bookkeeping* and is not part of the contract: it may be reused or fresh, and nothing may depend on it.

| | RabbitMQ | Azure Service Bus | AWS SNS/SQS |
| --- | --- | --- | --- |
| Canonical id | `x-message-id` header (and the AMQP `message-id`) | `x-message-id` application property | `x-message-id` inside `polytransit-headers` |
| Broker id of the original publish | AMQP `message-id` = canonical id | `MessageId` = canonical id (so a duplicate-detecting topic drops a publisher retry) | SNS/SQS ids, always new |
| Broker id of a retry or replay copy | the same (a republish) | **fresh**, so duplicate detection cannot drop it | new SQS message |
| Where identity is read from on receipt | headers | `x-message-id` property | `polytransit-headers` |

The Azure replay recipe therefore sets a new `MessageId` on purpose and keeps `x-message-id`: this is the policy, not a mismatch. It is tested for Azure and AWS (`A_replay_made_with_the_documented_recipe...`).

**Replay audit.** What a replay must do, and what each provider does today:

| Property | RabbitMQ (`polytransit-admin`) | Azure Service Bus (operator recipe) | AWS SNS/SQS (operator recipe) |
| --- | --- | --- | --- |
| Correlation, causation, trace, source | kept (tested) | kept (tested for an event replay) | kept (tested for an event replay) |
| Retry and failure metadata | `x-retry-*`, `x-error-*`, `x-invalid-*`, `x-death*` dropped: a full set of attempts | `x-retry-*`, `x-error-*`, `x-invalid-*` dropped | the same |
| Recipient targeting | republished to the one queue it failed in (`x-original-queue`; the target is asserted by a test) | an event: to the topic with `x-target-application` = the failing application (tested); a command: to the command queue directly (documented, not separately tested) | to the failing application's queue, not the topic (tested) |
| Duplicate suppression | same canonical id: the inbox acknowledges a message that was in fact processed | same | same |
| Audit trail | `x-replay-count`, `x-replayed-at` (UTC), `x-replayed-from` | the same three, written by the recipe | the same three, written by the recipe |
| Copy confirmed before the original is removed | yes (confirmed, mandatory) | yes (complete the dead-letter copy after the send) | yes (delete the parked copy after the send) |
| Who may replay | whoever holds AMQP credentials with read/ack on `_error`/`_invalid` and write on the target queue | `Listen` on the entity's dead-letter queue and `Send` on the topic or queue | `sqs:ReceiveMessage`/`DeleteMessage` on the parking queue and `sqs:SendMessage` on the queue |

**Unauthorized replay.** PolyTransit has no access control of its own for replay: the broker's permissions are the control. Give operators a separate identity from the services (a service needs neither read access to
its parking queue nor send access to a peer's queue), grant the rights in the last row only to that identity, and rely on the `x-replay-*` headers plus the broker's own audit log (RabbitMQ management audit, Service Bus
diagnostic logs, CloudTrail) to see who replayed what. Replaying cannot bypass contract validation: a replayed message goes through the same consumer pipeline, so an invalid body is parked again.

## Python

The Python SDK has the same split (PT-925, [#151](https://github.com/tomlazelle/PolyTransitProject/issues/151)). `polytransit.transport` defines
`TransportCapabilities`, `PublishOutcome`, `OutboundTransportMessage` / `InboundTransportMessage` and the protocols `MessageTransport`, `ConsumerTransport`,
`EventRouteTransport`, `RequestTransport` and `NotificationTransport`; `Messaging` owns validation, envelopes, retry policy, the inbox and handler dispatch, and an
adapter owns the connection, topology, publishing, consuming, settlement, reply queues and notifications.

```python
Messaging("orders", amqp_url="amqp://...")             # unchanged: builds the RabbitMQ adapter (polytransit.rabbitmq.RabbitMqTransport)
Messaging("orders", transport=my_transport)            # any adapter; pass amqp_url or transport, not both
```

`handles`, `sends`, `requests` and `responds` raise `UnsupportedTransportCapabilityError` when declared against a transport without that capability, not at publish time.
`classify_publish_outcome(error)` maps what `publish` raised to the neutral `PublishOutcome`. RabbitMQ options (`prefetch`, `queue_type`, `contract_queue_types`, `confirm_timeout`, `fail_on_unroutable`) belong to the adapter: combined with `transport=` they are an error rather than silently ignored, as is a transport serving a different application name. `TransportProvisioningMode`, `TransportResourceMissingError` and the `PREPROVISIONED_RESOURCES` / `DELAYED_DELIVERY` capabilities serve the cloud adapters: the Azure Service Bus adapter for **events and commands** is shipped (PT-930, PT-931, `polytransit.azure_servicebus`, optional extra `polytransit[azure]`, [guide](azure-service-bus-python.md)); a missing resource is classified *not sent*. You pass the adapter as `transport=`; `Messaging` does not select it from a URL. `InMemoryTransport` is a broker-free double for unit tests and a reference for
adapter authors. Unlike .NET, the Python SDK ships as one wheel: `RabbitMqTransport` lives in the core package and `aio-pika` stays a core dependency (a documented exception to provider isolation; cloud adapters are separate modules behind optional extras, and `import polytransit` never loads their SDKs). The wire format and the public `Messaging` API are unchanged; `RabbitMqTransport` passes the existing integration suite unmodified apart from where tests
reached into private attributes (`m.transport` now owns the notification in-flight set).

## TypeScript

The TypeScript SDK has the same split (PT-926, [#152](https://github.com/tomlazelle/PolyTransitProject/issues/152)). `src/transport.ts` defines `TransportCapabilities` (bit flags),
`PublishOutcome` with `classifyPublishOutcome`, `OutboundTransportMessage` / `InboundTransportMessage`, and the interfaces `MessageTransport`, `ConsumerTransport`,
`RequestTransport` and `NotificationTransport`. `Messaging` owns validation, envelopes, retry policy, the inbox and handler dispatch; the adapter owns the connection, topology,
publishing, consuming, settlement, reply queues and notifications.

```ts
new Messaging({ applicationName: "orders", amqpUrl });                 // unchanged: builds RabbitMqTransport
new Messaging({ applicationName: "orders", transport: myTransport });  // any adapter; amqpUrl or transport, not both
```

`handles`, `sends`, `requests`, `responds`, `publishes` and `consumes` throw `UnsupportedTransportCapabilityError` when declared against a transport without that capability.
RabbitMQ options (`prefetch`, `queueType`, `contractQueueTypes`, `confirmTimeoutMs`, `failOnUnroutable`, `networkRecoveryIntervalMs`) belong to the adapter: combined with
`transport` they are an error, as is a transport serving a different application name. `InMemoryTransport` is a broker-free double for unit tests and a reference for adapter authors.
As in Python, the SDK ships as one package: `RabbitMqTransport` and `amqplib` stay in the core package (a documented exception to provider isolation). The wire format and the public
`Messaging` API are unchanged.

## Go

The Go SDK has the same split (PT-927, [#153](https://github.com/tomlazelle/PolyTransitProject/issues/153)). `transport.go` defines `Capabilities` (flags), `PublishOutcome` with `ClassifyPublishOutcome`,
`OutboundMessage` / `InboundMessage`, and the interfaces `Transport`, `ConsumerTransport` and `RequestTransport`. `Messaging` owns validation, envelopes, retry policy and handler dispatch; the adapter
owns the connection, topology, publishing, consuming, settlement, reply queues and reconnecting (`RabbitMQTransport` in `rabbitmq.go`).

```go
polytransit.New(polytransit.Config{ApplicationName: "orders", AMQPURL: url})           // unchanged: builds RabbitMQTransport
polytransit.New(polytransit.Config{ApplicationName: "orders", Transport: myTransport})  // any adapter; AMQPURL or Transport, not both
```

`Publishes`, `Consumes`, `Sends`, `Handles`, `Requests` and `Responds` return an `UnsupportedCapabilityError` (matches `ErrUnsupportedCapability`) when declared against a transport without that
capability. The RabbitMQ options on `Config` (`Prefetch`, `QueueType`, `ContractQueueTypes`, `ConfirmTimeout`, `FailOnUnroutable`) belong to the adapter: combined with `Transport` they are an error, as is
a transport serving a different application. `InMemoryTransport` is a broker-free double for unit tests and a reference for adapter authors. The Go package is one module, so `RabbitMQTransport` and
amqp091 stay in it (the same documented exception as Python and TypeScript). Cloud adapters are separate Go modules (`go/azureservicebus`, PT-936 events and PT-937 commands; `go/awssnssqs`, PT-946 events and PT-947 commands, [guide](aws-sns-sqs-go.md)), so a RabbitMQ-only `go.mod` lists no cloud SDK; they use the exported helpers of `transport_adapter.go` (header names, `RetryCount`, `ProvisioningMode`, `ResourceMissingError`). The wire format and the public `Messaging` API are unchanged.

## Outbox and scheduling

The outbox dispatcher and the scheduler publish through `IMessageTransport` only ([outbox](outbox.md), [scheduling](adr/008-scheduling-abstraction.md)); they work with any transport that
supports what they carry (commands need `Commands`).

The dispatcher refuses a command row (one with an endpoint) on a transport without `Commands`: nothing is published, and the row retries and then becomes poison with the capability error as its reason.

## Tests

`TransportCapabilityTests` (a configurable fake transport: capability detection, refusal, provisioning-mode refusal, outcome classification, outbox dispatch of events and commands
including an unknown outcome that keeps the message id) and the RabbitMQ adapter test that its declared capabilities are exact; the architecture tests keep every package
free of other providers' SDKs. The reusable per-provider conformance suite is described in [transport conformance](transport-conformance.md); RabbitMQ passes it in `RabbitMqTransportConformanceTests`.
