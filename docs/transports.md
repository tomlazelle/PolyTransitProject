# Transports

A transport carries prepared messages between applications and a broker. PolyTransit keeps the broker behind a small neutral contract
([ADR 015](adr/015-transport-providers.md)); each broker is a separate, isolated package.

| Package | Status |
| --- | --- |
| `PolyTransit.RabbitMQ` | shipped |
| `PolyTransit.AzureServiceBus` | events and commands shipped ([guide](azure-service-bus.md)); reliability and operations documented |
| `PolyTransit.AwsSnsSqs` | Standard events and commands shipped ([guide](aws-sns-sqs.md)), reliability and operations documented |

No package references another provider or a broker SDK it does not own; applications that use RabbitMQ pull in no cloud SDK.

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

## Outbox and scheduling

The outbox dispatcher and the scheduler publish through `IMessageTransport` only ([outbox](outbox.md), [scheduling](adr/008-scheduling-abstraction.md)); they work with any transport that
supports what they carry (commands need `Commands`).

The dispatcher refuses a command row (one with an endpoint) on a transport without `Commands`: nothing is published, and the row retries and then becomes poison with the capability error as its reason.

## Tests

`TransportCapabilityTests` (a configurable fake transport: capability detection, refusal, provisioning-mode refusal, outcome classification, outbox dispatch of events and commands
including an unknown outcome that keeps the message id) and the RabbitMQ adapter test that its declared capabilities are exact; the architecture tests keep every package
free of other providers' SDKs. The reusable per-provider conformance suite is described in [transport conformance](transport-conformance.md); RabbitMQ passes it in `RabbitMqTransportConformanceTests`.
