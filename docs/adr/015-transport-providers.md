# ADR 015: Provider-neutral transport contract and capabilities

Status: accepted (PT-801, #120). Follow-ups: PT-802 (transport conformance harness, RabbitMQ), PT-803..805 (Azure Service Bus), PT-806..808 (AWS SNS/SQS).
Extends [ADR 002](002-command-routing.md) and [ADR 003](003-request-response.md); the outbox dispatcher ([ADR 014](014-outbox-storage-providers.md)) already publishes through this contract.

## Context

`IMessageTransport` and its optional interfaces were written for RabbitMQ. A second and third broker (Azure Service Bus, AWS SNS/SQS) need the same logical behaviour
without the application, the contract registry or the envelope learning broker vocabulary, and without a "common provider base" that would force one broker's
assumptions on another.

## Decision

**Providers are isolated.** Each transport is its own package with its own SDK reference, configuration, naming, provisioning, settlement and tuning
(`PolyTransit.RabbitMQ`, later `PolyTransit.AzureServiceBus`, `PolyTransit.AwsSnsSqs`). `PolyTransit.Abstractions` holds only the neutral contract below. No provider references
another provider, and neither `Abstractions` nor `Client` references a broker SDK (enforced by the architecture tests, including the cloud SDK names). The only code shared
between providers is the test-only conformance harness (PT-802).

**Logical model.** The application sees contracts, not destinations.

| Logical thing | Meaning | Provider maps it to (examples) |
| --- | --- | --- |
| Event | A contract published once, received by every interested application (fan-out); competing workers inside one application share one delivery | RabbitMQ exchange + per-app queue; Service Bus topic + subscription; SNS topic + SQS queue |
| Command | A contract sent to one named endpoint (`OutboundTransportMessage.Endpoint`); never fanned out | a queue per endpoint |
| Request/response | A command with `Expiration` plus a private reply address | reply queue |
| Endpoint name | `1-128` ASCII letters, digits, `.`, `_`, `-` (`CommandEndpoints.IsValid`) | provider-specific, validated by the adapter |

Endpoint and destination **naming, limits and mapping are the adapter's** (entity-name length, case rules, account/region). The canonical JSON envelope, contract registry, schema
validation, correlation, trace context and message id never depend on the broker; they travel as the body and the string headers of `OutboundTransportMessage` /
`InboundTransportMessage`. A provider's own ids (a Service Bus sequence number, an SQS receipt handle) never enter a payload contract and never replace `messageId`.

**Capabilities.** `ITransportCapabilities` (optional) names the adapter and declares `TransportCapabilities`. Capabilities backed by an interface (`Consuming`, `Commands`,
`RequestReply`, `EventRouteProvisioning`) are derived from the interfaces the transport implements; a transport that declares one it does not implement fails
(`UnsupportedTransportCapabilityException`). The rest can only be declared: `DelayedDelivery`, `UnroutableDetection`, `CreatesResources`, `PreprovisionedResources`.
A transport with no declaration keeps working (its capabilities are inferred), so existing adapters migrate by adding the interface, not by changing behaviour.
`transport.Supports(...)` and `transport.Require(...)` are the only checks the framework uses. Refusal is deterministic: **startup** for commands/requests registered on a transport
without the capability, **the call** otherwise. Nothing degrades silently: a command is never fanned out as an event, and a delayed message is never delivered immediately.

**Publish outcomes.** `PublishAsync` keeps its contract (returns normally = the broker accepted it; otherwise a typed exception). `PublishOutcomeClassifier.Classify` gives the
neutral meaning every adapter and the outbox use: `NotSent`, `Accepted`, `Rejected`, `Unroutable` (only where the adapter can detect it), `Unknown`. `Accepted` is the broker taking
responsibility, never consumer processing. `Unknown` (no confirm, cancellation while waiting) may duplicate on retry; the stable `messageId` lets consumers deduplicate.
There is no exactly-once claim anywhere.

**Settlement intents.** An inbound handler returns `InboundDisposition`: `Ack`, `Retry`, `Defer` (without counting an attempt), `Invalid`, `Fault`, `Discard`. These are *intents*; each
adapter implements them with its own mechanism (RabbitMQ ack/nack and wait queues; Service Bus complete/abandon/dead-letter; SQS delete/visibility timeout/redrive). Lock or visibility
renewal during long handlers, receive count thresholds and dead-letter queues are adapter concerns, documented per adapter.

**Provisioning and authorization.** `TransportProvisioningMode` is the neutral vocabulary: `CreateIfMissing` (idempotent; an incompatible existing resource is a conflict,
`TopologyConflictException` or an adapter equivalent; the SDK never deletes or rewrites an existing resource) and `VerifyExisting` (creates nothing, needs no create
permission; a missing resource fails at startup with `TransportResourceMissingException` naming it). An adapter declares `CreatesResources` and/or `PreprovisionedResources`
and refuses a mode it cannot honour (`RequireProvisioning`). Provisioning is opt-in: an application identity is never assumed to hold create permission. Each adapter documents the
exact permissions (IAM/RBAC) per mode.

**Health, concurrency, shutdown.** `ITransportStatus` is the neutral connection health (the host health check uses it). Consumer concurrency and prefetch/receive batch size are
provider options (they do not mean the same thing across brokers). Every adapter stops accepting new deliveries on `StopAsync`, lets in-flight handlers finish within the host's
shutdown timeout, and leaves unsettled messages to be redelivered.

**Outbox.** The dispatcher needs only `IMessageTransport` (events, and commands when `Commands` is supported; it asks `EventRouteProvisioning` for routes). No transport-specific
outbox code exists.

## Consequences

* RabbitMQ behaviour is unchanged; it now declares `UnroutableDetection | CreatesResources` and reports `Events | Consuming | Commands | RequestReply | EventRouteProvisioning`.
  It offers no `DelayedDelivery` and no `PreprovisionedResources` (it creates its topology), and says so.
* A new adapter implements the interfaces it can honour, declares the rest, passes the PT-802 harness (capability-conditioned) and documents its permissions and limits.
* Python, TypeScript and Go adapters are separate follow-ups after .NET is proven.
