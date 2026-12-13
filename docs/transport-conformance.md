# Transport conformance suite

Every transport adapter must behave the same where PolyTransit promises behaviour, and must say so honestly where it cannot. The shared suite lives in
`dotnet/tests/PolyTransit.Transport.Conformance` (a library, not a test project). It is the second broker's safety net: RabbitMQ passes it first
(PT-802), the Azure Service Bus adapter reuses it against the emulator (PT-803), and the AWS SNS/SQS adapter against LocalStack (PT-806). The decision record is [ADR 015](adr/015-transport-providers.md).

## Using it

1. Reference `PolyTransit.Transport.Conformance` from the adapter's test project.
2. Implement `ITransportHarness` for your broker (below).
3. Subclass `TransportConformanceTests` and return the harness:

```csharp
[Collection("rabbit")]
public sealed class RabbitMqTransportConformanceTests(RabbitMqFixture rabbit) : TransportConformanceTests
{
    protected override Task<ITransportHarness> CreateHarnessAsync() => Task.FromResult<ITransportHarness>(new RabbitMqHarness(rabbit));
}
```

The suite drives the **transport** directly (`IMessageTransport`, `IConsumerTransport`, `ConsumerEndpoint` handlers that return `InboundResult` dispositions). It never
names a broker object; everything broker-specific is in the harness. See `RabbitMqTransportConformanceTests` for the reference harness.

## The harness

| Member | What it provides |
| --- | --- |
| `ExpectedProvider`, `ExpectedCapabilities` | what the adapter must report: exactly this set, no more (an untested claim) and no less |
| `CreateAsync(TransportAppSpec)` | a constructed, not started, transport for an application; the spec carries neutral settings (retry schedule, handler concurrency, shutdown timeout, confirm timeout, report-unroutable: the adapter's mode in which it claims `UnroutableDetection`) the harness maps onto the broker's options |
| `DeclareEventPublisherAsync` | makes an event contract publishable (declare the topic) |
| `CountParkedAsync` | how many messages of a consumer are parked as `Invalid` or `Fault` (the broker's own store) |
| `ConsumerResourceExistsAsync` | whether the consumer's broker resource exists: the provider's own naming and mapping stays in the harness |
| `CanPauseBroker` / `PauseBrokerAsync` / `ResumeBrokerAsync` | freeze the broker so a publish is sent but never answered; when false, `NoPauseReason` must say why |
| `CanDropConnections` / `DropConnectionsAsync` | cut established connections; when false, `NoDropReason` must say why |
| `AllocateContract` / `AllocateApplication` | unique names for a test; an adapter whose environment has fixed, pre-created entities (the Service Bus emulator) hands out names from its pool |
| `CanTestResourceCreation` / `NoResourceCreationReason` | false when the environment cannot create resources from nothing (an emulator without a management API); the reason is required |
| `RunPreprovisionedScenarioAsync` | only for an adapter with `PreprovisionedResources`: create resources as an administrator, run in `VerifyExisting`, prove messages flow, prove a missing resource fails with `TransportResourceMissingException` |

## What is tested

| Area | Scenarios |
| --- | --- |
| Capabilities | the adapter reports exactly the expected set; every capability it lacks is refused (`Require`, `RequireProvisioning`) and a command is never fanned out as an event when `Commands` is missing |
| Events | fan-out to every consuming application; body, identity, correlation, causation, source, trace context and custom headers arrive unchanged (100 KB, Unicode, empty values); workers of one application compete (each message handled once) |
| Commands | delivered to the named endpoint only, never to event subscribers of the same contract; a missing endpoint is reported (`EndpointNotFoundException`), not dropped |
| Publish outcomes | an event with no receiver is reported as unroutable only where `UnroutableDetection` is claimed, otherwise accepted; a publish whose answer never arrives is `Unknown`, and the retry carries the same message id |
| Settlement | `Ack` is not redelivered; `Retry` redelivers the same message after the delay and counts the attempt; `Defer` returns it without spending an attempt; `Fault` and `Invalid` are parked once and never redelivered; `Discard` is dropped without parking |
| Shutdown and redelivery | an in-flight message at shutdown is bounded by the shutdown timeout and delivered again, with the same id |
| Concurrency | the handler concurrency limit is respected and used |
| Provisioning | an adapter that creates resources starts from an empty broker and is idempotent over existing resources; a pre-provisioned adapter verifies and never creates |
| Connection | after the connection drops, consuming and publishing resume |
| Outbox | the outbox dispatcher delivers an event and a command through the abstract transport, an unknown outcome leaves the rows pending, and the retried rows keep their message ids; a dispatcher that dies after the broker accepted a row (before recording it) publishes it again under the same id after its lease expires, and the row is never lost |
| Outage and duplicates | a handler that acknowledges into a broker outage leaves a consumer that recovers, and every delivery keeps the canonical message id; a message published twice under one id is delivered twice with that id (at-least-once; the inbox collapses it) |

Scenarios that need a capability the adapter does not claim return early; the refusal scenarios take their place, so an unsupported feature can never pass by being silently skipped. A harness that cannot pause the broker or drop connections must document why (`NoPauseReason`, `NoDropReason`); a test fails when it does not.
There is no test of a feature a provider does not have: tests are conditioned on the capability, never on a broker's name.

Contract validation (schema and contract checks) happens in the shared consumer pipeline above the transport, so it is covered by the pipeline tests and the cross-language wire suite,
which stay in place; this suite proves what the transport owes that pipeline (an invalid delivery is parked, never lost or looped).

## Failure and recovery matrix (PT-904)

Which scenario proves which failure, per provider. "Suite" is the shared conformance suite above; the other tests are provider-specific because the failure mechanism is.

| Failure | RabbitMQ | Azure Service Bus (emulator) | AWS SNS/SQS (LocalStack) |
| --- | --- | --- | --- |
| Graceful shutdown with a message in flight | Suite | Suite | Suite |
| Worker crash (message held, never settled) | Suite (connection drop) and `RabbitMqResilienceTests` | `AzureServiceBusReliabilityTests` (lock lost, delivered again) | `AwsSnsSqsReliabilityTests` (visibility expiry, delivered again) |
| Broker outage, publish side | Suite (unknown outcome, same id on retry) | Suite | Suite |
| Broker outage, consumer side | Suite (acknowledge into an outage, recovery) | Suite | Suite |
| Retry, defer, final fault, invalid | Suite | Suite | Suite |
| Lock or visibility loss, long handlers | n/a: held until the channel closes | Suite (`HoldWindowToOutlast`) and reliability tests | Suite (`HoldWindowToOutlast`) and reliability tests |
| Duplicate delivery | Suite (delivered twice, same id); inbox tests (`PostgresInboxTests`, client pipeline tests) | Suite, plus inbox duplicate in `AzureServiceBusReliabilityTests` | Suite, plus inbox duplicate in `AwsSnsSqsReliabilityTests` |
| Outbox at-least-once (crash after send) | Suite | Suite | Suite |
| Parked message inspection | `polytransit-admin` | dead-letter queue with `x-error-*` diagnostics (docs/azure-service-bus.md) | parking queue with `polytransit-parked-*` attributes and the depth gauge (docs/aws-sns-sqs.md) |
| Scoped replay of parked messages | `polytransit-admin` (by contract, id or all) | operator recipe only (strip `x-retry-*`, `x-error-*`, `x-invalid-*`); no PolyTransit tool | operator recipe only; no PolyTransit tool |
| Live cloud | not applicable | gated `POLYTRANSIT_ASB_CONNECTION_STRING` test, not run in CI | gated `POLYTRANSIT_AWS_SMOKE=1` tests, not run in CI |

Verified differences worth knowing: RabbitMQ can drop connections on demand and holds a message until the channel closes; Azure and AWS lose a message's hold by timeout (so a crashed
worker's message returns after the lock or visibility window); only RabbitMQ has a PolyTransit replay tool today. A scenario a harness cannot run (no broker pause, say) returns early only with a documented reason, which `An_adapter_that_cannot_pause_...` enforces; the run summary still counts it as passed, so check the harness's `No*Reason` values for what did not execute.

## Provider checklist (Azure, AWS)

* A broker that needs a queue per endpoint and contract created ahead (an emulator) overrides `AllocateCommandContract(application)` to hand out contracts whose queues exist for the application it allocates first; the command scenarios use it.
* A broker with a lock or visibility window sets `HoldWindowToOutlast` so the suite proves a longer handler keeps its message and is not redelivered while it runs.
* Declare capabilities honestly; run `The_adapter_reports_exactly_the_capabilities_the_harness_expects`.
* Map every `InboundDisposition` to a broker action and show the retry delay is honoured (queue, scheduled redelivery, visibility timeout).
* Provide a pause and a connection-drop mechanism, or leave `CanPauseBroker`/`CanDropConnections` false and document why (an emulator that cannot do it).
* Gate real-cloud runs behind credentials; an emulator or container is the default (no credentials in CI).
* Document the IAM/RBAC permissions needed for `CreateIfMissing` and for `VerifyExisting`.

## Running



`dotnet test dotnet/tests/PolyTransit.IntegrationTests --filter "FullyQualifiedName~RabbitMqTransportConformance"` (Docker is needed: a RabbitMQ container is started).

`dotnet test dotnet/tests/PolyTransit.IntegrationTests --filter "FullyQualifiedName~AzureServiceBusTransportConformance"` runs the Azure adapter against the Service Bus emulator, and `--filter "FullyQualifiedName~AwsSnsSqsTransportConformance"` the AWS adapter against LocalStack (both need Docker).
