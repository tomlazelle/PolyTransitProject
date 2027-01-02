# Failed-message management: capability model and normalized record

> **Historical design, partly superseded (2026-12-30).** This document is the proposal the work was approved against. The "today" columns of the capability table below, and every statement that cloud inspect, count or replay is "none" or "recipe only", describe the state when it was written and are **no longer true**: the .NET, Python, TypeScript and Go cloud admins now implement inspect, count and replay for Azure Service Bus and AWS SNS/SQS parking queues, and RabbitMQ has the `polytransit-admin` tool. For what exists today read [Failed-message operations (cloud)](../website/operations/failed-messages-cloud.md), the [RabbitMQ replay tool](../website/operations/replay.md) and the `net-cloud-admin` row of [docs/feature-matrix.json](feature-matrix.json); the principles, the capability meanings and the record shape below still hold.
>
> Known gaps, stated so nobody assumes parity: the Go Azure admin cannot open the Azure **transfer dead-letter** queue (only its management-API count); the AWS **SNS subscription-delivery DLQ** (`<queue>__sdl`) is inspectable and countable only in .NET, only when `SubscriptionDeadLetterQueue` is enabled, and has no replay; SQS counts are approximate and its inspect receives and releases. The operations dashboard (`dotnet/src/PolyTransit.Dashboard.Providers`) reports transfer and subscription-delivery sources as separate capabilities, with an explicit unsupported state where a deployment or SDK lacks them. It adds no replay logic of its own.

**Status: approved by the maintainer on 2026-12-17.** Adapter work (inspect, count, replay) follows the issues listed below; purge stays reserved. It builds on the [audit of what exists today](failed-messages.md). It changes no code, the wire protocol, or the canonical envelope.

## Principles

1. **Provider-native, capability-gated.** Failed-message management is an operational surface over what each broker really offers, not RabbitMQ semantics forced onto the clouds. A transport declares which operations it supports; an unsupported operation is an explicit refusal (`UnsupportedTransportCapabilityError` or the SDK's equivalent) naming the capability, never a silent no-op or a degraded imitation.
2. **RabbitMQ is the reference.** A capability is marked `native` for a cloud only when it passes the same behavioural tests as RabbitMQ (shared fixtures where the behaviour is portable) and `docs/feature-matrix.json` plus its generated Markdown are updated in the same change.
3. **Never invent data.** A field a broker does not give is absent (`null`), not guessed. A cloud message that the broker moved on its own carries no PolyTransit reason, and the record says so.
4. **Fail closed.** Without the credential or permission an operation needs, it refuses before touching anything.

## Capabilities

Separate, independently declared. A transport may support some and not others.

| Capability | Meaning | RabbitMQ today | Azure Service Bus | AWS SNS/SQS |
| --- | --- | --- | --- | --- |
| `Settle` | route a failed message to its failure destination with a reason (the consumer pipeline's `Invalid`/`Fault`) | native | native (audit) | native (audit) |
| `Inspect` | list failed messages as normalized records, non-destructive (nothing is removed), payload hidden by default | native (`inspect`) | none | none |
| `Count` | number of failed messages per entity, without reading them | by queue length | none (Azure Monitor) | .NET gauge only (CloudWatch otherwise) |
| `Replay` | re-enqueue selected messages to their source and settle the originals | native (`replay`) | recipe only | recipe only |
| `Purge` | delete failed messages | none (RabbitMQ management UI) | none | none |

`Purge` is **reserved**: it is named so the model is complete, no transport implements it and every transport reports it unsupported. It is added to the implemented set only through a separate issue with a concrete use case.

`Inspect` is non-destructive but **not free of side effects on every provider**: Azure Service Bus can peek a dead-letter queue (no lock, no delivery-count change); SQS has no peek, so inspecting a parking queue is a `ReceiveMessage`, which raises `ApproximateReceiveCount` and hides the message for the visibility timeout. The SQS adapter therefore uses the smallest visibility timeout, never deletes, restores visibility (`ChangeMessageVisibility(0)`) as soon as it has read, and documents that a concurrent `Replay` can briefly see inspected messages as locked.

Rules:

- **A capability never claims an operation the configured permissions cannot execute.** `Replay` needs send on the source plus receive/delete on the failure entity; `Inspect` needs only receive (Azure: the Data Receiver role; SQS: `sqs:ReceiveMessage` and `sqs:ChangeMessageVisibility`). Capability reporting reflects the credential actually configured, probed lazily on first use. A read-only identity reports `Inspect` and `Count` and refuses `Replay` and `Purge` with a message naming the missing permission.
- **Transport-specific names stay inside the adapter.** Callers see one operation set; Azure dead-letter queues, SQS parking queues and RabbitMQ `_error`/`_invalid` queues are the native entity addresses a record carries.
- **Declared like the existing transport capabilities** (`TransportCapabilities` in .NET and the equivalent in the other SDKs), so the existing "unsupported capability" refusal path and the conformance harness are reused. New flags: `FailedMessageInspect`, `FailedMessageCount`, `FailedMessageReplay`, `FailedMessagePurge`. `Settle` is implied by the existing `Consuming` capability (a publish-only transport cannot settle) and is not a new flag. `FailedMessagePurge` is reserved and never set.

## The normalized failed-message record

One shape in all four SDKs, produced by each adapter from native data. Absent means "the broker does not give this", never a default.

| Field | Meaning |
| --- | --- |
| `messageId` | canonical `x-message-id` (never the broker's per-copy id) |
| `contract`, `contractVersion` | from the headers, when present |
| `sourceApplication` | the application that published it, when present |
| `consumerApplication` | the application whose consumption failed (`x-error-consumer`/`x-invalid-consumer`), when present |
| `originalDestination` | the entity the message was consumed from (`x-original-queue` on RabbitMQ; the source subscription, queue or command queue on the clouds, derived from the entity) |
| `failureStage` | `publish-to-subscription` (broker could not deliver to a subscription), `consumer-processing` (retries exhausted), `validation` (contract), `forwarding` (broker-side move between entities) |
| `provider` | `rabbitmq`, `azure-service-bus`, `aws-sns-sqs` |
| `nativeAddress` | the entity holding it (queue, `<entity>/$deadletterqueue`, parking queue URL) |
| `firstFailedAt`, `lastFailedAt`, `attempts` | when available, from these sources only: `lastFailedAt` = `x-error-timestamp` (fault) or `x-invalid-timestamp` (invalid), else absent (Azure Service Bus gives no dead-letter time, and its enqueue time is not a failure time); `attempts` = `x-retry-count` + 1, else the broker's delivery count; `firstFailedAt` = the first retry's `x-retry-timestamp` when kept, else **absent** |
| `nativeReason`, `nativeDescription` | exactly what the broker or SDK wrote (`fault`, `invalid`, `MaxDeliveryCountExceeded`, `polytransit-parked-reason`) |
| `diagnostics` | parsed `x-invalid-errors` and similar, when present |
| `correlationId`, `causationId`, `traceparent` | from the headers |
| `replayCount`, `lastReplayedAt`, `replayedFrom` | `x-replay-*` |
| `payloadRetrievable` | whether the body can be read with the credential configured |
| `payload` | present only when explicitly requested and permitted |

Known gaps the record must express rather than hide (from the audit): an SQS-redriven or Azure max-delivery message has a `nativeReason` of the broker's or none, and `failureStage` of `forwarding` or unknown; Python on Azure carries diagnostics only in the description text.

## Replay rules

- **Identity.** The replacement keeps the canonical message id, correlation, causation and trace headers; it drops `x-error-*`, `x-invalid-*` and `x-retry-*` so the message gets a fresh set of attempts, and adds `x-replay-count`, `x-replayed-at`, `x-replayed-from` (as RabbitMQ does today).
- **Target.** The goal is that only the application that failed sees the message again. Per provider: RabbitMQ replays to the queue in `x-original-queue`; Azure **commands** go to their queue, and Azure **events** go to the topic with `x-target-application` set to the failing application (Service Bus cannot send to a subscription; this is how retry copies are routed today); SQS goes to the source queue, never the SNS topic (a topic republish would reach every subscriber). Where the failing application or entity cannot be derived, `Replay` for that message is refused, not guessed.
- **Ordering of effects.** The original is settled (removed) only after the replacement is durably accepted by the broker (confirm, send acknowledgement). A failed send leaves the original in place and stops the run.
- **At-least-once.** An interrupted replay (copy accepted, original not yet settled) leaves two copies; the preserved message id is the deduplication key, so the [inbox](https://tomlazelle.github.io/PolyTransitProject/guide/idempotency) absorbs it. This is stated in the docs, not hidden.
- **Two operators.** Settling needs a lock on the original (Azure peek-lock, SQS visibility timeout, RabbitMQ unacked delivery). The operator that does not get the lock skips the message and reports it as `skipped (locked)`. A message is replayed at most once per run. No operator can replay a message a concurrent run has already settled: the settle fails and the report says so.
- **Bounded.** Batches and scans are capped, with an explicit `incomplete` report, as on RabbitMQ. A `--dry-run` reports what would happen and changes nothing.

## Security

- **Separate rights.** Read-only diagnostic access (`Inspect`, `Count`) is separate from `Replay` and `Purge`. Documentation gives the minimal permission set for each on each cloud (Azure roles `Azure Service Bus Data Receiver` versus Sender plus Receiver; the SQS actions listed in the live-cloud policy).
- **Destructive actions are explicit and audited.** Any `Replay` that removes originals requires an explicit flag or argument, writes an audit log line per message (id, action, operator identity when the broker gives one, outcome) and never runs implicitly from startup or a consumer. `Purge` is reserved (see above); if it is ever added it additionally requires a confirmation token the caller must pass.
- **No payloads or secrets by default.** Records and logs exclude the body and credentials; the body appears only with an explicit request and a credential that can read it.
- **Fail closed.** Missing credential, missing capability or a permission error stops with a clear message before any change.

## Notifications and alerting

- **Contract notifications and operational failure alerts are different things.** Registry contract-change notifications (the notification capability) say nothing about failed messages and must not carry them.
- **Prefer platform-native alerting.** Failed-message depth and rate are best alerted from Azure Monitor (dead-letter message count on the entity) and CloudWatch (`ApproximateNumberOfMessagesVisible` on the parking queue). The docs will give alert examples for each. The SDK already exposes OpenTelemetry settlement counters; counters, not callbacks, are the supported signal.
- **Any SDK callback is opt-in** and added only for a concrete use case raised in an issue, never by default.

## Not changed by this design

- The wire protocol, the canonical envelope and the header names (the `x-*` headers above already exist).
- The existing RabbitMQ `polytransit-admin` behaviour and its `x-original-queue` contract.
- Delivery semantics (at-least-once) and the inbox as the deduplication mechanism.

## Work this approval releases (each its own issue, already filed in the backlog)

Azure Service Bus inspect and count (#286) then replay (#287); AWS SQS parking-queue inspect, count and replay (#288, #289); the SNS subscription-DLQ decision (#290); the per-language library surface (#291 to #293); operator docs (#294); live verification (#295). Each is marked `native` only with RabbitMQ-equivalent behavioural tests and a matrix update in the same pull request.

## Decisions taken (2026-12-17)

1. The capability set is `Settle`, `Inspect`, `Count`, `Replay`, with `Purge` reserved and unimplemented.
2. The record is the one above (absent means unknown).
3. Library first: `Inspect` and `Replay` ship for the clouds as library operations in each SDK; extending `polytransit-admin` to a cloud transport is a separate decision (it must not pull a cloud SDK into the RabbitMQ tool; see the provider-isolation rule).


## Dashboard conformance across the three brokers (US-016)

`dotnet/tests/PolyTransit.IntegrationTests/DashboardConformanceTests.cs` runs one set of scenarios through the dashboard facade (`IFailedMessageProvider`) on a real RabbitMQ, LocalStack (SNS/SQS) and the Service Bus emulator: count and inspect (the payload is nowhere in the answer unless asked for), dry run (changes nothing), targeted replay (same id and headers, reaches the consumer that failed, only that message is settled), two replays of one message at once (exactly one replays), repair (a new id and body, the original settled; a repair of a message that is not there sends nothing), a message with no protocol headers (listed, never lost by a replay), a provider that may not replay, and an unconfigured destination. The Azure suite has an emulator of its own (the shared one is at the service's 50-entity limit); start a fresh emulator per run because each topic is used once.

What the suite shows is **not** the same on every broker, and the dashboard says so rather than hiding it:

| | RabbitMQ | AWS SNS/SQS | Azure Service Bus (emulator) |
|---|---|---|---|
| Count quality | exact (ready count) | approximate | exact by peek while under the scan cap; bounded scan beyond it |
| Trace and correlation on an inspected record | not carried by the admin summary (`null`); a replay still preserves them on the wire | carried | carried |
| Replay of an id that is not in the destination | `notFound` | `incomplete` (a receive samples the queue; messages in flight are invisible) | `incomplete` (a dead-letter scan is bounded) |

Not covered by an automated run, and why: the **unknown outcome on a broker timeout** is proved on a fake client in `PolyTransit.Dashboard.Providers.Tests` and through the API in `PolyTransit.Dashboard.Api.Tests`, not by pausing each broker; a **revoked send permission** is driven on RabbitMQ only (`DashboardRabbitMqPermissionTests`, an identity that may read but not write; the message stays in the failure queue and nothing is sent, but RabbitMQ closes the channel on a refused write and the admin cannot tell that from a lost confirm, so the outcome is the cautious `unknown` with the duplicate warning, not a named permission failure), because LocalStack does not enforce IAM and the emulator has one shared-key identity.

The **browser end-to-end test** (`dotnet/tests/PolyTransit.Dashboard.E2ETests`, Playwright with Chromium, CI job `dashboard-e2e`) runs a real browser against the real host, its sign-in flow (a loopback identity provider, over TLS with a throwaway certificate) and a real RabbitMQ, serving the built web app. An operator signs in, reads the Overview, looks at a failed message, reveals its payload (the configured path comes back `[redacted]`, markup in the payload stays text and does not run), previews and replays it (the broker agrees: the failure queue is empty and the consumer's queue holds the copy), finds each step on the audit trail, and signs out; a viewer is offered neither the payload nor a replay and the host refuses both. It also checks that nothing is kept in local or session storage. It uses RabbitMQ only: the cloud providers are covered by the conformance suite through the facade, not through a browser.
