# Scheduling through the gateway on every transport: design

Status: **approved by the maintainer on 2026-12-19**, recorded in a comment on issue #309. Implements #310 (Azure), #311 (AWS), #312 (documentation) and #363 (a .NET gateway provider).
Extends [scheduling-gateway.md](scheduling-gateway.md); the HTTP contract stays `openapi.v1.json` (API version 1, unchanged).

## Decision

**Every SDK schedules through the gateway, .NET included.** There is one scheduling engine, one HTTP contract, and one set of behavioural rules. A service in any language
creates, reads, cancels and reschedules schedules over the gateway's API; the gateway's engine (native PostgreSQL, Hangfire or Quartz) stores them and its workers publish
them on the transport the gateway is configured for.

Consequences, stated plainly:

* Python, TypeScript and Go keep their existing gateway clients; no SDK gains a scheduler of its own and none of them implements a transport-specific scheduling path.
  Their Azure and AWS adapters still refuse `schedule` themselves (`UnsupportedTransportCapabilityError` / `UnsupportedCapabilityError`): scheduling is a gateway
  feature, not an adapter capability, and never a delayed publish.
* .NET gains a gateway provider (`IScheduleProvider` over HTTP; the interface already names "a remote gateway"). The in-process providers (`AddPostgresScheduling`,
  Hangfire, Quartz) stay in the engine packages the gateway and its workers use; they stop being the documented way for an application to schedule.
  Existing .NET applications that schedule in process keep working (a prerelease, no removal), and the guide marks them as the engine's own embedding, not the SDK path.
* A deployment that schedules runs the gateway and its dispatch workers. That is a stated operating cost, listed in the cloud operations guide (#319).

## 1. Choosing the dispatch transport

The gateway publishes through the same `AddMessaging` pipeline as any .NET service, so the transport is a gateway setting, one per deployment:

```
Gateway__Transport=rabbitmq | azureservicebus | awssnssqs     # required, no default (like Gateway__Backend)
```

* The setting selects `UseRabbitMq()`, `UseAzureServiceBus()` or `UseAwsSnsSqs()` in `GatewayApp.Compose` (today it is hard-wired to RabbitMQ). The transport's own options
  come from the existing `Messaging` section, exactly as for a .NET service.
* An unset or unknown value fails at start-up with the accepted values listed. A default would let a gateway publish to a broker nobody chose; this is the same rule as `Gateway__Backend`.
  It is a breaking change for existing RabbitMQ gateways, so the PR that adds the setting (#310) also sets `Gateway__Transport=rabbitmq` in every place that starts a gateway or
  worker: `docker-compose.yml` (gateway profile), `docs/scheduling-gateway.md`, the in-process gateway integration tests and any worker composition, and the changelog says so.
* The canonical identifiers are `rabbitmq`, `azureservicebus` and `awssnssqs`.
* The dispatch workers (`Scheduler.Worker`, Hangfire server, Quartz node) run the same composition, so they need the same `Gateway__Transport` and `Messaging` settings.
  To catch a worker that disagrees with the gateway, the gateway and each worker record the transport in the engine database at start-up (a one-row table, first writer wins):
  a process whose configured transport differs from the recorded one refuses to start and names both. Changing a deployment's transport is therefore an explicit migration
  (drain the schedules, clear the row), never a silent switch.
* `/readyz` and the capabilities document report the configured transport (`transport`, added to `GET /v1/capabilities` as an optional field; API version stays 1).
* Isolation: the Azure and AWS packages are referenced by the gateway host (a deployable), never by `PolyTransit.Client` or any SDK core.
* One gateway serves one transport. A company running RabbitMQ and Azure runs two gateways; schedules are not routed between them.

## 2. What the cell means on a cloud

* The feature-matrix `scheduling` cell for Python, TypeScript and Go on Azure and AWS becomes **`gateway`** (not `native`): the gateway does the scheduling and the SDK client
  talks to it. The SDK's own adapter row keeps "refused explicitly".
* .NET's cell stays `native` (the matrix defines it as including the in-process providers, and `SchedulingTests.cs` is its evidence) until #363 lands and its tests pass; the
  cell and note are then updated in #363's PR. The matrix has one value per cell, so the note says that .NET offers both paths.
* A cell turns `gateway` for a cloud only with the behavioural tests of section 4 passing against that transport (emulator or LocalStack). Each of #310 and #311 updates
  `docs/feature-matrix.json`, the generated `feature-matrix.md` and the evidence entries for its own transport in the same PR; #312 is left with the website and README prose.
  The matrix note records that no real-cloud run of the scheduling gateway exists (the earlier real-cloud runs cover events, commands, retry and the outbox); #295 adds it.

## 3. Mismatched transports

A client does not choose a transport; the gateway's `Gateway__Transport` is the only one. The mismatch to design for is a client whose application publishes and consumes on
a different broker than the gateway dispatches to (a Python service on Azure scheduling through a RabbitMQ gateway): nothing would ever arrive.

* **At start** the client reads `GET /v1/capabilities` (already done). The scheduler takes an optional `expected_transport` / `expectedTransport` / `ExpectedTransport`
  setting (one of the canonical identifiers), which an application sets to the transport of the adapter it uses; the SDK schedulers do not receive the adapter, so they cannot infer it.
  When it is set and the gateway reports a different `transport`, start is refused before anything is scheduled, naming both. When it is not set, or an older gateway omits the
  field, there is nothing to compare and the client proceeds (the omission is logged once).
* **Error type**: a new subclass of each SDK's scheduling error, `SchedulerTransportMismatchError` (Python, TypeScript), `ErrSchedulerTransportMismatch` (Go) and
  `SchedulerTransportMismatchException` (.NET), so callers catching the base type still catch it and tests can assert one behaviour.
* **Deployment rule** (documented): the gateway's transport and the receiving applications' transport must be the same broker. The gateway cannot see where an application
  consumes, so this check is the client's, not the server's.
* The gateway never forwards a schedule to another transport and never downgrades one.

## 4. Behaviour that must match RabbitMQ

The rules live in the gateway and its engine and are independent of the transport; the work is proving them on each transport and mapping the destination.

* **Events** publish to the contract's topic (Azure: topic = contract name; AWS: SNS topic `pt-<escaped contract>`).
* **Commands** (`kind: command` with `endpoint`) go to the command queue (Azure: `<endpoint>/<contract>._command`; AWS: `<prefix><endpoint>__<contract>__cmd`, never SNS).
  A missing queue is the dispatch failure `EndpointNotFoundError`: the schedule ends `failed` after the engine's bounded retries and the queue is never created. #310 confirms how
  the native, Hangfire and Quartz engines classify it and fixes any engine that would retry forever or drop the job.
  A missing topic is a not-sent failure and retried.
* **Idempotency**: keys are scoped to the owner; the same key and content returns the original schedule (`200`), different content is `409 conflict`. Unchanged and engine-side.
* **Cancel / reschedule**: `200 cancelled` guarantees nothing will be published; during dispatch `409 too_late`. Unchanged and engine-side.
* **Delivery**: `202` means durable, `dispatched` means the broker confirmed. At-least-once with the same `messageId` after a crash; never early, possibly late. On Azure the
  engine's timing does not depend on Service Bus scheduled enqueue (not used: it would differ from RabbitMQ and lose cancellation); on AWS SQS `DelaySeconds` is not used for the
  same reason.
* **Headers and wire**: the dispatcher publishes the frozen envelope through the transport's normal publish path, so wire format, header names and message id are the
  transport's existing ones.

### Test list (what each issue must prove)

Shared gateway tests, run once per transport (RabbitMQ is the reference; the same fixtures are run against the Service Bus emulator and LocalStack):

1. Schedule an event with `dueAtUtc` shortly ahead: published once at or after the due time, never before; a raw consumer on the transport receives the envelope with the same `messageId` and headers.
2. Schedule a command to an existing endpoint: the queue receives it; to a missing endpoint: the dispatch is retried by the engine's bounded retries (the test asserts the recorded attempt and that nothing was delivered; the final `failed` state after the default ten attempts is the engines' own tested behaviour), no queue is created.
3. Idempotency: same key + content returns the original; same key + different content is `409`; keys are owner-scoped.
4. Cancel before due: nothing is published. Cancel during dispatch: `409 too_late`. Reschedule moves the delivery.
5. A crash between publish and bookkeeping redelivers the same `messageId` (at-least-once), and a consumer with the inbox processes it once.
6. `GET /v1/capabilities` reports the transport; a client whose `expected_transport` differs refuses to start; an omitted field or an unset expectation proceeds.
7. Gateway start-up fails with a clear message for an unset or unknown `Gateway__Transport`.
8. A worker configured with a different transport than the one recorded in the engine database refuses to start.

Per SDK (Python, TypeScript, Go, and .NET via the new provider): one end-to-end check against the Azure-backed and the AWS-backed gateway (schedule, observe delivery, cancel).
Isolation checks: `PolyTransit.Client` and the SDK cores do not reference the cloud packages.

## 5. Added slice: .NET gateway provider

`PolyTransit.Scheduling.Gateway` (new package, `AddGatewayScheduling(baseUrl, tokenProvider)`): an `IScheduleProvider` over the v1 API with the same behaviour as the
Python, TypeScript and Go clients (capabilities check, owner and idempotency via the API, `409` mapping to the existing `ScheduleConflictException` and cancel outcomes). It is
tested against the in-process gateway host (`GatewayApp`) on all three transports. Tracked as #363 under epic #324.

## Order of work

1. This design approved (#309).
2. `Gateway__Transport` for Azure (#310), with the shared test fixtures and the Python, TypeScript and Go checks.
3. AWS (#311).
4. The .NET gateway provider (#363).
5. Documentation and matrix (#312): website scheduling guide, `scheduling-gateway.md`, the SDK READMEs, a deployment settings table per transport.

