# polytransit (TypeScript / Node)

TypeScript SDK for [PolyTransit](https://github.com/tomlazelle/PolyTransitProject): contract-governed, language-neutral messaging over
RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports. It speaks protocol v1 ([`docs/protocol.md`](../docs/protocol.md)) and passes the shared
[`conformance/`](../conformance/README.md) suite, so it interoperates with the .NET, Python and Go SDKs.

Install: `npm install polytransit@next` (every published version is a pre-release, so the `latest` tag still points at `0.1.0-alpha.2`).

> **Needs a running Contract Registry.** The SDK is one half of the setup: contracts are fetched from the Contract Registry, a separate service you run (a Docker image, `tomlazellegmail/polytransit-registry`; it is not a package), once at startup, and a service whose contract cannot be fetched does not start. Start it with the `docker run` command in the [installation guide](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation#what-you-also-need-to-run), or from a clone with `docker compose up -d rabbitmq contract-registry`. A contract can opt out explicitly for prototypes (below).

```ts
import { Messaging } from "polytransit";

const m = new Messaging({
  applicationName: "ts-app",
  registryUrl: "http://localhost:5050",
  amqpUrl: "amqp://guest:guest@localhost/",
});
m.publishes("orders.order-submitted:1.0");
m.consumes("orders.order-submitted:1.0", async (ctx) => {
  console.log("order", ctx.payload.orderId, "from", ctx.source);
});

await m.start(); // fetches contracts, connects, declares topology, starts consumers
await m.publish("orders.order-submitted", {
  orderId: "f779d3b7-7792-4e25-b93f-90eac0658ef4", total: 125.5, submittedAt: "2026-10-02T20:30:00Z",
});
await m.stop(); // lets in-flight handlers finish
```

**Validation needs a registered contract**, so register it first ([Contract Lifecycle](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Lifecycle)). To publish or consume without one, opt out per
contract with `{ validate: false }` (the last argument of `publishes`, `consumes`, `sends`, `handles`, `requests`, `responds`): nothing is fetched,
nothing is validated and `registryUrl` is optional. A warning is logged at startup; the default stays validated and fails startup for an
unregistered contract.

A secured registry needs `registryToken: "…"` (or a function, called before every request, for rotation); see [`docs/registry-security.md`](../docs/registry-security.md).

Payloads are validated locally against the contract (JSON Schema 2020-12, `format` asserted) before publishing, and
inbound messages are validated before your handler runs. Invalid messages go to `<queue>._invalid`; a handler that
throws is retried after a delay (`retryInitialDelayMs`, `retryMaxDelayMs`, `retryBackoffFactor`, `retryJitter`; `x-retry-count`) up to `maxConsumerAttempts`, then moved to `<queue>._error`. The broker connection
recovers automatically (amqplib recovery); `m.isReady` is false while it is down.

Publishing is at-least-once: a resolved `publish()` means the broker confirmed it. Failures are typed (`TransportUnavailableError` = not sent, `PublishRejectedError`, `UnroutableMessageError` with `failOnUnroutable: true`, `PublishOutcomeUnknownError` = sent but unconfirmed, retrying may duplicate). Pass `{ signal }` to cancel. See [`docs/delivery-semantics.md`](../docs/delivery-semantics.md).

Inside a handler, `publish()` fills `correlationId` / `causationId` from the message being handled (override them in the options), and
`currentMessage()` returns it. With the optional peer dependency `@opentelemetry/api` and a registered tracer provider, publish, receive and
handler spans are emitted and the W3C `traceparent` header continues the trace across services and SDKs; without them nothing changes.
`tracing: false` turns spans and trace headers off. See [Observability (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Observability).

Commands: `m.sends("name:1.0")` / `await m.send("name", "endpoint", payload)` sends point-to-point to a named endpoint (the receiving application's name), and
`m.handles("name:1.0", handler)` receives them; workers sharing an `applicationName` compete, and a missing endpoint throws `EndpointNotFoundError`. See
[`docs/commands.md`](../docs/commands.md).

Request/response: `m.requests("req:1.0", "resp:1.0")` then `await m.request("req", "endpoint", payload, { timeoutMs })` returns the response payload; `m.responds("req:1.0", "resp:1.0", handler)` answers
(the handler returns the response; `throw new RequestFailure("code", "text")` rejects on purpose). Errors: `RequestTimeoutError`, `RequestFailedError`, `InvalidResponseError`. See [`docs/request-response.md`](../docs/request-response.md).

**Transactional outbox.** `PostgresOutboxWriter.enqueueEvent(client, "name", payload)` / `enqueueCommand(client, "name", "endpoint", payload)` store the validated message in
the `pg` transaction you opened, so it commits or rolls back with your business rows; an `OutboxDispatcher` over a `PostgresOutboxStore` publishes committed rows with leases, retries and poison
handling (at-least-once, same message id). Same table and stored functions as the .NET and Python outboxes, separated by scope. Needs the optional peer `pg`. See [`docs/outbox-typescript.md`](../docs/outbox-typescript.md).

Status: alpha. Node 20+, ESM only.

**Scheduling.** `Scheduler` delivers an event or command later, at a UTC instant, through a pluggable `ScheduleProvider` (idempotent create, status, cancel, reschedule, explicit `tooLate` races, `AbortSignal` support). `FakeScheduleProvider` is the in-memory test double; the first-party PostgreSQL scheduler is reached through the scheduling gateway with `createProvider("native", { baseUrl })` ([`examples/scheduling-gateway.mjs`](examples/scheduling-gateway.mjs)); Hangfire is `createProvider("hangfire", { baseUrl })` against a gateway on the Hangfire backend; Quartz is `createProvider("quartz", { baseUrl })`. See [`examples/scheduling-fake.mjs`](examples/scheduling-fake.mjs) and the [Scheduling wiki](https://github.com/tomlazelle/PolyTransitProject/wiki/Scheduling).

## Try it

[`examples/first-use/ts`](https://github.com/tomlazelle/PolyTransitProject/tree/main/examples/first-use/ts) installs this package from npm and runs a validated publish, consume and refusal against RabbitMQ and the registry with one command (`bash run.sh`).

## Choosing a transport

| Transport | Import | Optional peers | Supports |
| --- | --- | --- | --- |
| RabbitMQ (the default) | `polytransit` | none | Events, commands, request/reply, notifications, scheduling through the gateway, admin and replay |
| Azure Service Bus | `polytransit/azure-servicebus` | `@azure/service-bus` | Events, commands, request/reply, registry notifications and the failed-message admin; native scheduling throws `UnsupportedTransportCapabilityError` (schedule through the gateway, which can dispatch to Azure Service Bus) ([guide](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus-typescript.md)) |
| AWS SNS/SQS | `polytransit/aws-sns-sqs` | `@aws-sdk/client-sns`, `client-sqs`, `client-sts` | Events, commands, request/response, registry notifications and the failed-message admin; native scheduling and FIFO are refused by the adapter (schedule through the gateway, which can dispatch to AWS SNS/SQS) ([guide](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs-typescript.md)) |

A core install requires no Azure or AWS package. The transactional outbox and inbox use PostgreSQL (`polytransit/outbox`, `polytransit/inbox`, peer `pg`). Requires Node.js 20 or newer. The exact capability per transport is in the [feature matrix](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/feature-matrix.md).

## Azure Service Bus (optional)

`npm install @azure/service-bus @azure/identity`, then `new Messaging({ applicationName, transport: new AzureServiceBusTransport(app, { connectionString }) })` from `polytransit/azure-servicebus`: events over Service Bus topics and
subscriptions and point-to-point commands over queues (`<endpoint>/<contract>._command`) with the .NET adapter's entity names and wire format, `verify-existing` or `create-if-missing` provisioning, and the neutral publish outcomes. Request/response, registry notifications (`notificationSubscription`) and `AzureFailedMessageAdmin` (inspect, count, replay) are supported; native scheduling is not and fails explicitly. See [`docs/azure-service-bus-typescript.md`](../docs/azure-service-bus-typescript.md).

## AWS SNS/SQS (optional)

`npm install @aws-sdk/client-sns @aws-sdk/client-sqs @aws-sdk/client-sts`, then `new Messaging({ applicationName, transport: new AwsSnsSqsTransport(app, { region }) })` from `polytransit/aws-sns-sqs`: events over SNS topics fanned out to SQS
queues and point-to-point commands over direct SQS queues, with the .NET adapter's names and wire format, `verify-existing` or `create-if-missing` provisioning, and the neutral publish outcomes. Settlement maps to SQS with parking-queue redrive, and the PostgreSQL outbox dispatches through it. Request/response, registry notifications (`notificationQueue`) and `AwsFailedMessageAdmin` (inspect, count, replay) are supported; native scheduling and FIFO are not and fail
explicitly. See [`docs/aws-sns-sqs-typescript.md`](../docs/aws-sns-sqs-typescript.md).
