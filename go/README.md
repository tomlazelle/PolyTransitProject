# polytransit (Go)

Go SDK for [PolyTransit](https://github.com/tomlazelle/PolyTransitProject): contract-governed, language-neutral messaging over
RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports (separate modules). It speaks protocol v1 ([`docs/protocol.md`](../docs/protocol.md)), passes the shared
[`conformance/`](../conformance/README.md) suite and is part of the 4 x 4 interop matrix, so it interoperates with the .NET,
Python and TypeScript SDKs.

```go
import polytransit "github.com/tomlazelle/PolyTransitProject/go"

m, _ := polytransit.New(polytransit.Config{
	ApplicationName: "go-app",
	RegistryURL:     "http://localhost:5050",
	AMQPURL:         "amqp://guest:guest@localhost/",
})
m.Publishes("orders.order-submitted:1.0")
m.Consumes("orders.order-submitted:1.0", func(ctx context.Context, msg *polytransit.Message) error {
	var order struct{ OrderID string `json:"orderId"` }
	if err := msg.Decode(&order); err != nil {
		return err
	}
	fmt.Println("order", order.OrderID, "from", msg.Source)
	return nil
})

_ = m.Start(ctx) // fetches contracts, connects, declares topology, starts consumers
_, err := m.Publish(ctx, "orders.order-submitted", map[string]any{
	"orderId": "f779d3b7-7792-4e25-b93f-90eac0658ef4", "total": 125.5, "submittedAt": "2026-10-02T20:30:00Z",
})
_ = m.Stop(ctx) // lets running handlers finish
```

Requires Go 1.26 or newer. A runnable version is [`examples/quickstart`](examples/quickstart/main.go):

```bash
docker compose up -d --wait rabbitmq contract-registry   # from the repository root
cd go && go run ./examples/quickstart
```

## Try it

[`examples/first-use/go`](https://github.com/tomlazelle/PolyTransitProject/tree/main/examples/first-use/go) fetches this module from the public module proxy and runs a validated publish, consume and refusal against RabbitMQ and the registry with one command (`bash run.sh`).

## Choosing a transport

| Transport | Module | Supports |
| --- | --- | --- |
| RabbitMQ (the default) | `github.com/tomlazelle/PolyTransitProject/go` | Events, commands, request/reply, notifications, scheduling through the gateway, admin and replay |
| Azure Service Bus | `github.com/tomlazelle/PolyTransitProject/go/azureservicebus` (own module) | Events, commands, request/response, registry notifications and the failed-message admin; native scheduling returns `UnsupportedCapabilityError` (schedule through the gateway, which can dispatch to Azure Service Bus) ([guide](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus-go.md)) |
| AWS SNS/SQS | `github.com/tomlazelle/PolyTransitProject/go/awssnssqs` (own module) | Events, commands, request/response, registry notifications and the failed-message admin; native scheduling and FIFO are refused by the adapter (schedule through the gateway, which can dispatch to AWS SNS/SQS) ([guide](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs-go.md)) |

The core module lists no Azure or AWS dependency; you add the adapter module you use. Requires Go 1.26 or newer. The exact capability per transport is in the [feature matrix](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/feature-matrix.md).

## What it does

* **Contracts.** Declare what you publish, send, consume, handle, request and respond to before `Start`. The contracts are fetched
  once from the registry at startup and compiled (JSON Schema 2020-12 with `format` asserted); the registry is never called per
  message. A secured registry needs `RegistryToken`, or `RegistryTokenFunc`, which is asked before every request so a rotated token
  is picked up without a restart ([`docs/registry-security.md`](../docs/registry-security.md)).
* **Registration first, or opt out.** Validation needs a registered contract, and `Start` fails if a declared one is missing. To publish or
  consume without one, pass `polytransit.Unvalidated()` to the declaration (`Publishes`, `Consumes`, `Sends`, `Handles`, `Requests`,
  `Responds`): nothing is fetched, nothing is validated, `RegistryURL` becomes optional, and a warning is logged
  (runnable: [`examples/unvalidated`](examples/unvalidated/main.go); [Contract Lifecycle](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Lifecycle)).
* **Publish.** `Publish` validates the payload locally, wraps it in the envelope and returns only when the broker confirmed it.
  Failures are typed (use `errors.Is`): `*ContractValidationError` (not sent), `ErrTransportUnavailable` (not sent, safe to retry),
  `ErrPublishRejected`, `ErrUnroutable` (with `FailOnUnroutable`), `ErrPublishOutcomeUnknown` (sent, unconfirmed: retrying may
  duplicate; it also matches `ErrTransportUnavailable`). See [`docs/delivery-semantics.md`](../docs/delivery-semantics.md).
* **Consume.** Inbound messages are validated before your handler runs. Invalid messages go to `<queue>._invalid`; a handler that
  returns an error (or panics) is retried through broker-side wait queues (`Retry`, `MaxConsumerAttempts`, `x-retry-count`), then
  moved to `<queue>._error`. Wrap `ErrInvalidMessage` to send a message straight to the invalid queue.
* **Commands and requests.** `Sends`/`Send` and `Handles` for point-to-point commands (a missing endpoint is `ErrEndpointNotFound`);
  `Requests`/`Request` and `Responds` for request/response. Return a `*RequestFailure` from a responder to reject on purpose
  ([`docs/commands.md`](../docs/commands.md), [`docs/request-response.md`](../docs/request-response.md)).
* **Topology.** `QueueType` / `ContractQueueTypes` choose classic or quorum queues; an existing queue is never altered, a conflict is
  a `*TopologyConflictError` ([Topology (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Topology)).
* **Resilience.** The broker connection is rebuilt automatically with topology and consumers restored; while it is down publishes
  fail immediately and `IsReady()` is false. `Stop` waits for running handlers (`ShutdownTimeout`), then cancels them; their
  messages are redelivered.
* **Correlation and tracing.** Inside a handler, `Publish` fills `correlationId` and `causationId` from the message being handled
  (override with `WithCorrelationID`, `WithCausationID`). Spans and the W3C `traceparent` header use the OpenTelemetry API and are
  no-ops without a tracer provider; `DisableTracing` turns them off ([Observability (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Observability)).
* **Scheduling.** `Scheduler` delivers an event or command later, at a UTC instant, through a pluggable `ScheduleProvider` (idempotent create, status, cancel, reschedule, explicit `tooLate` races, a `context.Context` on every call). `FakeScheduleProvider` is the in-memory test double; the first-party PostgreSQL scheduler is reached through the scheduling gateway with `CreateProvider("native", ...)` ([`examples/scheduling_gateway`](examples/scheduling_gateway/main.go)); Hangfire is `CreateProvider("hangfire", ...)` against a gateway on the Hangfire backend; Quartz is `CreateProvider("quartz", ...)`. See [`examples/scheduling_fake`](examples/scheduling_fake/main.go) and the [Scheduling wiki](https://github.com/tomlazelle/PolyTransitProject/wiki/Scheduling).

* **Failed-message admin.** `polytransit-admin inspect|replay <queue>` (`go install github.com/tomlazelle/PolyTransitProject/go/cmd/polytransit-admin@latest`) and `InspectFailed` / `ReplayFailed` for the `._error` and `._invalid` queues: bounded (limit 1 to 1000, scan cap 10,000), dry run, by id, payloads hidden unless asked, the canonical message id and trace context kept, failure and retry headers dropped, `x-replay-*` recorded. AMQP only; the authorization is the RabbitMQ user's ([Operations wiki](https://github.com/tomlazelle/PolyTransitProject/wiki/Operations)).

* **Generated models.** `polytransit-contracts generate --language go --contracts contracts --out internal/contracts` writes structs for your contracts ([Code Generation wiki](https://github.com/tomlazelle/PolyTransitProject/wiki/Code-Generation)); the generated `<Type>Contract` constants plug into `Publishes` and `Consumes`.

* **AWS SNS/SQS (optional, events, commands, request/response, reliability and the outbox).** `go get github.com/tomlazelle/PolyTransitProject/go/awssnssqs` is a separate module (tagged with the core at each release, `go/awssnssqs/v0.1.0-alpha.3` is the current one): `awssnssqs.New(app, awssnssqs.Options{...})` carries events over SNS topics fanned out to SQS queues with the .NET adapter's names and `polytransit-headers` wire format, `VerifyExisting` or `CreateIfMissing` provisioning, the usual AWS credential chain and the neutral publish outcomes. Commands go straight to SQS queues `<endpoint>__<contract>__cmd`; native scheduling and FIFO are refused explicitly; registry notifications (`Options.NotificationQueue`), request/response and `FailedMessageAdmin` (inspect, count, replay) are supported (settlement maps to SQS operations and the PostgreSQL outbox dispatches through it: see the [reliability section](../docs/aws-sns-sqs-go.md#reliability-how-settlement-maps-to-sqs)). See [`docs/aws-sns-sqs-go.md`](../docs/aws-sns-sqs-go.md).
* **Azure Service Bus (optional, events, commands, request/response, reliability and the outbox).** `go get github.com/tomlazelle/PolyTransitProject/go/azureservicebus` is a separate module (tagged with the core at each release, `go/azureservicebus/v0.1.0-alpha.3` is the current one): `polytransit.Config{Transport: transport}` with `azureservicebus.New(app, azureservicebus.Options{...})` carries events over Service Bus topics and subscriptions with the .NET adapter's entity names and wire format, `polytransit.VerifyExisting` or `CreateIfMissing` provisioning, and the neutral publish outcomes. Commands go to queues `<endpoint>/<contract>._command`; native scheduling is not supported and fails explicitly; registry notifications (`Options.NotificationSubscription`), request/response and `FailedMessageAdmin` (inspect, count, replay) are supported. Settlement maps to Service Bus operations (the transport renews locks and abandons what it cannot settle; the broker's delivery limit dead-letters) and the PostgreSQL outbox dispatches through it: see the [reliability section](../docs/azure-service-bus-go.md#reliability-how-settlement-maps-to-service-bus). See [`docs/azure-service-bus-go.md`](../docs/azure-service-bus-go.md).

## Not in the Go SDK

The [feature matrix](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/feature-matrix.md) is the full list of what Go ships. The gaps worth knowing are: an in-process scheduling engine (Go schedules through the gateway), native broker scheduling and FIFO topics and queues on the cloud adapters, ordering keys and automatic poison replay in the outbox, and purge of failed messages. The SDK never claims them.

## Tests

```bash
cd go
go vet ./... && go test ./...        # unit and conformance, no broker needed
POLYTRANSIT_AMQP_URL=amqp://guest:guest@localhost:5672/ POLYTRANSIT_REGISTRY_URL=http://localhost:5050 \
POLYTRANSIT_MGMT_URL=http://localhost:15672 go test -race ./...   # adds the integration tests
```

The interop CLI used by [`interop/run.py`](../interop/run.py) is [`examples/interop`](examples/interop/main.go).

## Releases

A Go module is published by a git tag. The release workflow tags `go/v<version>` (the repository's release version) and asks the
module proxy for it, so `go get github.com/tomlazelle/PolyTransitProject/go@v<version>` works (for example `@v0.1.0-alpha.3`).
