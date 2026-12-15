# Azure Service Bus transport (Go)

Contract-governed **events** over Azure Service Bus topics and subscriptions (PT-936) and point-to-point **commands** over queues (PT-937) for the Go SDK. It uses the same entity names, message properties and settlement behaviour as the
.NET adapter ([Azure Service Bus (.NET)](azure-service-bus.md), [ADR 016](adr/016-azure-service-bus-events.md)) and the [Python](azure-service-bus-python.md) and [TypeScript](azure-service-bus-typescript.md) adapters, so a Go producer and a .NET, Python or
TypeScript consumer (or the reverse) exchange real Service Bus messages. **Request/response, registry notifications and native scheduling are not supported** here and fail
explicitly (`*polytransit.UnsupportedCapabilityError`); the full failure and recovery behaviour and the outbox through this adapter are a separate story (PT-938).

The adapter is **its own Go module**, `github.com/tomlazelle/PolyTransitProject/go/azureservicebus` (directory `go/azureservicebus`), so a RabbitMQ-only application's `go.mod` never lists an Azure SDK:

```
go get github.com/tomlazelle/PolyTransitProject/go/azureservicebus
```

```go
import (
    "github.com/Azure/azure-sdk-for-go/sdk/azidentity"
    polytransit "github.com/tomlazelle/PolyTransitProject/go"
    "github.com/tomlazelle/PolyTransitProject/go/azureservicebus"
)

cred, _ := azidentity.NewDefaultAzureCredential(nil)             // managed identity / Entra ID; or ConnectionString: "Endpoint=sb://..."
transport, err := azureservicebus.New("billing", azureservicebus.Options{ // "billing" is also the subscription name: at most 50 characters
    FullyQualifiedNamespace: "mynamespace.servicebus.windows.net",
    Credential:              cred,
})
m, err := polytransit.New(polytransit.Config{ApplicationName: "billing", Transport: transport, RegistryURL: "https://registry.example.com"})
m.Publishes("billing.invoice-issued:1.0")
m.Consumes("orders.order-submitted:1.0", onOrderSubmitted)
err = m.Start(ctx)
id, err := m.Publish(ctx, "billing.invoice-issued", map[string]string{"orderId": "o-1"})
```

`polytransit.Messaging` is unchanged: contract loading and validation, the canonical envelope, correlation and trace headers, retry policy, the inbox and handler dispatch are the same as on RabbitMQ.
Config fields that configure the RabbitMQ adapter (`Prefetch`, `QueueType`, `ConfirmTimeout`, ...) are refused with a custom transport; set Service Bus settings on `azureservicebus.Options`.

The module's `go.mod` carries a `replace` directive to the checkout (`../`) while the adapter is developed in this repository; a release pins a published core version instead. Until one is tagged, depend on the repository checkout the same way. A nested Go module is published by its own tag (`go/azureservicebus/v<version>`); the release workflow does not create it yet, so **the adapter is not published for `go get` yet**.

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

`azureservicebus.New` returns an error for an application name that can never be a subscription, and a publish of a contract that can never be a topic is *rejected* (`polytransit.ErrPublishRejected`) before anything is sent; it is not a missing resource.

## Commands (point-to-point)

`m.Sends("orders.cancel-order:1.0")` then `m.Send(ctx, "orders.cancel-order", "billing", payload)` sends a command to the endpoint `billing`; `m.Handles(...)` in the `billing` application consumes it.

* **One queue per endpoint and contract**: `<endpoint>/<contract>._command` (the .NET name; `/` cannot occur in an endpoint, so two pairs never share a queue). Workers of the endpoint compete on it: each command goes to exactly one worker and is never delivered to event subscribers, even if an event topic of the same contract name exists. The consumer name the inbox keys on is `<application>.<contract>._command`.
* **A missing queue is `*polytransit.EndpointNotFoundError`** (unroutable; `errors.Is(err, polytransit.ErrEndpointNotFound)`): the command was not sent, and **a sender never creates a queue** (a typo is an error, and it is never degraded to an event). The receiving application provisions its queue: `CreateIfMissing` creates it (Manage rights), `VerifyExisting` fails the handler's startup with a `*polytransit.ResourceMissingError` naming the queue. An existing queue is never altered.
* **Accepted is not handled.** `Send` returns when Service Bus has taken the command (the message id is returned); whether and when a worker handled it is the receiver's business. Delivery is **at-least-once**: a command may be delivered again (a lost lock, a sender that retried after an unknown outcome, the same id), so a handler must tolerate it; the [inbox](idempotency.md) runs it once per message id.
* **Settlement** is the event one without the routing property: `retry` and `defer` send a copy back onto the same queue, a handler that keeps failing is dead-lettered on the queue's dead-letter sub-queue with reason `fault`.
* Permissions: a sender needs **Send** on the queue, a handler **Listen** (and **Manage** only to create it).

## Provisioning and permissions

| Mode | Behaviour | Needs |
| --- | --- | --- |
| `polytransit.VerifyExisting` (default) | creates nothing; a consumer fails at start naming a missing subscription or command queue (`*polytransit.ResourceMissingError`; an authorization failure is `polytransit.ErrPublishRejected`, not a missing resource), and a publisher a missing topic (checked at start through the management API when it is enabled and the identity has Manage rights; a Send-only identity skips the check with a warning, and the first publish reports a missing topic) | **Send** on the topics, **Listen** on the application's subscriptions (*Azure Service Bus Data Sender* and *Receiver*); **Manage** only for the topic check |
| `polytransit.CreateIfMissing` | creates missing topics, subscriptions and command queues (the `polytransit-target` rule replaces the default match-everything rule; a subscription whose rule could not be created is deleted again), never alters existing ones | **Manage** on the namespace |

`CreateIfMissing` requires the management API. **The development emulator has no management API:** set `DisableManagementAPI: true` and use `VerifyExisting` there (the adapter then does not claim `CapCreatesResources`). Create the entities in your infrastructure code; for each subscription add the **target rule** (and remove the default rule):

```
rule name   polytransit-target
SQL filter  [x-target-application] IS NULL OR [x-target-application] = '<application name>'
```

## Behaviour

* **Publish outcomes** (the neutral vocabulary of [delivery semantics](delivery-semantics.md), `polytransit.ClassifyPublishOutcome`):

  | Situation | Returned | Outcome |
  | --- | --- | --- |
  | Service Bus accepted the message | `nil` | accepted (not that anyone processed it) |
  | the topic does not exist | `*polytransit.ResourceMissingError` (names the topic; `errors.Is(err, polytransit.ErrResourceMissing)`) | not sent |
  | the transport is not started or stopped; the namespace is busy or the quota is exceeded; a credential could not produce a token | `polytransit.ErrTransportUnavailable` | not sent |
  | not authorized, message too large, entity disabled | `polytransit.ErrPublishRejected` | rejected |
  | a timeout or communication failure | `polytransit.ErrPublishOutcomeUnknown` | unknown: the message may exist; retry with the same message id and consumers deduplicate |
  | the caller's context ended | `ctx.Err()` | not a neutral outcome |

  An unreachable namespace does not fail a publisher's start without the management API (the SDK connects on first use); its first publish says what happened. A consumer's startup fails with a transient `*polytransit.StartupError` that `StartupRetryTimeout` retries.
* **Consume:** peek-lock. The Go SDK does not renew locks, so the transport renews a message's lock at half its remaining time while the handler runs, up to `MaxLockRenewal` (default 5 minutes). `MaxConcurrentCalls` handlers run at once per subscription.
* **Settlement:** `ack`/`discard` complete; `retry` and `defer` schedule a copy addressed to this application's subscription (`x-target-application`, a fresh broker id, `x-retry-count`) and complete the original;
  `invalid` and `fault` dead-letter with reason `invalid` / `fault`, and the diagnostics (`x-error-*`, `x-invalid-*`) are **properties** of the dead-lettered message as in .NET (and also in the description). A delivery that cannot be settled
  (a lost lock, a lost connection) is abandoned after a one second pause; the broker redelivers and its max delivery count applies. The settlement is basic here; its failure modes are PT-938.
* **Shutdown:** `Stop` stops taking deliveries, lets in-flight handlers finish within `ShutdownTimeout`, then closes; what is still running is delivered again.
* **Health:** `IsReady` is false before start, after stop, and for 10 seconds after the last problem a sender or receiver reported (a connection error, or a deleted subscription or lost role, which is logged as an error and stays unhealthy). A publish in the window still tries; one that fails is unknown or not sent as above.
* **Counters:** `transport.Stats()` (`Published`, `PublishFailed` by neutral outcome, `Settled` by disposition, `Abandoned`, `LockLost`). There are no OpenTelemetry meters yet; trace propagation (`traceparent`) is the core's.

## Configuration reference

| Option | Default | Meaning |
| --- | --- | --- |
| `ConnectionString` **or** `FullyQualifiedNamespace` + `Credential` | | exactly one |
| `ProvisioningMode` | `VerifyExisting` | or `CreateIfMissing` |
| `DisableManagementAPI` | `false` | no management API (create, topic check); `true` for the emulator |
| `MaxConcurrentCalls` | 1 | handlers per subscription at once |
| `MaxLockRenewal` | 5m | how long a running handler's lock is renewed (negative: not renewed) |
| `LockDuration` | 60s | lock duration of subscriptions this transport creates (5s-5m) |
| `MaxDeliveryCount` | 10 | deliveries before the broker dead-letters, on subscriptions this transport creates |
| `OperationTimeout` | 30s | one broker operation; past it a send's outcome is unknown |
| `Logger` | `slog.Default()` | |

## Tests

`go/azureservicebus/transport_test.go`. The first group needs no broker. The rest run against the Service Bus **emulator** (`docker compose -f docker-compose.servicebus.yml up -d --wait`, `POLYTRANSIT_ASB_CONNECTION_STRING`;
the entities come from `conformance/servicebus/emulator-config.json`, so the adapter runs `VerifyExisting` without the management API, how a namespace managed by infrastructure code is used): fan-out of one copy per subscribed application with the envelope intact,
competing workers, the wire format read and written like the .NET adapter, a delivery that is not an envelope dead-lettered, a missing subscription and a missing topic, retry then success, dead-lettering with the fault reason for that application only,
and a graceful and an interrupted stop; for commands (queues `azapp1/conf.cmd0..7`): one worker of the endpoint per command with the identity kept and the send accepted before it is handled, a missing endpoint, a handler's startup on a missing queue, the .NET wire format, an inbox duplicate, and retry on the queue then dead-letter. The tests use each emulator topic once, so start a fresh emulator for each run (`docker compose down -v`). `TestRealNamespaceCreateIfMissingRoundTrip` runs only with
`POLYTRANSIT_ASB_REAL_CONNECTION_STRING` (a disposable Standard-tier namespace with Manage rights; [live cloud](live-cloud.md)); **no real-cloud run is recorded**. CI job `go-azure-servicebus`.

## Limits

* Events and commands only; request/response, notifications, native scheduling and FIFO are not supported. The Go core has no replay tool for Azure: replay a dead-lettered message with the [operator recipe](transports.md#message-identity-and-replay).
* No outbox through this adapter yet, and the .NET standalone dispatcher is not run against it (PT-938).
* Ordering is not guaranteed and delivery is at-least-once: use the [inbox](idempotency.md).
