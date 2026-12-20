# Azure Service Bus transport (Go)

Contract-governed **events** over Azure Service Bus topics and subscriptions (PT-936) point-to-point **commands** over queues (PT-937) and **request/response** (#301) for the Go SDK. It uses the same entity names, message properties and settlement behaviour as the
.NET adapter ([Azure Service Bus (.NET)](azure-service-bus.md), ADR 016) and the [Python](azure-service-bus-python.md) and [TypeScript](azure-service-bus-typescript.md) adapters, so a Go producer and a .NET, Python or
TypeScript consumer (or the reverse) exchange real Service Bus messages. **Native scheduling is not supported** here and fails
explicitly (`*polytransit.UnsupportedCapabilityError`); settlement, lock renewal and loss, redelivery, dead-lettering and the PostgreSQL outbox through this adapter are described under [Reliability](#reliability-how-settlement-maps-to-service-bus) (PT-938).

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

The module's `go.mod` carries a `replace` directive to the checkout (`../`) while the adapter is developed in this repository; a release tags the adapter as `go/azureservicebus/v<version>`, the same version as the core, from a commit whose `go.mod` requires that published core and has no `replace` ([releasing](releasing.md#go-modules)). So from the first release, `go get github.com/tomlazelle/PolyTransitProject/go/azureservicebus@<version>` works; no release has been cut yet, so until then depend on the repository checkout the same way.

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
  (a lost lock, a lost connection) is abandoned after a one second pause; the broker redelivers and its max delivery count applies. The failure modes are under Reliability below.
* **Shutdown:** `Stop` stops taking deliveries, lets in-flight handlers finish within `ShutdownTimeout`, then closes; what is still running is delivered again.
* **Health:** `IsReady` is false before start, after stop, and for 10 seconds after the last problem a sender or receiver reported (a connection error, or a deleted subscription or lost role, which is logged as an error and stays unhealthy). A publish in the window still tries; one that fails is unknown or not sent as above.
* **Counters:** `transport.Stats()` (`Published`, `PublishFailed` by neutral outcome, `Settled` by disposition, `Abandoned`, `LockLost`). There are no OpenTelemetry meters yet; trace propagation (`traceparent`) is the core's.

## Reliability: how settlement maps to Service Bus

The mapping is the .NET one ([reliability](azure-service-bus.md#reliability-how-settlement-maps-to-service-bus)) and the [Python](azure-service-bus-python.md#reliability-how-settlement-maps-to-service-bus) and [TypeScript](azure-service-bus-typescript.md#reliability-how-settlement-maps-to-service-bus) adapters'; this is what the Go adapter does and what `reliability_test.go` proves. The settlement code is shared by an event subscription and a command queue; the dispositions, locks and the delivery limit are tested on a subscription, and retry then dead-letter on a command queue in `transport_test.go`.

| PolyTransit result | Service Bus action | Notes |
| --- | --- | --- |
| `Ack` | complete | |
| `Retry` (attempts left) | schedule a copy for the retry delay, then complete the original | `x-retry-count`, `x-retry-reason`, `x-retry-timestamp` (UTC) are set; the canonical `x-message-id` is unchanged, the copy has a fresh broker id |
| `Defer` | schedule a copy, then complete | `x-retry-count` is **not** advanced: no attempt is spent; `x-retry-reason` says why |
| `Fault` (attempts exhausted) | dead-letter, reason `fault` | the description holds the reason and `x-error-timestamp=...; x-error-consumer=...`, which are also properties |
| `Invalid` | dead-letter, reason `invalid` | the description holds the reason, `x-invalid-errors=[{path,message}]`, timestamp and consumer |
| `Discard` | complete | dropped on purpose, by the handler's decision; nothing is parked |
| a settlement fails (the connection or lock is lost, an unknown disposition) | abandon, then a 1 second pause before the next delivery | the broker redelivers; at its max delivery count it dead-letters with reason `MaxDeliveryCountExceeded` |
| shutdown timeout elapsed | the links are closed with the handler still running, so the message goes back to the broker | another worker takes it after the lock expires (tested: a stop mid-handler) |

* **Two counters, no conflict.** `x-retry-count` governs handler failures: each retry is a new copy, so the broker's delivery count restarts. The broker's max delivery count governs infrastructure failures, ending in the dead-letter queue, never in silent loss. Tested: ten abandoned deliveries of one message, then `MaxDeliveryCountExceeded` with the original `x-message-id`.
* **Lock expiry.** The Go SDK does not renew locks, so the transport renews a message's lock at half its remaining time while the handler runs, up to `MaxLockRenewal` (a negative value turns it off): a 13 second handler on a 5 second lock is delivered once. A renewal that fails is logged and stops. A handler that outlives the lock loses it; the broker delivers the message again **with the same message id** while the first handler is still running, the first handler's completion is refused and counted in `Stats().LockLost`. Use the [inbox](idempotency.md): a handler must tolerate being run twice.
* **Settlement ambiguity.** A completion that fails after the handler succeeded leaves the message to be delivered again, and a scheduled retry copy followed by a failed completion delivers twice. Both are at-least-once with the same message id, never loss.
* **Duplicates.** A message published twice under one id (a publisher retry after an unknown outcome) is delivered twice with that id; the inbox runs the handler once (tested for events and commands).
* **Replay identity.** Replay a dead-lettered message with the recipe in the [.NET guide](azure-service-bus.md#operating-it): the same `x-message-id`, a fresh broker `MessageId`, without `x-retry-*`, `x-error-*` and `x-invalid-*`, with `x-target-application` set to the failing application and `x-replay-count` incremented. Tested: the replay reaches only that application, with the original canonical id and a full set of attempts (retry count 0). There is no Go replay tool for Service Bus; `polytransit-admin` does not read it.
* **Transient connection failure and unknown outcomes.** A paused broker makes a publish *unknown* (counted in `Stats().PublishFailed["unknown"]`, tested directly and through the outbox) and the transport reports itself not ready for 10 seconds; the SDK reconnects by itself and a later publish succeeds. A row whose outcome was unknown stays pending in the outbox, and its retry reuses the message id.
* **Counters.** `transport.Stats()`: `Published`, `PublishFailed` by neutral outcome (`not-sent`, `rejected`, `unknown`, `unroutable`), `Settled` by disposition, `Abandoned`, `LockLost`. The .NET adapter's OpenTelemetry meter has no Go counterpart here; export the counters yourself.

### Outbox

The [Go outbox](outbox-go.md) dispatches events and commands through this transport like any other (it creates the event route on demand and calls `Publish` with the stored bytes and id). Tested against the emulator and PostgreSQL: a row is delivered with its stored message id; an unknown outcome leaves the row pending and the retry reuses the id; a dispatcher that dies after the broker accepted a row (before recording "sent") publishes it again after its lease expires, with the same id, so the consumer sees it twice and the inbox once, and the row is never lost; a row for a missing topic is *not sent* but charged against `MaxAttempts` (a configuration problem, unlike an unreachable broker) and ends as poison. The .NET standalone outbox dispatcher writes the same messages (the same wire format) to the same entities; a live run of the .NET dispatcher against a Go consumer is not part of CI, and nothing here claims more than the tests above.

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

## Registry notifications

`Config.RefreshOnNotification` or `m.OnContractPublished(handler, onResync)` works on this transport: the process listens on the topic `polytransit.contracts` that a registry with `Notifications:Transport=azureservicebus` announces on (design `docs/contract-notifications-cloud-design.md`, wire `docs/azure-service-bus.md`; the topic is created by your infrastructure code, never by the transport). Each process gets its own subscription `ntf-<32 hex>` (auto-delete after an hour idle, deleted at stop, created again if the broker removed it), which needs `ProvisioningMode: CreateIfMissing` with the management API and Manage on the topic. `Options.NotificationSubscription` listens on an existing subscription instead (Listen is enough, nothing is created; the only mode on the emulator). Notifications are hints; the runtime reconciles with the registry after the listener starts and after a receive problem (at most once a minute). Tested on a Service Bus emulator of its own (`conformance/servicebus/notifications-emulator-config.json`, port 5674, `go/azureservicebus/notifications_test.go`); the per-process subscription is not exercised there and nothing ran on a real namespace.

## Tests

`go/azureservicebus/transport_test.go` and `reliability_test.go` (every disposition, lock renewal and loss, the broker's delivery limit, replay identity, the counters, a paused broker, and the outbox: they also need PostgreSQL, `POLYTRANSIT_POSTGRES_URL`, and for the paused-broker tests `POLYTRANSIT_ASB_PAUSE_CMD` / `POLYTRANSIT_ASB_UNPAUSE_CMD`, for example `docker pause polytransit-servicebus-servicebus-1`, which must run on the host that can reach Docker). In `transport_test.go` the first group needs no broker. The rest run against the Service Bus **emulator** (`docker compose -f docker-compose.servicebus.yml up -d --wait`, `POLYTRANSIT_ASB_CONNECTION_STRING`;
the entities come from `conformance/servicebus/emulator-config.json`, so the adapter runs `VerifyExisting` without the management API, how a namespace managed by infrastructure code is used): fan-out of one copy per subscribed application with the envelope intact,
competing workers, the wire format read and written like the .NET adapter, a delivery that is not an envelope dead-lettered, a missing subscription and a missing topic, retry then success, dead-lettering with the fault reason for that application only,
and a graceful and an interrupted stop; for commands (queues `azapp1/conf.cmd0..7`): one worker of the endpoint per command with the identity kept and the send accepted before it is handled, a missing endpoint, a handler's startup on a missing queue, the .NET wire format, an inbox duplicate, and retry on the queue then dead-letter. The tests use each emulator topic once, so start a fresh emulator for each run (`docker compose down -v`). `TestRealNamespaceCreateIfMissingRoundTrip` runs only with
`POLYTRANSIT_ASB_REAL_CONNECTION_STRING` (a disposable Standard-tier namespace with Manage rights; [live cloud](live-cloud.md)); a real-namespace run passed on 2026-12-16 ([run](https://github.com/tomlazelle/PolyTransitProject/actions/runs/49862018507)) for events and commands, recorded in the feature matrix. CI job `go-azure-servicebus`.

## Failed messages: inspect, count, replay

`FailedMessageAdmin` (package `azureservicebus`, built with `NewFailedMessageAdmin(options, audit)` from the transport's `Options`) is the Go counterpart of the .NET `AzureFailedMessageAdmin` ([azure-service-bus.md](azure-service-bus.md#operating-it)), the Python one and the TypeScript one, with the same record (`polytransit.FailedMessageRecord`, nil means the broker does not give it), limits, audit lines and refusals ([design](failed-messages-design.md)). Inspect and count read the dead-letter queue by **peek**: nothing is locked, redelivered or removed. Replay sends each selected message back (events: to the topic with `x-target-application` set to the failing application; commands: to their queue) and completes the dead-letter original only after the broker accepted the copy.

```go
admin, _ := azureservicebus.NewFailedMessageAdmin(azureservicebus.Options{FullyQualifiedNamespace: "ns.servicebus.windows.net", Credential: cred}, log.Println)
records, _ := admin.InspectEvents(ctx, "orders.placed", "billing", azureservicebus.InspectOptions{Limit: 20}) // payload hidden unless ShowPayload
count, _ := admin.CountEvents(ctx, "orders.placed", "billing", azureservicebus.DeadLetter)                  // exact via the management API, else by peek
report, _ := admin.ReplayEvents(ctx, "orders.placed", "billing", azureservicebus.ReplayOptions{Limit: 5, DryRun: true})
```

* **Replay rules.** The copy keeps `x-message-id`, correlation, causation and trace headers and gets a fresh broker id; `x-retry-*`, `x-error-*`, `x-invalid-*` and the dead-letter properties are dropped; `x-replay-count`, `x-replayed-at` and `x-replayed-from` are added. `ReplayOptions{MessageIDs, Limit (default 10), DryRun}`: naming ids takes exactly those, the limit is 1 to 1000, a dry run peeks and changes nothing. Messages a run does not take are released, which raises their broker delivery count by one.
* **Stops, never loses.** A copy the broker refuses stops the run and leaves the original (`ReplayReport.Failure`); a lock lost after the copy was accepted is reported as a possible duplicate (the inbox absorbs it); a refused permission after some messages were replayed is a report listing who got through. A refusal before anything was replayed is an `UnsupportedCapabilityError` naming the capability (`CapFailedMessageInspect`, `CapFailedMessageCount`, `CapFailedMessageReplay`, also declared by the transport; a wrong or expired credential is *not* reported as a missing role); a missing entity or destination is a `ResourceMissingError`.
* **Both diagnostic forms.** This adapter, .NET and TypeScript write `x-error-consumer`, `x-invalid-errors` and the like as properties; the Python adapter writes them into the description. The record reads either.
* **Rights.** Inspect and a peek-count need the *Azure Service Bus Data Receiver* role; an exact count needs Manage; replay needs Receiver and *Data Sender*.
* **Transfer dead-letter queue.** The Azure SDK for Go cannot open it, so inspecting or peek-counting it returns an `UnsupportedCapabilityError`; only its count through the management API (`TransferDeadLetter`) is offered.
* **Tests.** `go/azureservicebus/admin_test.go`: fake-receiver tests of a refused permission, a bad credential, a copy rejected midway, a lost lock, a missing destination and the dry-run bounds, and an emulator test of a real failing consumer inspected, counted and replayed (the emulator has no management API, so the count is by peek).

## Request/response

`m.Requests(...)`, `m.Responds(...)` and `m.Request(...)` work as on RabbitMQ ([request-response.md](request-response.md)), with the design and wire of [request-response-cloud-design.md](request-response-cloud-design.md) and the .NET adapter ([Request/response](azure-service-bus.md#requestresponse)): a request is a command to `<endpoint>/<contract>._command` with the request timeout as the message's time to live; the reply goes into **one session-enabled queue per application**, `<application>._reply`, and **one session per process** (`<application>._reply.<32 hex>`, the hex being the session id), so instances of one application never see each other's replies.

* **Who creates the queue.** The requesting application, when it starts: `CreateIfMissing` creates it (`RequiresSession`, time to live one hour, max delivery count 1, no dead-lettering on expiry; Manage), `VerifyExisting` opens a probe session and fails startup naming the queue (`*polytransit.ResourceMissingError`) if it is missing or does not require sessions (Listen). A responder needs only **Send** on the requester's reply queue and never creates it.
* **Replies.** A reply lives one minute, or the time left until `x-expires-at` when the response carries it (1 second to 1 hour). A reply to an application whose reply queue does not exist is dropped and logged; a reply to a caller that stopped expires unread. Replies are received and deleted (never retried: a lost reply is a timeout); the session lock is renewed while the process waits and a lost session is opened again.
* **Tests.** `go/azureservicebus/requests_test.go` on the emulator: round trip, a failed response, timeout with a late reply, a requester without a reply queue, and a requester and a responder written the way the .NET transport writes its messages (raw wire, not the .NET assembly). The emulator needs `<application>._reply` queues with sessions (`azapp1` and `azapp2` in `conformance/servicebus/emulator-config.json`). No real-namespace run yet (#295).

## Limits

* Events, commands, requests and registry notifications; native scheduling and FIFO are not supported. There is no command-line failed-message tool; the library is [below](#failed-messages-inspect-count-replay).
* The .NET standalone outbox dispatcher is not run against this adapter in CI, there is no OpenTelemetry meter, the real-namespace run covers retry, poison, inbox duplicates and the outbox redelivery identity ([run](https://github.com/tomlazelle/PolyTransitProject/actions/runs/49916154018)) but not the paused-broker scenarios, and the sample `Outbox.Worker` publishes over RabbitMQ only, so it cannot be pointed at this adapter without extending the sample.
* Ordering is not guaranteed and delivery is at-least-once: use the [inbox](idempotency.md).
