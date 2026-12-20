# AWS SNS/SQS transport (Go)

Contract-governed **events** over AWS SNS topics fanned out to SQS Standard queues (PT-946) point-to-point **commands** over direct SQS queues (PT-947) and **request/response** (#301) for the Go SDK. It uses the same resource names, queue attributes and message layout as the
.NET adapter ([AWS SNS/SQS (.NET)](aws-sns-sqs.md)) and the [Python](aws-sns-sqs-python.md) and [TypeScript](aws-sns-sqs-typescript.md) adapters, so a Go producer and a .NET, Python or
TypeScript consumer (or the reverse) exchange real SNS/SQS messages. **Native scheduling and FIFO are not supported** and fail explicitly with
`*polytransit.UnsupportedCapabilityError`; a command is never degraded to an event. page covers PT-946 events and PT-947 commands: publish, subscribe, provisioning, outcome classification and health. A basic settlement (ack, retry, defer, park) is in place because a consumer needs it; the reliability behaviour and the PostgreSQL outbox through the adapter are PT-948 ([below](#reliability-how-settlement-maps-to-sqs)).

The adapter is **its own Go module**, `github.com/tomlazelle/PolyTransitProject/go/awssnssqs` (directory `go/awssnssqs`), so a RabbitMQ-only application's `go.mod` never lists an AWS SDK:

```
go get github.com/tomlazelle/PolyTransitProject/go/awssnssqs
```

```go
import (
    polytransit "github.com/tomlazelle/PolyTransitProject/go"
    "github.com/tomlazelle/PolyTransitProject/go/awssnssqs"
)

transport, err := awssnssqs.New("billing", awssnssqs.Options{ // "billing" names the application's queues; credentials come from the usual AWS chain
    Region: "eu-west-1",
})
m, err := polytransit.New(polytransit.Config{ApplicationName: "billing", Transport: transport, RegistryURL: "https://registry.example.com"})
m.Publishes("billing.invoice-issued:1.0")
m.Consumes("orders.order-submitted:1.0", onOrderSubmitted)
err = m.Start(ctx)
id, err := m.Publish(ctx, "billing.invoice-issued", map[string]string{"orderId": "o-1"})
```

`polytransit.Messaging` is unchanged: contract loading and validation, the canonical envelope, correlation and trace headers, the retry policy, the inbox and handler dispatch are the same as on RabbitMQ.
Config fields that configure the RabbitMQ adapter are refused with a custom transport; set AWS settings on `awssnssqs.Options`.

The module's `go.mod` carries a `replace` directive to the checkout (`../`) while the adapter is developed in this repository. A release tags the adapter as `go/awssnssqs/v<version>`, the same version as the
core, from a commit whose `go.mod` requires that published core and has no `replace` ([releasing](releasing.md#go-modules)). So from the first release, `go get github.com/tomlazelle/PolyTransitProject/go/awssnssqs@<version>` works; no release has been cut yet, so until then depend on a checkout of the repository.

## Credentials

The adapter loads the AWS SDK for Go v2 default configuration (`config.LoadDefaultConfig`): environment variables, `AWS_PROFILE` and the shared config, SSO, container and instance roles, web identity. Set
`Options.Credentials` to pass an `aws.CredentialsProvider` yourself. `Options.Region` defaults to `us-east-1`. `Options.ServiceURL` points at an emulator (LocalStack); leave it empty for AWS.
The account that owns the topics is the caller's (STS `GetCallerIdentity`, called once) unless `Options.AccountID` is set, which also removes the need for `sts:GetCallerIdentity` when topics live in another account.

## Mapping

| PolyTransit | AWS |
|---|---|
| Event contract `orders.order-submitted` | SNS topic `pt-orders_porder-submitted` |
| Consuming application `billing` of that contract | SQS queue `pt-billing__orders_porder-submitted`, subscribed to the topic |
| Parking queue (what .NET calls the dead-letter queue) | `<queue>__dlq`, 14 days retention |
| Headers | one message attribute `polytransit-headers`: a JSON object of every header (SQS allows ten attributes per message) |
| Canonical envelope | message body, raw message delivery on the subscription |
| Message id | `x-message-id` in the headers (SNS's own id is not the PolyTransit one) |
| Retry / defer | a copy sent to the same queue with `DelaySeconds` (at most 900), then the original deleted; retry advances `x-retry-count`, defer does not |
| Command to endpoint `billing` | SQS queue `pt-billing__orders_pcharge-card__cmd` (+ `__dlq`), no SNS, same headers attribute |
| Fault / invalid | the message is sent to the parking queue with `polytransit-parked-reason` (`fault`, `invalid`, `unrecognized`) and `polytransit-parked-detail`, then deleted |

Names escape `_` as `_u`, `.` as `_p` and `/` as `_s`, so two different logical names never collide; a name must then fit SNS and SQS limits (topic 256, queue 75 characters plus `__dlq`) or the call is refused naming the
offender. `Options.NamePrefix` (default `pt-`) scopes an environment and lets an IAM policy name `arn:aws:sns:*:*:pt-*`; `NoPrefix` removes it.

## Provisioning

`Options.ProvisioningMode` decides what a start does; the default creates nothing.

* **`VerifyExisting`** (default): a start checks that each queue, its parking queue and the subscription (with `RawMessageDelivery=true`) exist, and that each topic it publishes to exists (`sns:GetTopicAttributes`; skip with `SkipTopicCheck`,
  after which the first publish reports a missing topic). A missing resource fails the start with a `*polytransit.ResourceMissingError` naming it; a missing permission is `ErrPublishRejected`, never "missing". Runtime credentials need only
  `sqs:GetQueueUrl`, `sqs:GetQueueAttributes`, `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:ChangeMessageVisibility`, `sqs:SendMessage` (retry and parking), `sns:Publish`, `sns:GetTopicAttributes` and `sns:ListSubscriptionsByTopic`/`sns:GetSubscriptionAttributes`. No admin permission.
* **`CreateIfMissing`**: creates the topic, the parking queue, the queue (visibility timeout, retention, a redrive policy to the parking queue after `MaxReceiveCount` receives, and a policy that lets the topic send to it) and the subscription with raw delivery. Creation is idempotent and a
  queue that already exists is **never altered**: its own settings and policy are used as they are (the policy must allow the topic to send to it). It needs `sns:CreateTopic`, `sqs:CreateQueue`, `sns:Subscribe` and `sqs:SetQueueAttributes`/`sqs:GetQueueAttributes`.

A publisher never creates a topic in `VerifyExisting` mode: a missing topic is *not sent* (`ResourceMissingError`).

## Commands (point-to-point)

`m.Sends("orders.charge-card:1.0")` and `m.Send(ctx, "orders.charge-card", "billing", payload)` on the sender, `m.Handles("orders.charge-card:1.0", handler)` on the endpoint (the application named `billing`). A command goes **straight to one SQS queue**,
`<prefix><endpoint>__<contract>__cmd` (the .NET name), never through SNS, so it cannot reach event subscribers. Workers of the same application share that queue and compete; each command goes to exactly one of them.

* **Accepted is not handled.** `Send` returns when SQS has accepted the message; the handler runs later, possibly never if it keeps failing (then the message is parked). Delivery is **at-least-once**: a duplicate (a sender that retried after an unknown outcome, a visibility timeout that ended while the handler still ran) is suppressed by the core inbox when one is configured.
* **A missing endpoint is explicit.** The sender looks the queue up (`sqs:GetQueueUrl`, cached) and **never creates it**; a queue that does not exist is `*polytransit.EndpointNotFoundError` (outcome *unroutable*, `ErrEndpointNotFound`), so a typo creates nothing. The receiving application creates (`CreateIfMissing`: the queue and its parking queue, with the redrive policy; no topic, no subscription, no SNS policy) or verifies (`VerifyExisting`: a missing queue fails its start naming it) the queue.
* **Permissions.** Sender: `sqs:GetQueueUrl` and `sqs:SendMessage` on the endpoint's command queue. A denied lookup is `ErrPublishRejected`, never "not found". For a queue in another account set `Options.CommandQueueOwnerAccountID` (the queue's policy must allow the sender).
* **Failures** map as for events: a throttled or unreachable lookup is *not sent*, a refused request *rejected*, a timeout while sending *unknown*.
* The queue settings, settlement (retry and fault, parking with `polytransit-parked-reason`) and visibility extension are the same as for event queues. Broker-native scheduling is outside this adapter; request/response is [below](#requestresponse).

## Request/response

`m.Requests(...)`, `m.Responds(...)` and `m.Request(...)` work as on RabbitMQ ([request-response.md](request-response.md)), with the design and wire of [request-response-cloud-design.md](request-response-cloud-design.md) and the .NET adapter ([Request/response](aws-sns-sqs.md#requestresponse)): a request is a command to `<prefix><endpoint>__<contract>__cmd`; replies need **one short-lived queue per process**, `<prefix><application>__reply__<32 hex>`, created by the process's first request (even under `VerifyExisting`: the single exception to "an existing queue is never created"), read with long polling only while a request is pending, and deleted at a graceful stop. A start sweeps the same application's reply queues idle for 15 minutes; a live process touches its queue every 5 minutes.

* **Rights.** A requesting application needs `sqs:CreateQueue`, `sqs:TagQueue`, `sqs:DeleteQueue`, `sqs:ListQueues`, `sqs:GetQueueAttributes`, `sqs:SetQueueAttributes`, `sqs:ReceiveMessage` and `sqs:DeleteMessage` on `<prefix><application>__reply__*`; a responder needs `sqs:GetQueueUrl` and `sqs:SendMessage` on the requesters' reply queues. A denied `CreateQueue` is a `*polytransit.ResourceMissingError` naming it.
* **A reply to a caller that is gone** is dropped and logged. A request cancelled early keeps the process polling until its deadline; one that never left is forgotten at once. A request that expired in the queue is skipped by the responder (SQS has no per-message time to live). Real SQS refuses to create a queue name it deleted less than 60 seconds ago (`QueueDeletedRecently`); reply names carry a fresh instance id at every start, so this only matters if you delete the queue yourself.
* **Length.** The reply queue name adds 41 characters (`__reply__` and 32 hex) to the prefix and application, within SQS's 80: a long application name fails at `Requests(...)` naming the limit.
* **Tests.** `go/awssnssqs/requests_test.go` on LocalStack: round trip, a failed response, the lifecycle of the queue (created by the first request, deleted at stop), timeout with a late reply, a missing endpoint, a fresh sibling queue that a start does not sweep, and a requester and a responder written the way the .NET transport writes its messages (raw wire, not the .NET assembly). No real-account run yet (#295).

A `Stop` cancels the long poll in progress, but SQS may still answer it: a message it received then stays invisible until the visibility timeout ends, after which it is delivered again.

## Reliability: how settlement maps to SQS

The same mapping as the [.NET](aws-sns-sqs.md), [Python](aws-sns-sqs-python.md) and [TypeScript](aws-sns-sqs-typescript.md) adapters (PT-948):

| PolyTransit result | SQS action |
|---|---|
| `Ack`, `Discard` | `DeleteMessage` |
| `Retry` | send a copy with `x-retry-count` + 1, `x-retry-reason`, `x-retry-timestamp` (UTC) and a delivery delay, then delete the original |
| `Defer` | the same copy with the same `x-retry-count` (no attempt spent), then delete |
| `Fault` | send to the parking queue (`polytransit-parked-reason` = `fault`, `polytransit-parked-detail`, `x-error-consumer`, `x-error-timestamp`), then delete |
| `Invalid` | send to the parking queue (reason `invalid`, `x-invalid-errors`, `x-invalid-consumer`, `x-invalid-timestamp`), then delete |
| not a PolyTransit message | parking queue, reason `unrecognized`, then delete |
| settlement fails, handler escapes, shutdown timeout | `ChangeMessageVisibility(0)` at once (the poller then waits one second before its next receive); SQS redelivers |

The copy or parked message is written **before** the original is deleted, so a crash in between duplicates a message rather than losing it. The canonical `x-message-id` never changes.

* **Two counters.** PolyTransit's `x-retry-count` governs handler failures (each retry is a new SQS message, so its receive count restarts at 1). SQS's receive count with the redrive policy (`MaxReceiveCount`, default 10, on queues this transport creates) governs infrastructure failures: after that many receives SQS moves the message to the parking queue **without** a reason attribute, with its body and `polytransit-headers` intact. A queue that already existed keeps its own redrive policy.
* **Visibility.** While a handler runs, the visibility timeout is pushed forward at half its length, up to `MaxVisibilityExtension`. A handler that outlives that (or whose extension keeps failing) has its message redelivered under the same id; at-least-once means handlers must tolerate it, and the inbox suppresses it. A delete after the visibility ended may fail; that is logged and the message is delivered again.
* **Limits and races.** A delay is whole seconds, at most 15 minutes. A `Stop` cancels the long poll, but SQS may still answer it, and a message received that way stays invisible until its visibility timeout ends. The parking queue keeps messages for 14 days.
* **Replay.** There is no PolyTransit replay service. To replay a parked message, send its body back onto the application's own queue (not the topic: other applications already handled it) with `polytransit-headers` minus the `x-retry-*`, `x-error-*` and `x-invalid-*` entries, plus `x-replay-count`. The id is unchanged, the attempt count restarts and the inbox still suppresses a message the application already handled. This is tested.
* **Counters.** `Stats()` counts publishes and failures by outcome, settlements by disposition, abandoned deliveries, unrecognized messages and visibility extensions; `IsReady` is false for ten seconds after a publishing or receiving problem and while a poller cannot receive (queue gone, access denied).
* **Outage.** A paused or unreachable AWS makes a publish *unknown* (a timeout) or *not sent* (a failed lookup), sets the not-ready window, and the SDK reconnects by itself: the pollers recover and the next publish succeeds (tested by pausing LocalStack).

### Outbox

The Go PostgreSQL outbox ([outbox-go.md](outbox-go.md)) dispatches through this transport: the stored bytes and message id are published to the SNS topic (with `CreateIfMissing` the dispatcher also creates the topic; with `VerifyExisting` a missing topic is a missing resource, **charged** against `MaxAttempts` and ending as poison, while an unreachable AWS is *not sent* and not charged). An unknown outcome leaves the row pending and the retry reuses the id; a dispatcher that dies after SNS accepted a row publishes it again under the same id and the inbox runs the handler once. The .NET standalone outbox worker is not run against the Go adapter in these tests.

## Outcomes and health

`Publish` returns once SNS has taken the message. Failures map to the neutral outcomes (`polytransit.ClassifyPublishOutcome`):

| Failure | Outcome |
|---|---|
| Topic does not exist; ARN could not be worked out; throttling; expired credentials; HTTP 408 | **not sent** (`ErrTransportUnavailable`, a `ResourceMissingError` for the topic) |
| Not authorized, invalid parameter or other 4xx | **rejected** (`ErrPublishRejected`) |
| Timeout, connection failure, 5xx | **unknown** (`ErrPublishOutcomeUnknown`); the outbox republishes under the same message id |

`IsReady` is false before `Start`, after `Stop`, when a poller has died, and for ten seconds after the last connection problem. `Stats()` returns the counters (`Published`, `PublishFailed` by outcome, `Settled` by disposition, `Abandoned`, `Unrecognized`, `VisibilityExtended`).
An unreachable AWS at start is a `*polytransit.StartupError` with `Transient` true. The AWS SDK's retries (`Options.MaxRetries`, default 3) and `OperationTimeout` (default 30 s) bound every call.

## Consuming

Each consumed contract has one poller. `MaxConcurrentCalls` (default 1) messages are handled at once; the poller asks for as many messages as there are free slots. SQS has no lock renewal: while a handler runs the transport pushes the message's visibility
forward at half the `VisibilityTimeout` (default 60 s) up to `MaxVisibilityExtension` (default 30 minutes), so a slow handler does not see its message delivered again. A message without a `polytransit-headers` attribute (raw delivery off, or a foreign writer) or without `x-message-id` is parked as `unrecognized`,
never handled. A delivery that cannot be settled is released at once (`ChangeMessageVisibility(0)`) and the poller pauses a second; a stop that outlasts the shutdown timeout releases the running handlers' messages so another worker gets them now.
Duplicates (at-least-once) are suppressed by the core inbox.

## Failed messages: inspect, count, replay

`FailedMessageAdmin` (package `awssnssqs`, built with `NewFailedMessageAdmin(ctx, options, audit)` from the transport's `Options`) is the Go counterpart of the .NET `AwsFailedMessageAdmin`, the Python one and the TypeScript one, with the same record (`polytransit.FailedMessageRecord`), limits, audit lines and refusals ([design](failed-messages-design.md)). A queue's failed messages live in its parking queue `<queue>__dlq`. **SQS has no peek**, so inspecting receives the messages and gives them back at once: it is not strictly read-only, because each inspection raises `ApproximateReceiveCount` (shown as a diagnostic, never as `Attempts`). A crash mid-call loses nothing: the messages reappear when the 30-second hold ends. Counts are SQS's approximations (`Exact` false, method `sqs-approximate`).

```go
admin, _ := awssnssqs.NewFailedMessageAdmin(ctx, awssnssqs.Options{Region: "eu-west-1"}, log.Println)
records, _ := admin.InspectEvents(ctx, "orders.placed", "billing", awssnssqs.InspectOptions{Limit: 20})
count, _ := admin.CountEvents(ctx, "orders.placed", "billing")
report, _ := admin.ReplayEvents(ctx, "orders.placed", "billing", awssnssqs.ReplayOptions{Limit: 5, DryRun: true})
sdl, _ := admin.InspectSubscriptionFailures(ctx, "orders.placed", "billing", awssnssqs.InspectOptions{}) // what SNS could not deliver: <queue>__sdl
```

* **Replay goes to the source queue, never the topic** (a topic would fan it out to every application), and the parked copy is deleted only after the send succeeded. The copy keeps the identity, correlation, causation, trace and source headers (custom headers as written); retry and failure state go; `x-replay-*` are added. A message with no readable `polytransit-headers` stays parked and is listed in `ReplayReport.Unreplayable`. A message parked after the run began is not replayed (a run cannot loop); that guard uses the local clock, so keep it in sync (NTP). `ReplayOptions.MinInterval` bounds the rate and renews the hold of the whole received batch while it pauses.
* **Subscription failures** (`InspectSubscriptionFailures`, `CountSubscriptionFailures`) read `<queue>__sdl` stage `publish-to-subscription`; a real SNS sends no `ERROR_CODE`/`ERROR_MESSAGE` (read when present), so the reason is absent; replay is not offered for them.
* **Refusals.** A missing permission is an `UnsupportedCapabilityError` naming the capability and the IAM action; a wrong or expired credential is not reported as a missing permission; a missing queue is a `ResourceMissingError`. Needs `sqs:GetQueueUrl`, `sqs:ReceiveMessage`, `sqs:ChangeMessageVisibility` (inspect), `sqs:GetQueueAttributes` (count), and for replay also `sqs:DeleteMessage` on the parking queue and `sqs:SendMessage` on the source queue.
* **Tests.** `go/awssnssqs/admin_test.go`: fake-SQS tests of a refused permission, a copy rejected midway, a failed delete, a foreign message, the loop guard, the dry run and batch renewal, and a LocalStack test of a real failing consumer inspected, counted and replayed under the same id.

## Registry notifications

`Config.RefreshOnNotification` or `m.OnContractPublished(handler, onResync)` works on this transport: the process listens on its own queue `<prefix><application>__contracts__<16 hex>`, subscribed with raw delivery to the SNS topic `pt-polytransit_pcontracts` that a registry with `Notifications:Transport=awssnssqs` publishes to (design `docs/contract-notifications-cloud-design.md`, wire `docs/aws-sns-sqs.md`). The queue is created even under `VerifyExisting` (needs `sqs:CreateQueue`, `SetQueueAttributes`, `TagQueue`, `GetQueueAttributes`, `DeleteQueue`, `ListQueues` on `<prefix><application>__contracts__*` and `sns:Subscribe`, `Unsubscribe`, `ListSubscriptionsByTopic` on the topic), kept alive every 5 minutes, deleted with its subscription at a graceful stop, recreated if a sibling swept it, and abandoned ones of this application are removed at the next start. `Options.NotificationQueue` listens on an existing, already subscribed queue instead and creates nothing. The topic is never created: a missing one fails startup naming it. Notifications are hints; the runtime reconciles with the registry after the listener starts and after a receive problem (at most once a minute). Tested on LocalStack (`go/awssnssqs/notifications_test.go`), which does not enforce IAM; not run on a real account.

## Tests

`go/awssnssqs/transport_test.go`: naming, option validation, capabilities, refusals and outcome classification without AWS; against LocalStack 4.4 (`POLYTRANSIT_AWS_ENDPOINT_URL`): fan-out to three applications, competing workers, verify-existing after create-if-missing, the .NET wire format both ways,
the inbox, `reliability_test.go` (every disposition, visibility extension and expiry, redrive, replay, counters, a paused LocalStack, the outbox; the outbox tests need PostgreSQL, the paused ones a test binary run on the host with `POLYTRANSIT_AWS_PAUSE_CMD`), commands (competing workers, accepted before handled, a missing endpoint is unroutable and creates nothing, the .NET wire format both ways, a duplicate, retry then parking), invalid and unrecognized parking, a missing queue, subscription and topic, retry, fault parking, graceful and interrupted stops, visibility extension. A real-account round trip runs only with `POLYTRANSIT_AWS_REAL=1` (a disposable account; [live cloud](live-cloud.md)); no real-cloud run is recorded.
LocalStack does not enforce IAM, so the authorization paths are unit-tested from error codes.
