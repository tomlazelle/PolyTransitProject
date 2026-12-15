# AWS SNS/SQS transport (Go)

Contract-governed **events** over AWS SNS topics fanned out to SQS Standard queues (PT-946) for the Go SDK. It uses the same resource names, queue attributes and message layout as the
.NET adapter ([AWS SNS/SQS (.NET)](aws-sns-sqs.md)) and the [Python](aws-sns-sqs-python.md) and [TypeScript](aws-sns-sqs-typescript.md) adapters, so a Go producer and a .NET, Python or
TypeScript consumer (or the reverse) exchange real SNS/SQS messages. **Commands, request/response, registry notifications, native scheduling and FIFO are not supported yet.** Commands are refused with
`*polytransit.UnsupportedCapabilityError` until PT-947; request/response, notifications and scheduling are never supported here. Retry, parking and the outbox through this adapter are PT-948; this
page describes what PT-946 ships: publish, subscribe, provisioning, outcome classification and health. A basic settlement (ack, retry, defer, park) is already in place because a consumer needs it.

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

The module's `go.mod` carries a `replace` directive to the checkout (`../`) while the adapter is developed in this repository. A nested Go module is published by its own tag (`go/awssnssqs/v<version>`); the release
workflow does not create it yet, so **the adapter is not published for `go get` yet**.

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
never handled. A delivery that cannot be settled is released at once (`ChangeMessageVisibility(0)`) after a one-second pause; a stop that outlasts the shutdown timeout releases the running handlers' messages so another worker gets them now.
Duplicates (at-least-once) are suppressed by the core inbox.

## Tests

`go/awssnssqs/transport_test.go`: naming, option validation, capabilities, refusals and outcome classification without AWS; against LocalStack 4.4 (`POLYTRANSIT_AWS_ENDPOINT_URL`): fan-out to three applications, competing workers, verify-existing after create-if-missing, the .NET wire format both ways,
the inbox, invalid and unrecognized parking, a missing queue, subscription and topic, retry, fault parking, graceful and interrupted stops, visibility extension. A real-account round trip runs only with `POLYTRANSIT_AWS_REAL=1` (a disposable account; [live cloud](live-cloud.md)); no real-cloud run is recorded.
LocalStack does not enforce IAM, so the authorization paths are unit-tested from error codes.
