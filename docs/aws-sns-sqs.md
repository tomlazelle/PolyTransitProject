# AWS SNS/SQS transport

Events over **SNS topics** fanned out to **SQS Standard queues**, with the same publish, consume and settlement behaviour as the other transports ([transports](transports.md), [ADR 017](adr/017-aws-sns-sqs-events.md)).
Package: `PolyTransit.AwsSnsSqs` (a separate package; applications using other transports pull in no AWS SDK). **Standard** topics and queues: events and point-to-point commands. FIFO, request/response and native scheduling are not supported and fail at startup or at the call.

```csharp
builder.Services.AddMessaging(o =>
{
    o.ApplicationName = "billing";                       // part of the queue name; see Naming
    o.UseContractRegistry("https://registry.example.com");
    o.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>();
    o.UseAwsSnsSqs(a =>
    {
        a.Region = "eu-west-1";                          // credentials come from the AWS SDK chain: role, profile, environment
        a.ProvisioningMode = TransportProvisioningMode.VerifyExisting;   // default
        a.MaxConcurrentCalls = 4;
    });
});
```

Settings can also come from the `AwsSnsSqs` configuration section (`Region`, `ServiceUrl`, `AccountId`, `CommandQueueOwnerAccountId`, `NamePrefix`, `ProvisioningMode`, `VerifyTopics`, `MaxConcurrentCalls`, `WaitTimeSeconds`, `VisibilityTimeout`, `MaxVisibilityExtension`, `MaxReceiveCount`, `MessageRetention`, `MaxRetries`, `OperationTimeout`, `ShutdownTimeout`). `Credentials` is code-only; leave it unset to use the SDK's default chain (IAM role, IRSA, SSO profile, environment). `ServiceUrl` points the transport at an emulator.

## Mapping and naming

| PolyTransit | AWS |
| --- | --- |
| event contract `orders.order-submitted` | SNS topic `pt-orders_porder-submitted` |
| application `billing` consuming it | SQS queue `pt-billing__orders_porder-submitted`, subscribed to the topic with **raw message delivery** |
| the queue's failures | parking queue `pt-billing__orders_porder-submitted__dlq` (the queue's SQS dead-letter queue) |
| command contract `orders.cancel-order` to endpoint `billing` | SQS queue `pt-billing__orders_pcancel-order__cmd` (no SNS), parking queue `...__cmd__dlq` |
| workers of one application | compete on that application's queue |
| two applications | each has its own queue, so each gets its own copy |

AWS names allow only letters, digits, `-` and `_`, so `.` is written `_p`, `/` is `_s` and `_` is `_u` (an escape that can never make two contracts collide), after a prefix (`NamePrefix`, default `pt-`; use one per environment and scope IAM with `arn:aws:sns:*:*:pt-*`). A topic name may be 256 characters and a queue name 80, including the parking suffix: a name that does not fit fails at start naming the limit.

## Messages

* The queue message **body is the canonical JSON** byte for byte (raw delivery); the PolyTransit headers travel in **one** message attribute `polytransit-headers` (a JSON object), because AWS allows only ten attributes. Correlation, causation, trace context, contract version and source arrive unchanged.
* The **canonical message id** is `x-message-id` in those headers and is what consumers deduplicate on. SNS's and SQS's own ids differ per hop and are only logged (debug).
* A queue message without `polytransit-headers` (raw delivery off, or a foreign writer) is **parked** with reason `unrecognized` and counted in `polytransit.aws.unrecognized`; it is never handled.

## Commands

`ICommandSender.SendAsync("billing", command)` calls `sqs:SendMessage` on the queue `<prefix><endpoint>__<contract>__cmd`, and the application named `billing` consumes it when it registers a command handler (`AddCommandHandler`). SNS is never involved, so a command can never be fanned out or published as an event.

* **Queue resolution.** The sender looks the queue up by name (`sqs:GetQueueUrl`) in its own account, or in `CommandQueueOwnerAccountId` for an endpoint that lives in another account (that queue's resource policy must allow the sender both `sqs:GetQueueUrl` and `sqs:SendMessage`; the option applies to every command this application sends, so one application cannot address local and foreign endpoints at once). The URL is cached and dropped when the queue disappears.
* **Missing endpoint.** RabbitMQ returns a *mandatory* publish whose queue does not exist; SQS refuses the lookup (*queue does not exist*). Both surface as `EndpointNotFoundException` (publish outcome *unroutable*) with the queue name in the message, never silently dropped. SQS gives the same answer when an identity may not see a queue, so check the sender's permissions too. Once the queue exists, a send is *accepted* when SQS holds it, whether or not a worker runs: acceptance is not processing, and a command waits (up to the queue's retention, 4 days by default) for a worker.
* **Who creates the queue.** The *receiving* application, when it starts its command handler: `CreateIfMissing` creates the queue and its parking queue, `VerifyExisting` (default) fails startup naming a missing one. A sender needs only `sqs:GetQueueUrl` and `sqs:SendMessage` and never creates a queue, so a mistyped endpoint is an error, not a new queue.
* **One handler per delivery, not per command.** Workers of one endpoint share the queue and SQS Standard hands each delivery to one of them at a time. SQS Standard is **at-least-once**: a command can occasionally be delivered more than once (a publisher retry after an unknown outcome, a lost delete, a visibility timeout shorter than the handler), possibly to different workers, always with the same `x-message-id`. There is no exactly-once processing: make handlers idempotent, or use the [inbox](idempotency.md), which acknowledges a duplicate without running the handler (tested).
* **Settlement, visibility, retry, parking and shutdown** are the same as for events. An invalid command is parked with its validation errors and never redelivered.
* Not in scope: FIFO queues, request/response, native scheduling and DLQ replay tooling.

## Provisioning and permissions

| Mode | Behaviour | IAM needs |
| --- | --- | --- |
| `VerifyExisting` (default) | creates nothing; fails at start naming a missing queue, parking queue, subscription (or one without raw delivery) and, with `VerifyTopics`, a missing topic | consumers: `sqs:GetQueueUrl`, `sqs:GetQueueAttributes`, `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:ChangeMessageVisibility`, `sqs:SendMessage` (retry copies and parking) on their queues and parking queues, `sns:ListSubscriptionsByTopic`, `sns:GetSubscriptionAttributes`, `sns:GetTopicAttributes` on the topics; publishers: `sns:Publish` (and `sns:GetTopicAttributes` unless `VerifyTopics` is off) |
| `CreateIfMissing` | creates the topic, parking queue, queue and subscription (for a command handler: the command queue and its parking queue); never alters existing ones | also `sns:CreateTopic`, `sns:Subscribe`, `sqs:CreateQueue`, `sqs:SetQueueAttributes` |

Without `AccountId` the transport asks STS who the caller is (`sts:GetCallerIdentity` needs no permission). Create the entities in your infrastructure code (CloudFormation, Terraform, CDK):

```
SNS topic            pt-orders_porder-submitted
SQS parking queue    pt-billing__orders_porder-submitted__dlq    (retention 14 days)
SQS queue            pt-billing__orders_porder-submitted         RedrivePolicy {deadLetterTargetArn: <parking queue>, maxReceiveCount: 10}
SQS queue policy     Allow Service sns.amazonaws.com sqs:SendMessage on the queue, Condition ArnEquals aws:SourceArn = <topic ARN>
SNS subscription     protocol sqs, endpoint <queue ARN>, attribute RawMessageDelivery=true
```

**Cross-account.** Topics can live in another account: set `AccountId` to the owner's account id, let the topic policy allow your account to `sns:Subscribe` (and the publisher account to `sns:Publish`), and keep the queue policy above on your queue. Queues always belong to the consuming application's account, and topic and queue must be in the same region (SNS delivers to SQS within a region only).

## Behaviour

* **Publish:** returning means SNS accepted the message, not that a queue received it or anyone processed it. A timeout, connection failure or server error is an *unknown* outcome (`PublishOutcomeUnknownException`): retry with the same message id and consumers deduplicate. A missing topic is *not sent* (`TransportResourceMissingException`); an authorization or parameter refusal is *rejected*; throttling is *unavailable, not sent*. A topic with no subscription accepts and drops the message (no unroutable detection).
* **Receive:** long polling (`WaitTimeSeconds`, 20 by default), at most `MaxConcurrentCalls` handlers per queue, never fetching more than there are free slots.
* **Visibility:** SQS has no lock renewal, so while a handler runs the transport extends the visibility timeout at half its length, up to `MaxVisibilityExtension` (30 minutes by default; counted in `polytransit.aws.visibility_extended`). A handler that outlives it loses the message to another delivery: set it above your longest handler. After a crash a message is redelivered when its visibility timeout (default 60 s) ends.
* **Retry:** a failing handler gets the configured retry schedule: a copy with the new `x-retry-count` is sent with a delivery delay (whole seconds, at most 15 minutes, so a longer configured delay is shortened) and the original deleted. Deferral keeps the count.
* **Parking:** `Fault` and `Invalid` messages are written to the parking queue with `polytransit-parked-reason` (`fault`, `invalid`, `unrecognized`) and `polytransit-parked-detail`, plus the diagnostic headers (`x-error-*`, `x-invalid-*`), then deleted from the queue. SQS also moves a message to the parking queue after `MaxReceiveCount` receives (infrastructure failures).
* **Shutdown:** in-flight handlers get `ShutdownTimeout`; then they are cancelled and their messages made visible at once.
* **Health:** `ITransportStatus.IsConnected` is false before start, after a receive loop ends, and for 30 seconds after the last connection problem.
* **Metrics** (meter `PolyTransit.AwsSnsSqs`): `polytransit.aws.published`, `.publish_failed` (outcome), `.settled` (disposition), `.abandoned`, `.visibility_extended`, `.unrecognized`.

## Limitations

* Standard topics and queues only: no FIFO, no ordering guarantee, no deduplication by SQS. Request/response, native delay and scheduling are not supported.
* At-least-once: a crash between sending a retry or parking copy and deleting the original delivers the message twice, with the same message id.
* The retry delay is whole seconds up to 15 minutes. A message larger than 256 KB (body plus attributes) is rejected by AWS.
* Parking is explicit (a queue), but there is no tooling to replay it yet; PT-808 covers operations.

## Tests

* `dotnet test dotnet/tests/PolyTransit.AwsSnsSqs.Tests`: options, names, registration, capability reporting.
* `dotnet test dotnet/tests/PolyTransit.IntegrationTests --filter "FullyQualifiedName~AwsSnsSqs"`: the shared [conformance suite](transport-conformance.md) and AWS specific tests against **LocalStack** (SNS, SQS, STS) in a container (Docker). The image is pinned to `localstack/localstack:4.4`, the last community release that starts without an account token. LocalStack does not enforce IAM, so permissions are verified only by the gated smoke test.
* `AwsSnsSqsRealAwsTests` run only with `POLYTRANSIT_AWS_SMOKE=1` and AWS credentials and `AWS_REGION` for a disposable account: it creates a prefixed topic, queues and subscription, flows an event through, and deletes them.
