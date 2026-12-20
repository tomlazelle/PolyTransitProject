# AWS SNS/SQS transport

Events over **SNS topics** fanned out to **SQS Standard queues**, with the same publish, consume and settlement behaviour as the other transports ([transports](transports.md), ADR 017).
The Python and TypeScript SDKs each have an events and commands adapter, with the same names and wire format: [AWS SNS/SQS (Python)](aws-sns-sqs-python.md), [AWS SNS/SQS (TypeScript)](aws-sns-sqs-typescript.md). The Go SDK has an events, commands and reliability adapter in its own module: [AWS SNS/SQS (Go)](aws-sns-sqs-go.md).
Package: `PolyTransit.AwsSnsSqs` (a separate package; applications using other transports pull in no AWS SDK). **Standard** topics and queues: events, point-to-point commands and request/response (all four SDKs). FIFO and native scheduling are not supported and fail at startup or at the call.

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

Settings can also come from the `AwsSnsSqs` configuration section (`Region`, `ServiceUrl`, `AccountId`, `CommandQueueOwnerAccountId`, `NamePrefix`, `ProvisioningMode`, `VerifyTopics`, `MaxConcurrentCalls`, `WaitTimeSeconds`, `VisibilityTimeout`, `MaxVisibilityExtension`, `MaxReceiveCount`, `MessageRetention`, `MaxRetries`, `ParkingDepthInterval`, `OperationTimeout`, `ShutdownTimeout`). `Credentials` is code-only; leave it unset to use the SDK's default chain (IAM role, IRSA, SSO profile, environment). `ServiceUrl` points the transport at an emulator.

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
* Not in scope: FIFO queues and native scheduling. Request/response is in .NET, Python, TypeScript and Go, see [Request/response](#requestresponse).

## Request/response

The .NET adapter (`IRequestTransport`), the Python, TypeScript and Go adapters implement request/response as designed in [request-response-cloud-design.md](request-response-cloud-design.md). A request is a command to `<prefix><endpoint>__<contract>__cmd` with `x-reply-to`, `x-expires-at` and `x-message-kind: request`. Replies need **one short-lived queue per process**, because SQS cannot receive only your own messages from a shared queue: `<prefix><application>__reply__<32 hex>`, the hex part being the process's instance id (new at every start). The reply address stays the protocol string `<application>._reply.<32 hex>`, and a responder derives the queue from the validated address, so a hostile `x-reply-to` can name nothing but a reply queue.

* **Lazy creation, no idle polling.** The queue is created by the process's first request (`MessageRetentionPeriod` 60 s, the SQS minimum; `VisibilityTimeout` 30 s; tag `polytransit:owner = <application>`) and read with long polling only while a request is pending (until its `x-expires-at`). With no request in flight there are no receive calls. A request that is cancelled early keeps the loop polling until its deadline; one that never left (endpoint not found, send failed) is forgotten at once.
* **Cleanup.** A graceful stop deletes the queue. At its next start, the same application lists its `<prefix><application>__reply__` queues and deletes those not touched for 15 minutes (a live process refreshes `LastModifiedTimestamp` every 5 minutes for as long as it runs, idle or not, by alternating `VisibilityTimeout` between 30 and 31 so SQS sees a change). A queue deleted behind the process's back is created again when the receive fails; a reply sent in between is lost and that request times out: the leftovers of crashed processes. This is best effort and logged if it is not permitted.
* **Rights.** A requesting application needs `sqs:CreateQueue`, `sqs:TagQueue`, `sqs:DeleteQueue`, `sqs:ListQueues`, `sqs:GetQueueAttributes`, `sqs:SetQueueAttributes`, `sqs:ReceiveMessage` and `sqs:DeleteMessage` on `<prefix><application>__reply__*`, **also under `VerifyExisting`**: a per-process queue cannot be created by infrastructure code, so this is the single exception to "an existing queue is never created". A responder needs `sqs:GetQueueUrl` and `sqs:SendMessage` on the requesters' reply queues (`<prefix>*__reply__*`, or the named ones).
* **Recreating a deleted queue.** SQS refuses to create a queue of the name of one deleted in the last 60 seconds (`QueueDeletedRecently`), so a process whose queue was deleted behind its back creates it again only after that minute; requests in the window time out.
* **A reply to a caller that is gone** (`QueueDoesNotExist`) is dropped and logged at debug level, as RabbitMQ drops an unroutable reply; if the queue still exists but nobody reads, the 60 s retention removes it. Replies are durable for at most 60 s.
* **A request that expired in the queue.** SQS has no per-message time to live: the responder skips a request whose `x-expires-at` has passed (and deletes it) without running the handler, but it occupies the command queue until a worker reads it.
* **Length.** The reply queue name adds 41 characters (`__reply__` and 32 hex) to the prefix and application, within SQS's 80: a long application name fails at start naming the limit.
* **LocalStack.** `AwsRequestResponseTests`, the shared conformance scenarios and the Python tests (`python/tests/test_aws_sns_sqs.py`) run against LocalStack; there is no real-account run yet.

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

**Subscription dead-letter queue (optional, .NET).** SNS delivery failures (the queue is gone, its policy no longer lets the topic write, a KMS key SNS cannot use) are a *different place* from consumer failures: without a subscription redrive policy SNS drops those messages. Set `AwsSnsSqsOptions.SubscriptionDeadLetterQueue = true` (config key `SubscriptionDeadLetterQueue`; off by default) to use a dedicated queue `<queue>__sdl`:

```
SQS queue            pt-billing__orders_porder-submitted__sdl    (retention 14 days)
SQS queue policy     Allow Service sns.amazonaws.com sqs:SendMessage on that queue, Condition ArnEquals aws:SourceArn = <topic ARN>
SNS subscription     attribute RedrivePolicy {"deadLetterTargetArn": "<that queue's ARN>"}
```

`CreateIfMissing` creates the queue with that policy and sets the redrive policy on a subscription **it creates**; a subscription that already exists is never altered: if it lacks the redrive policy the start fails naming it (as `VerifyExisting` does) instead of running without the safety net. `VerifyExisting` fails at start naming exactly what is missing (the queue, or the subscription's redrive policy and the ARN it should point to) and changes nothing. IAM: `sqs:CreateQueue` and `sqs:SetQueueAttributes` for the queue, and `sns:Subscribe` with the `RedrivePolicy` attribute. **KMS:** if the topic or either queue uses a customer-managed key, its key policy must allow `sns.amazonaws.com` to `kms:GenerateDataKey*` and `kms:Decrypt` (a failed delivery caused by a key lands in this queue, not in the parking queue), and the dead-letter queue itself may use a key SNS can use. `AwsFailedMessageAdmin.InspectSubscriptionFailuresAsync` and `CountSubscriptionFailuresAsync` read it as stage `PublishToSubscription`, with `nativeReason` and `nativeDescription` taken from SNS's `ERROR_CODE` and `ERROR_MESSAGE` when present (a real SNS sends neither, checked live on 2026-12-20, so they are null there); it is read-only in the same sense as the parking queue (receive and release). Replay is not offered for these messages: fix the cause, then the producer publishes again. Commands do not use SNS and have no such queue.

**Cross-account.** Topics can live in another account: set `AccountId` to the owner's account id, let the topic policy allow your account to `sns:Subscribe` (and the publisher account to `sns:Publish`), and keep the queue policy above on your queue. Queues always belong to the consuming application's account, and topic and queue must be in the same region (SNS delivers to SQS within a region only).

## Behaviour

* **Publish:** returning means SNS accepted the message, not that a queue received it or anyone processed it. A timeout, connection failure or server error is an *unknown* outcome (`PublishOutcomeUnknownException`): retry with the same message id and consumers deduplicate. A missing topic is *not sent* (`TransportResourceMissingException`); an authorization or parameter refusal is *rejected*; throttling is *unavailable, not sent*. A topic with no subscription accepts and drops the message (no unroutable detection).
* **Receive:** long polling (`WaitTimeSeconds`, 20 by default), at most `MaxConcurrentCalls` handlers per queue, never fetching more than there are free slots.
* **Visibility:** SQS has no lock renewal, so while a handler runs the transport extends the visibility timeout at half its length, up to `MaxVisibilityExtension` (30 minutes by default; counted in `polytransit.aws.visibility_extended`). A handler that outlives it loses the message to another delivery: set it above your longest handler. After a crash a message is redelivered when its visibility timeout (default 60 s) ends.
* **Retry:** a failing handler gets the configured retry schedule: a copy with the new `x-retry-count` is sent with a delivery delay (whole seconds, at most 15 minutes, so a longer configured delay is shortened) and the original deleted. Deferral keeps the count.
* **Parking:** `Fault` and `Invalid` messages are written to the parking queue with `polytransit-parked-reason` (`fault`, `invalid`, `unrecognized`) and `polytransit-parked-detail`, plus the diagnostic headers (`x-error-*`, `x-invalid-*`), then deleted from the queue. SQS also moves a message to the parking queue after `MaxReceiveCount` receives (infrastructure failures).
* **Shutdown:** in-flight handlers get `ShutdownTimeout`; then they are cancelled and their messages made visible at once.
* **Health:** `ITransportStatus.IsConnected` is false before start, after a receive loop ends, and for 30 seconds after the last connection problem.
* **Metrics** (meter `PolyTransit.AwsSnsSqs`): `polytransit.aws.published`, `.publish_failed` (outcome), `.settled` (disposition), `.abandoned`, `.visibility_extended`, `.unrecognized`, and the gauge `.parking_depth{queue}` (see Operating it).

## Reliability: how settlement maps to SQS

| PolyTransit result | SQS action | Notes |
| --- | --- | --- |
| `Ack` | `DeleteMessage` | |
| `Retry` (attempts left) | send a copy with a delivery delay, then delete the original | `x-retry-count` counts PolyTransit attempts; the copy is a new SQS message, so its receive count restarts at 1 |
| `Defer` | send a copy with a delay, then delete; no attempt is spent | |
| `Fault` (attempts exhausted) | send to the parking queue, then delete | `polytransit-parked-reason` = `fault`, `polytransit-parked-detail` = the failure reason, `x-error-consumer`, `x-error-timestamp` (UTC) in the headers |
| `Invalid` | send to the parking queue, then delete | reason `invalid`; `x-invalid-errors` (JSON path/message list), `x-invalid-consumer`, `x-invalid-timestamp` (UTC) |
| not PolyTransit's message | send to the parking queue, then delete | reason `unrecognized` |
| `Discard` | `DeleteMessage` | dropped on purpose, by the handler's decision |
| handler throws, connection lost | `ChangeMessageVisibility(0)` after a 1 second pause | SQS redelivers; its own receive count applies |
| shutdown timeout elapsed | `ChangeMessageVisibility(0)` | another worker gets it immediately |

* **Two counters, no conflict.** PolyTransit's retry count (`x-retry-count`, the configured schedule) governs *handler* failures: each retry is a fresh copy, so SQS's receive count restarts. SQS's *receive count* with the redrive policy (`MaxReceiveCount`, 10 by default on queues this transport creates) governs *infrastructure* failures (a crash, an exception escaping the handler, a visibility timeout that ran out): the message is redelivered and moved to the parking queue after that many receives. Either way it ends in the parking queue and is never dropped silently. The 1 second pause before a release bounds the redelivery rate of a broken dependency, so `MaxReceiveCount` is also the minimum number of seconds it takes to park.
* **Limits.** A retry or defer delay is whole seconds and at most 15 minutes (SQS delivery delay); a longer configured delay is shortened to it. A visibility timeout is at most 12 hours and the transport extends it up to `MaxVisibilityExtension`. SQS keeps a message for `MessageRetention` (4 days by default, at most 14). A message, body plus attributes, is at most 256 KB.
* **Visibility expiry.** While a handler runs the transport extends the visibility timeout. If an extension fails, or the handler outlives `MaxVisibilityExtension`, the message becomes visible and is delivered again with the same message id: handlers must tolerate duplicates, and the [inbox](idempotency.md) acknowledges one without running the handler. Tested: a handler more than twice as long as the visibility timeout is not redelivered while it runs; with the extension off, the redelivery carries the same message id.
* **Settlement ambiguity.** A delete that fails after the handler succeeded leaves the message to be delivered again; a retry copy sent before a failed delete delivers twice. Both are at-least-once with the same message id, never loss. Standard queues can also deliver a message twice without any failure.
* **Which distinctions need what.** `fault`, `invalid` and `unrecognized` are told apart by the attributes the *transport* writes when it parks a message. Messages that SQS itself moves (redrive after `MaxReceiveCount`) arrive in the same parking queue *without* a reason attribute: they carry the original body and `polytransit-headers`, and the SQS `DeadLetterQueueSourceArn` tells you which queue they left. Telling "handler kept failing" from "consumer crashed repeatedly" beyond that needs your own logs, and replaying needs admin tooling (below); there is no PolyTransit-owned replay service.
* **Wrapping and raw delivery.** Events and commands reach the handler the same way: the queue message body is the canonical envelope and `polytransit-headers` holds the headers. Events get there through an SNS subscription with `RawMessageDelivery=true` (checked at startup in `VerifyExisting`, set by `CreateIfMissing`); commands skip SNS. A subscription without raw delivery would wrap the body in an SNS notification, which is why it is refused at startup and why a message without the headers attribute is parked as `unrecognized` rather than guessed at.
* **Outbox.** Both the built-in and the standalone outbox dispatch events and commands through this transport (`IMessageTransport`; no separate HTTP publish path); an unknown publish outcome keeps the row pending and the retry reuses the message id, and a command row for a missing queue is reported unroutable (tested by the shared conformance suite).
* **Excluded.** FIFO topics and queues (no ordering or SQS deduplication), native delayed delivery and scheduled messages (`IMessageScheduler` and the schedule providers are unchanged; `DelayedDelivery` is not declared), and broker-level unroutable detection (an SNS topic with no subscription accepts and drops; `UnroutableDetection` is not declared).

## Operating it

**Parking queues.** Every consumed queue has a parking queue (`<queue>__dlq`, 14 days retention when this transport creates it). Reasons: `fault`, `invalid`, `unrecognized` (written by PolyTransit) or none (moved by SQS redrive, with the same body and headers). The `x-message-id` in `polytransit-headers` identifies the original in every case.

**Inspect and count (.NET library).** `PolyTransit.AwsSnsSqs.Admin.AwsFailedMessageAdmin` lists and counts the parking queue (`<queue>__dlq`) as the normalized `FailedMessageRecord` of [failed-messages-design.md](failed-messages-design.md):

```csharp
using var admin = new AwsFailedMessageAdmin(options);   // the same AwsSnsSqsOptions as the transport
IReadOnlyList<FailedMessageRecord> failed = await admin.InspectEventsAsync("orders.order-submitted", application: "shipping", limit: 20);
IReadOnlyList<FailedMessageRecord> commands = await admin.InspectCommandsAsync(endpoint: "shipping", contract: "orders.ship");
FailedMessageCount depth = await admin.CountEventsAsync("orders.order-submitted", "shipping");   // approximate: SQS gives no exact count
```

The parking queue holds both messages PolyTransit parked (`polytransit-parked-reason` `fault`, `invalid`, `unrecognized`) and messages SQS moved itself at `maxReceiveCount` (no reason attribute, `nativeReason` is `null`; the stage is reported as `ConsumerProcessing` because only a consumer that never finished can cause it). **SQS has no peek**, so inspecting is *not strictly read-only*: it receives the messages and makes them visible again at once (visibility timeout 30 seconds, then released), which raises SQS's `ApproximateReceiveCount` by one per inspection. That number is therefore shown only as a diagnostic (`sqs-approximate-receive-count`) and `Attempts` is `null`. Nothing is deleted, and a crash mid-call loses nothing (the messages reappear after 30 seconds). While one operator inspects, the messages are in flight for others, so a second inspection started at the same moment can come back short or empty: compare the list with the count. The body is only included with `showPayload: true`; for `invalid` messages the validation text shows only the failing paths unless the payload is asked for. Permissions on the parking queue: `sqs:GetQueueUrl`, `sqs:ReceiveMessage` and `sqs:ChangeMessageVisibility` (inspect), `sqs:GetQueueAttributes` (count); without them the call throws `UnsupportedTransportCapabilityException` naming the permission, and a missing queue is `TransportResourceMissingException`. The transport reports `FailedMessageInspect`, `FailedMessageCount` and `FailedMessageReplay`; purge is not offered, and an SNS subscription's own delivery-failure DLQ is not covered (the SDK does not configure one).

**Replay (.NET library).** The same class replays, in bounded batches and never in a loop of its own:

```csharp
using var admin = new AwsFailedMessageAdmin(options, audit: line => logger.LogWarning("{Audit}", line));
ReplayReport dry = await admin.ReplayEventsAsync("orders.order-submitted", "shipping", new ReplayOptions(Limit: 10, DryRun: true));
ReplayReport run = await admin.ReplayEventsAsync("orders.order-submitted", "shipping", new ReplayOptions(["<message id>"], MinInterval: TimeSpan.FromMilliseconds(200)));
ReplayReport cmds = await admin.ReplayCommandsAsync("shipping", "orders.ship");
if (run.Failure is not null) { /* the run stopped: treat as failed */ }
```

Each message is sent to its **source queue** (never the topic, which would fan it out to every application) with the same canonical `x-message-id`, correlation, causation, trace and source, without `x-retry-*`, `x-error-*` and `x-invalid-*`, and with `x-replay-count`, `x-replayed-at` and `x-replayed-from`; the parked message is deleted **only after SQS accepted the copy**. If a send fails the parked message stays and the run stops (`ReplayReport.Failure`); a missing source queue throws `TransportResourceMissingException` and missing permissions throw `UnsupportedTransportCapabilityException` naming the action (`sqs:ReceiveMessage` and `sqs:DeleteMessage` on the parking queue, `sqs:SendMessage` on the source queue). If the copy was sent but the delete failed, the run stops and the parked message reappears after 30 seconds, so another run replays it again (a duplicate the inbox suppresses). A run never takes messages parked after it started (a replay that fails again is not replayed twice in one run). Messages without readable `polytransit-headers` carrying an `x-message-id` (`unrecognized`) are left in place and listed in `ReplayReport.Unreplayable`, since replaying them would park them again. A run takes at most `Limit` messages (default 10, at most 1000) and says `Incomplete` when more may remain; `MinInterval` bounds the rate; `audit` receives one line per replayed message and per stop. Two operators never replay the same message twice: SQS hands a message to one receiver at a time. A dry run receives and releases (SQS has no peek).

**Why not SQS's own redrive (`StartMessageMoveTask`).** It moves messages back unchanged: no replay audit headers, no per-message selection by PolyTransit id, no confirmation per message, and for `fault` and `invalid` messages the failure headers would travel back with them. Per-message republish is used instead; the native task remains a fine tool for messages SQS redriven itself when no audit is needed.

**Retention warning.** SQS deletes a message when its retention period ends, *including in the parking queue*. A message PolyTransit parked is a new send, so its clock starts at parking; a message SQS redrove at `maxReceiveCount` keeps its original enqueue time, so it can have very little time left. Replay or investigate within `AwsSnsSqsOptions.MessageRetention` (default 4 days, at most 14), and alert on parking queue depth rather than waiting.

**Recovery and replay policy.**
1. Alert on parking depth above zero: the `polytransit.aws.parking_depth{queue}` gauge (polled every `ParkingDepthInterval`, one minute by default, needs `sqs:GetQueueAttributes` on the parking queues), or the CloudWatch metric `ApproximateNumberOfMessagesVisible` of the parking queue.
2. Read the reason and headers (SQS console *Poll for messages*, or `ReceiveMessage` with `MessageAttributeNames=["All"]`). For `invalid`, fix the producer or the contract; for `fault`, fix the consumer or its dependency.
3. Replay by sending the parked body and headers again to the *same queue* (the queue, not the topic: a topic would fan it out to every application) with the same canonical `x-message-id` (the SQS message id is always new; see [message identity](transports.md#message-identity-and-replay)), minus the retry and failure state (`x-retry-*`, `x-error-*`, `x-invalid-*`), so the replay gets a full set of attempts and the inbox suppresses a message that was in fact processed. Delete the parked copy only after the send succeeded. SQS's own *Start DLQ redrive* (console or `StartMessageMoveTask`) moves messages back to the source queue unchanged, which is right for redriven messages and wrong for `fault`/`invalid` ones (their headers carry failure state). Do not replay in bulk before the cause is fixed: the messages park again.

```csharp
var parkingUrl = (await sqs.GetQueueUrlAsync("pt-billing__orders_porder-submitted__dlq")).QueueUrl;
var queueUrl = (await sqs.GetQueueUrlAsync("pt-billing__orders_porder-submitted")).QueueUrl;
while (true)
{
    var batch = (await sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = parkingUrl, MaxNumberOfMessages = 10, WaitTimeSeconds = 5, MessageAttributeNames = ["All"] })).Messages;
    if (batch.Count == 0) break;                       // drained: the script ends
    foreach (var parked in batch)
    {
        var headers = JsonSerializer.Deserialize<Dictionary<string, string>>(parked.MessageAttributes["polytransit-headers"].StringValue)!;
        foreach (var key in headers.Keys.Where(k => k.StartsWith("x-retry-") || k.StartsWith("x-error-") || k.StartsWith("x-invalid-")).ToList()) headers.Remove(key);
        var replays = headers.TryGetValue("x-replay-count", out var n) && int.TryParse(n, out var c) ? c : 0;
        headers["x-replay-count"] = (replays + 1).ToString();                                                         // the audit trail the RabbitMQ admin tool also writes (protocol 6.4)
        headers["x-replayed-at"] = DateTimeOffset.UtcNow.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'");
        headers["x-replayed-from"] = "pt-billing__orders_porder-submitted__dlq";
        await sqs.SendMessageAsync(new SendMessageRequest
        {
            QueueUrl = queueUrl, MessageBody = parked.Body,
            MessageAttributes = { ["polytransit-headers"] = new MessageAttributeValue { DataType = "String", StringValue = JsonSerializer.Serialize(headers) } },
        });
        await sqs.DeleteMessageAsync(parkingUrl, parked.ReceiptHandle);   // only after the send succeeded
    }
}
```

**Monitoring.** CloudWatch per queue: `ApproximateNumberOfMessagesVisible` (backlog), `ApproximateAgeOfOldestMessage` (stuck consumers), `NumberOfMessagesSent`/`Deleted`, and the same for parking queues. PolyTransit metrics (meter `PolyTransit.AwsSnsSqs`): `published`, `publish_failed{outcome}`, `settled{disposition}`, `abandoned`, `visibility_extended`, `unrecognized`, `parking_depth{queue}`. Alert on growing backlog with no `settled` (no workers or stuck handlers), on a rising `abandoned` rate (a failing dependency), on `publish_failed{outcome=unknown}`, on parking depth above zero, and on `ITransportStatus.IsConnected` through the host health check (false before start, after a receive loop ends, and for 30 seconds after the last connection problem).

**Least-privilege IAM.** Scope to the entities by prefix (`pt-` by default, one prefix per environment) rather than `*`. A consumer in `VerifyExisting` mode (ARNs shortened):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Sid": "ConsumeOwnQueues", "Effect": "Allow",
      "Action": ["sqs:GetQueueUrl", "sqs:GetQueueAttributes", "sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility", "sqs:SendMessage"],
      "Resource": ["arn:aws:sqs:eu-west-1:111122223333:pt-billing__*"] },
    { "Sid": "VerifySubscriptions", "Effect": "Allow",
      "Action": ["sns:GetTopicAttributes", "sns:ListSubscriptionsByTopic", "sns:GetSubscriptionAttributes"],
      "Resource": ["arn:aws:sns:eu-west-1:111122223333:pt-*"] }
  ]
}
```

(`sqs:SendMessage` on its own queues is for retry copies and parking.) A publisher and command sender needs only `sns:Publish` (plus `sns:GetTopicAttributes` unless `VerifyTopics` is off) on `arn:aws:sns:...:pt-*` and `sqs:GetQueueUrl` and `sqs:SendMessage` on the command queues it sends to (`arn:aws:sqs:...:pt-<endpoint>__*__cmd`). `CreateIfMissing` adds `sns:CreateTopic`, `sns:Subscribe`, `sqs:CreateQueue`, `sqs:SetQueueAttributes` and `sqs:TagQueue` on the same patterns: use it in development or in a provisioning job, not in production identities. Avoid `sqs:*` and `sns:*`. Queue policies must additionally allow the topic (events) or a foreign sender (cross-account commands), as above.

## Limitations

* Standard topics and queues only: no FIFO, no ordering guarantee, no deduplication by SQS. Native delay and scheduling are not supported; scheduled messages go through the scheduling gateway (`Gateway__Transport=awssnssqs`, [scheduling-gateway.md](scheduling-gateway.md)).
* At-least-once: a crash between sending a retry or parking copy and deleting the original delivers the message twice, with the same message id.
* The retry delay is whole seconds up to 15 minutes. A message larger than 256 KB (body plus attributes) is rejected by AWS.
* Parking is explicit (a queue); replay is an operator script or SQS's DLQ redrive, not a PolyTransit service.

## Tests

* `dotnet test dotnet/tests/PolyTransit.AwsSnsSqs.Tests`: options, names, registration, capability reporting.
* `dotnet test dotnet/tests/PolyTransit.IntegrationTests --filter "FullyQualifiedName~AwsSnsSqs"`: the shared [conformance suite](transport-conformance.md) and AWS specific tests against **LocalStack** (SNS, SQS, STS) in a container (Docker). The image is pinned to `localstack/localstack:4.4`, the last community release that starts without an account token. LocalStack does not enforce IAM, so permissions are verified only by the gated smoke test.
* `AwsSnsSqsReliabilityTests` (LocalStack): visibility expiry, SQS redrive at the receive count with paced redelivery, parked reasons and diagnostics, event duplicates with the inbox, consumer restart, an outage, and the parking depth metric. Queues hold a delivery for 5 seconds.
* `AwsSnsSqsRealAwsTests` run only with `POLYTRANSIT_AWS_SMOKE=1` and AWS credentials and `AWS_REGION` for a disposable account: two tests create prefixed entities, flow an event, then a command, a missing endpoint and a parked fault through, and delete them.

## Contract notifications (.NET listener; other SDKs follow)

The registry announces a published contract on the SNS topic `pt-polytransit_pcontracts` (`Notifications:Transport=awssnssqs`; design `docs/contract-notifications-cloud-design.md`). A .NET application that calls `UseAwsContractNotifications(handler)` or `RefreshContractsOnAwsNotification()` listens on its own queue `<prefix><application>__contracts__<16 hex>` (message retention 10 minutes, tag `polytransit:owner`), subscribed to the topic with raw message delivery and a queue policy allowing that topic to send. Like the reply queues it is touched every 5 minutes, deleted with its subscription at a graceful stop, recreated if another instance swept it, and a queue of this application untouched for 15 minutes is removed at the next start. **This is a second exception to "an existing queue is never altered": the listener creates its own queue, policy and subscription even under `VerifyExisting`.** It needs `sqs:CreateQueue`, `SetQueueAttributes`, `TagQueue`, `GetQueueAttributes`, `DeleteQueue`, `ListQueues` on `<prefix><application>__contracts__*` and `sns:Subscribe`, `Unsubscribe`, `ListSubscriptionsByTopic` on the topic. With `AwsSnsSqsOptions.NotificationQueue` it listens on an existing, already subscribed queue and creates nothing. Notifications are best effort (duplicates and malformed bodies are dropped; a resync reconciles with the registry at most once a minute). The adapter declares `TransportCapabilities.ContractNotifications` while a listener is configured.
