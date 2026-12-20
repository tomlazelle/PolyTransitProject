# AWS SNS/SQS transport (TypeScript)

Contract-governed **events** over AWS SNS topics fanned out to SQS **Standard** queues (PT-943) and point-to-point **commands** over SQS queues (PT-944) for the TypeScript SDK. It uses the same topic and queue names, message attributes and settlement behaviour as the
.NET adapter ([AWS SNS/SQS (.NET)](aws-sns-sqs.md), ADR 017) and the [Python adapter](aws-sns-sqs-python.md), so a TypeScript producer and a .NET or Python consumer (or the
reverse, or two TypeScript services) exchange real SNS/SQS messages. **FIFO and native scheduling are not supported** here and fail explicitly
(`UnsupportedTransportCapabilityError`); settlement, failure and recovery and the PostgreSQL outbox through this adapter are described under [Reliability](#reliability-how-settlement-maps-to-sqs) (PT-945).

The adapter is a separate entry point with optional peer dependencies: `npm install @aws-sdk/client-sns @aws-sdk/client-sqs @aws-sdk/client-sts`, then
`import { AwsSnsSqsTransport } from "polytransit/aws-sns-sqs"`. `import "polytransit"` never loads an AWS SDK, so a RabbitMQ-only application is unaffected; importing the subpath without the clients fails with the
module-not-found error naming them.

```ts
import { Messaging } from "polytransit";
import { AwsSnsSqsTransport } from "polytransit/aws-sns-sqs";

const transport = new AwsSnsSqsTransport("billing", { region: "eu-west-1" });   // credentials: the usual AWS chain (environment, profile, role)
const m = new Messaging({ applicationName: "billing", transport, registryUrl: "https://registry.example.com" });
m.publishes("billing.invoice-issued:1.0");
m.consumes("orders.order-submitted:1.0", onOrderSubmitted);
await m.start();
await m.publish("billing.invoice-issued", { orderId: "o-1" });
```

`Messaging` is unchanged: contract loading and validation, the canonical envelope, correlation and trace headers, retry policy and handler dispatch are the same as on RabbitMQ. Messaging options that configure
the RabbitMQ adapter are refused with a custom transport; set AWS settings on `AwsSnsSqsOptions`.

## Credentials and configuration

Nothing is invented: `AwsSnsSqsOptions` passes `region` and an optional `credentials` (an object or a provider from `@aws-sdk/credential-providers`) to the AWS SDK for JavaScript v3, which resolves everything else
with the standard chain (environment variables, shared config and `AWS_PROFILE`, SSO, ECS/EKS task or pod roles, EC2 instance roles). `serviceUrl` points at an emulator such as LocalStack. The account that owns the
topics is `accountId`, or the caller's (`sts:GetCallerIdentity`, which needs no permission, asked once).

## Mapping

| PolyTransit | AWS |
| --- | --- |
| event contract `orders.order-submitted` | SNS topic `pt-orders_porder-submitted` (prefix `pt-`, up to 256 characters) |
| consuming application `billing` and that contract | SQS queue `pt-billing__orders_porder-submitted` (up to 75 characters) and its parking queue `...__dlq` |
| workers of one application | compete on that application's queue |
| two applications | each has its own queue subscribed to the topic, so each gets its own copy (at-least-once: a copy may repeat, with the same message id) |
| body | the canonical envelope JSON, the SQS message body (SNS raw message delivery) |
| command contract `orders.cancel-order` to endpoint `billing` | SQS queue `pt-billing__orders_pcancel-order__cmd` (up to 75 characters; the .NET name) and its parking queue; no SNS |
| workers of endpoint `billing` | compete on that queue; a command is never fanned out |
| headers (`x-message-id`, `x-correlation-id`, `traceparent`, `x-contract-version`, ...) | **one** message attribute, `polytransit-headers`, a JSON object (AWS allows ten attributes), delivered unchanged |

Names are escaped injectively (`_` → `_u`, `.` → `_p`, `/` → `_s`) because AWS allows only letters, digits, `-` and `_`; the queue name is `<prefix><app>__<contract>` and the double underscore cannot occur
inside an escaped part, so two pairs never share a queue. `namePrefix` (default `pt-`; empty for none) scopes one environment and lets an IAM policy name `arn:aws:sns:*:*:pt-*`. A name that can never be a topic or
queue throws `RangeError` at startup, and a publish of such a contract is *rejected* (`PublishRejectedError`) before anything is sent.

`ttlMs` has no SNS meaning and is ignored (retention is the queue's `messageRetentionSeconds`); `persistent: false` has no meaning either: SQS messages are always durable.

## Provisioning and permissions

| Mode | Behaviour | IAM needs |
| --- | --- | --- |
| `verify-existing` (default) | creates nothing; a consumer fails at start naming a missing queue, parking queue, subscription (or one without raw delivery), and a publisher a missing topic (unless `verifyTopics: false`) | consumers: `sqs:GetQueueUrl`, `sqs:GetQueueAttributes`, `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:ChangeMessageVisibility`, `sqs:SendMessage` (retry copies and parking) on their queues and parking queues, `sns:ListSubscriptionsByTopic`, `sns:GetSubscriptionAttributes`, `sns:GetTopicAttributes`; publishers: `sns:Publish` (and `sns:GetTopicAttributes` unless `verifyTopics` is off) |
| `create-if-missing` | creates the topic, parking queue (retention 14 days), queue (visibility timeout, retention, redrive policy, queue policy for the topic) and a raw-delivery subscription; never alters an existing queue | also `sns:CreateTopic`, `sns:Subscribe`, `sqs:CreateQueue`, `sqs:SetQueueAttributes` |

An ordinary runtime therefore needs **no admin credentials**: provision with infrastructure code (or one `create-if-missing` run with a privileged identity) and run the services in `verify-existing`.
Create the entities like this:

```
SNS topic            pt-orders_porder-submitted
SQS parking queue    pt-billing__orders_porder-submitted__dlq    (retention 14 days)
SQS queue            pt-billing__orders_porder-submitted         RedrivePolicy {deadLetterTargetArn: <parking queue>, maxReceiveCount: 10}
SQS queue policy     Allow Service sns.amazonaws.com sqs:SendMessage on the queue, Condition ArnEquals aws:SourceArn = <topic ARN>
SNS subscription     protocol sqs, endpoint <queue ARN>, attribute RawMessageDelivery=true
```

A queue that already exists with other settings is used as it is (logged), never altered; its policy must allow the topic to send to it. Topics may live in another account (`accountId`, plus the topic policy
described in the .NET guide); queues belong to the consuming application's account, and topic and queue must be in the same region.

## Behaviour

* **Publish outcomes** (the neutral vocabulary of [delivery semantics](delivery-semantics.md), `classifyPublishOutcome`):

  | Situation | Thrown | Outcome |
  | --- | --- | --- |
  | SNS accepted the message | resolves | accepted (not that a queue received it or anyone processed it; a topic with no subscription accepts and drops it) |
  | the topic does not exist | `TransportResourceMissingError` (names the topic) | not sent |
  | the transport is not started or stopped; throttling; no credentials | `TransportUnavailableError` | not sent |
  | not authorized, invalid parameter, KMS refusal | `PublishRejectedError` | rejected |
  | a timeout, a connection failure or a server error | `PublishOutcomeUnknownError` | unknown: the message may exist; retry with the same message id and consumers deduplicate |

* **Receive:** long polling (`waitTimeSeconds`, 20 by default), at most `maxConcurrentCalls` handlers per queue, never fetching more than there are free slots (up to 10 at a time).
* **Visibility:** SQS has no lock renewal, so while a handler runs the transport extends the visibility timeout at half its length, up to `maxVisibilityExtensionSeconds` (30 minutes by default; counted in
  `transport.stats.visibilityExtended`). A handler that outlives it loses the message to another delivery: set it above your longest handler. After a crash a message is redelivered when its visibility timeout
  (default 60 s) ends.
* **Settlement:** `ack`/`discard` delete; `retry` and `defer` send a copy with the new `x-retry-count` and a delivery delay (whole seconds, at most 15 minutes) and delete the original; `invalid` and `fault`
  are written to the parking queue with `polytransit-parked-reason` (`invalid`, `fault`, `unrecognized`), `polytransit-parked-detail` (at most 1024 characters) and the diagnostic headers
  (`x-error-*`, `x-invalid-*`), then deleted: written first, so a crash in between duplicates rather than loses. SQS also moves a message to the parking queue after `maxReceiveCount` receives. A message without
  the headers attribute (raw delivery off, or a foreign writer) is parked as `unrecognized` and never handled. The full failure and recovery behaviour is below.
* **Shutdown:** `stop()` aborts the long poll in progress (a message that response held becomes visible again when its visibility timeout ends; a batch that arrives as the stop begins is released at once), takes no new deliveries, lets in-flight handlers finish within `shutdownTimeoutMs`, then makes their messages visible at once (a handler that is still running is not interrupted, but its late settlement is skipped).
* **Health:** `Messaging.isReady` is false before start, after stop, when a poller has stopped unexpectedly, and for 10 seconds after the last connection problem. A failed receive is retried after a two second pause and never gives up while the transport runs.
* **Differences from .NET:** no OpenTelemetry meters and no parking-queue depth gauge yet (`transport.stats` counts published, failed publishes by outcome, settled by disposition, abandoned, unrecognized, visibility extended);
  `traceparent` propagation is the core's and works as on RabbitMQ. The health window is 10 seconds, not 30.

## Commands (PT-944)

`m.sends("orders.cancel-order:1.0")` then `await m.send("orders.cancel-order", "billing", payload)` calls `sqs:SendMessage` on the queue `<prefix><endpoint>__<contract>__cmd`; the application named `billing` consumes it when it
registers `m.handles(...)`. SNS is never involved, so a command can never be fanned out or published as an event. As in .NET and Python:

* **Queue resolution.** The sender looks the queue up by name (`sqs:GetQueueUrl`), in `commandQueueOwnerAccountId` when the endpoint lives in another account (that queue's policy must allow the sender `sqs:GetQueueUrl` and `sqs:SendMessage`; the option applies to every command this application sends). The URL is cached and dropped when the queue disappears. A failed lookup sent nothing, so it is *not sent*, never *unknown*.
* **Who creates the queue.** The *receiving* application, when it starts its handler: `create-if-missing` creates the queue and its parking queue, `verify-existing` (default) fails startup naming it (`TransportResourceMissingError`). A sender needs only `sqs:GetQueueUrl` and `sqs:SendMessage` and never creates a queue, so a mistyped endpoint is an error, not a new queue.
* **Missing destination.** A send to a queue that does not exist throws `EndpointNotFoundError` (outcome *unroutable*) naming the queue: never dropped, never sent as an event, never created. SQS gives the same answer when an identity may not see a queue, so check the sender's permissions too. Other outcomes are as for events.
* **Accepted is not handled.** `send` resolves once SQS holds the command, whether or not a worker is running; it waits (up to the queue's retention, 4 days by default) for one.
* **At-least-once.** SQS Standard may deliver a command more than once (a publisher retry after an unknown outcome, a lost delete, a visibility timeout shorter than the handler), possibly to different workers, always with the same `x-message-id`. There is no exactly-once processing: make handlers idempotent or use the [inbox](idempotency.md) (tested with the in-memory store).
* **Settlement, visibility, retry, parking and shutdown** are the same as for events; retry and defer copies go back onto the command queue. The inbox consumer key is `<application>.<contract>._command`, as in every SDK. `ttlMs` and `persistent: false` are ignored as for events.

## Reliability: how settlement maps to SQS

The mapping is the .NET one ([reliability](aws-sns-sqs.md#reliability-how-settlement-maps-to-sqs)) and the [Python adapter](aws-sns-sqs-python.md#reliability-how-settlement-maps-to-sqs)'s; this is what the TypeScript adapter does and what `aws-sns-sqs-reliability.test.ts` (and the settlement tests in `aws-sns-sqs.test.ts`) prove. The command queue is created with the same redrive policy and settled by the same code; the redrive and settlement tests of `aws-sns-sqs.test.ts` cover commands, while the visibility-extension, paused-broker and replay tests of the reliability file run on event queues only.

| PolyTransit result | SQS action | Notes |
| --- | --- | --- |
| `ack`, `discard` | `DeleteMessage` | `discard` is dropped on purpose by the handler's decision; nothing is parked |
| `retry` (attempts left) | `SendMessage` of a copy to the same queue with `DelaySeconds`, then delete the original | `x-retry-count`, `x-retry-reason`, `x-retry-timestamp` (UTC) are set; `x-message-id` is unchanged (the SQS message id is always new); delay in whole seconds, at most 900 |
| `defer` | the same copy, `x-retry-count` **not** advanced | no attempt is spent; at least one second of delay |
| `fault`, `invalid` | `SendMessage` to the parking queue with `polytransit-parked-reason`, then delete | the headers carry `x-error-*` / `x-invalid-*`; written first, so a crash in between duplicates rather than loses |
| the handler's exception escapes the pipeline, the connection is lost, settling fails | `ChangeMessageVisibility(0)` after a 1 second pause | SQS delivers it again; after `maxReceiveCount` receives it redrives the message to the parking queue **without** a reason attribute |
| shutdown timeout elapsed | `ChangeMessageVisibility(0)` | another worker gets it immediately; the interrupted handler's late settlement is skipped |

* **Two counters, no conflict.** `x-retry-count` governs handler failures: each retry is a new copy, so SQS's receive count restarts. `maxReceiveCount` governs infrastructure failures, ending in the parking queue, never in silent loss (tested: three abandoned receives, then the parked message with its original `x-message-id`).
* **Visibility expiry.** SQS has no lock renewal: the transport extends the visibility at half its length while the handler runs, up to `maxVisibilityExtensionSeconds` (a 13 second handler on a 5 second visibility is delivered once, tested). A handler that outlives it, or whose extension keeps failing, loses the message: SQS delivers it again **with the same message id** while the first handler is still running (tested). The first handler's later delete may then succeed or find the receipt handle stale; both are at-least-once. Use the [inbox](idempotency.md): a handler must tolerate being run twice.
* **Settlement ambiguity.** A delete that fails after the handler succeeded leaves the message to be delivered again, and a retry copy followed by a failed delete delivers twice. SQS Standard may also deliver a message twice on its own. All of these are at-least-once with the same message id, never loss.
* **Duplicates.** A message published twice under one id (a publisher retry after an unknown outcome) is delivered twice with that id; the inbox runs the handler once (tested for events and commands).
* **Replay identity.** Replay a parked message with the recipe in the [.NET guide](aws-sns-sqs.md#operating-it): the parked body and `x-message-id`, minus `x-retry-*`, `x-error-*` and `x-invalid-*`, with `x-replay-count` incremented, sent to the failing application's *queue* (not the topic, which would fan out). Tested: the replay reaches only that application, with the original canonical id and a full set of attempts. The recipe is now a library, `AwsFailedMessageAdmin` ([below](#failed-messages-inspect-count-replay)); `polytransit-admin` does not read SQS.
* **Transient connection failure and unknown outcomes.** Every AWS request attempt is bounded by `operationTimeoutMs` (the SDK is configured to throw on a request timeout; its default is only a warning). The SDK retries a timed-out attempt, so a call is bounded by `(maxRetries + 1) × operationTimeoutMs` (about two minutes by default), and a retried `Publish` whose first attempt actually landed can put a second wire message on the topic with the same `x-message-id`; set `maxRetries: 0` for a strict single attempt (the outbox retries with the same id anyway). A paused broker makes a publish *unknown* and `isReady` false; the SDK reconnects by itself, the pollers retry every two seconds, and the same publish then succeeds (tested). A row whose outcome was unknown stays pending in the outbox, and its retry reuses the message id.
* **Counters.** `transport.stats` (`TransportStats`): `published`, `publishFailed` by neutral outcome, `settled` by disposition, `abandoned`, `unrecognized`, `visibilityExtended`. The .NET adapter's OpenTelemetry meter and parking-depth gauge have no TypeScript counterpart; export the counters yourself, and watch the parking queue's `ApproximateNumberOfMessages` with CloudWatch.
* **Unsupported, explicitly.** Native scheduling and FIFO queues throw `UnsupportedTransportCapabilityError`; retry delays use `DelaySeconds` on a copy, not a scheduler.

### Request/response

`requests`, `responds` and `request` work as on RabbitMQ ([request-response.md](request-response.md)), with the design and wire of [request-response-cloud-design.md](request-response-cloud-design.md) and the .NET adapter ([Request/response](aws-sns-sqs.md#requestresponse)): a request is a command to `<prefix><endpoint>__<contract>__cmd`; replies need **one short-lived queue per process**, `<prefix><application>__reply__<32 hex>`, created by the process's first request (even under `verify-existing`: the single exception to "an existing queue is never created"), read with long polling only while a request is pending, and deleted at a graceful stop. A start sweeps the same application's reply queues idle for 15 minutes; a live process touches its queue every 5 minutes.

* **Rights.** A requesting application needs `sqs:CreateQueue`, `sqs:TagQueue`, `sqs:DeleteQueue`, `sqs:ListQueues`, `sqs:GetQueueAttributes`, `sqs:SetQueueAttributes`, `sqs:ReceiveMessage` and `sqs:DeleteMessage` on `<prefix><application>__reply__*`; a responder needs `sqs:GetQueueUrl` and `sqs:SendMessage` on the requesters' reply queues. A denied `CreateQueue` throws `TransportResourceMissingError` naming it.
* **A reply to a caller that is gone** is dropped and logged. A request cancelled early keeps the process polling until its deadline; one that never left is forgotten at once. A request that expired in the queue is skipped by the responder (SQS has no per-message time to live).
* **Length.** The reply queue name adds 41 characters (`__reply__` and 32 hex) to the prefix and application, within SQS's 80: a long application name fails at `requests(...)` naming the limit.
* **Tests.** `typescript/test/aws-sns-sqs.test.ts` on LocalStack: round trip, rejection, many outstanding, lifecycle of the queue (created lazily, tagged, deleted at stop), a sibling start that never takes a live queue, a queue deleted behind the process's back, a stopped caller, timeout with a late reply, and a requester and a responder written the way the .NET transport writes its messages (raw wire, not the .NET assembly). No real-account run yet (#295).

### Outbox

The [TypeScript outbox](outbox-typescript.md) dispatches events and commands through this transport like any other (it creates the event route on demand and calls `publish` with the stored bytes and id). Tested against LocalStack and PostgreSQL: a row is delivered with its stored message id; an unknown outcome leaves the row pending and the retry reuses the id; a dispatcher that dies after SNS accepted a row (before recording "sent") publishes it again after its lease expires, with the same id, so the consumer sees it twice and the inbox once, and the row is never lost; a missing topic is *not sent* but is charged against `maxAttempts` (a configuration problem), unlike an unreachable broker, and exhausts the row's attempts. The .NET standalone outbox dispatcher writes the same messages (the same wire format) to the same topics and queues; a live run of the .NET dispatcher against a TypeScript consumer is not part of CI.

## Configuration reference (`AwsSnsSqsOptions`)

| Option | Default | Meaning |
| --- | --- | --- |
| `region` | `us-east-1` | AWS region (topic and queues must share it) |
| `serviceUrl` | none | an emulator endpoint (LocalStack) |
| `credentials` | the default AWS chain | explicit credentials or a provider |
| `accountId` | the caller's | account that owns the topics |
| `commandQueueOwnerAccountId` | the caller's | account that owns the command queues this application sends to |
| `namePrefix` | `pt-` | prefix of every topic and queue |
| `provisioningMode` | `verify-existing` | or `create-if-missing` |
| `verifyTopics` | `true` | a publisher checks its topic at start (`verify-existing`) |
| `maxConcurrentCalls` | 1 | handlers per queue at once |
| `waitTimeSeconds` | 20 | long-poll length (0-20) |
| `visibilityTimeoutSeconds` | 60 | invisibility after a receive; also the queue default when created |
| `maxVisibilityExtensionSeconds` | 1800 | longest a running handler's message is kept |
| `maxReceiveCount` | 10 | receives before SQS parks a message (queues this transport creates) |
| `messageRetentionSeconds` | 4 days | SQS retention (queues this transport creates) |
| `operationTimeoutMs` | 30000 | one AWS call; past it a publish's outcome is unknown |
| `maxRetries` | 3 | retries inside the SDK |

Invalid settings throw `RangeError` when the transport is constructed, before any connection.

## Registry notifications

`new Messaging({ ..., refreshOnNotification: true })` or `m.onContractPublished(handler)` works on this transport: the process listens on its own queue `<prefix><application>__contracts__<16 hex>`, subscribed with raw delivery to the SNS topic `pt-polytransit_pcontracts` that a registry with `Notifications:Transport=awssnssqs` publishes to (design `docs/contract-notifications-cloud-design.md`, wire `docs/aws-sns-sqs.md`). The queue is created even under `verify-existing` (needs `sqs:CreateQueue`, `SetQueueAttributes`, `TagQueue`, `GetQueueAttributes`, `DeleteQueue`, `ListQueues` on `<prefix><application>__contracts__*` and `sns:Subscribe`, `Unsubscribe`, `ListSubscriptionsByTopic` on the topic), kept alive every 5 minutes, deleted with its subscription at a graceful stop, recreated if a sibling swept it, and abandoned ones of this application are removed at the next start. `notificationQueue: "name"` listens on an existing, already subscribed queue instead and creates nothing. The topic is never created: a missing one fails startup naming it. Notifications are hints; the runtime reconciles with the registry after the listener starts and after a receive problem (at most once a minute). Tested on LocalStack (`typescript/test/aws-sns-sqs-notifications.test.ts`), which does not enforce IAM; not run on a real account.

## Tests

`typescript/test/aws-sns-sqs.test.ts`: unit tests (names, options, outcome mapping, headers) need no broker; the rest run against **LocalStack 4.4** (`docker run -p 4566:4566 -e SERVICES=sns,sqs,sts localstack/localstack:4.4`,
`POLYTRANSIT_AWS_ENDPOINT_URL=http://localhost:4566`): fan-out to independent applications, work sharing, the wire format both ways (a message written the way the .NET transport writes one is consumed),
a command to one of several workers (never fanned out, never another endpoint's), the .NET command wire shape, a missing endpoint, a missing command queue at startup, a duplicate command with the inbox, retry then parking on the command queue, validation and parking, `verify-existing` against provisioned and missing resources, the `create-if-missing` topology, retry then fault, every disposition, a stop mid-handler, and visibility extension. `typescript/test/aws-sns-sqs-reliability.test.ts` adds the failure and recovery tests (the paused-broker ones need `POLYTRANSIT_AWS_PAUSE_CMD` / `POLYTRANSIT_AWS_UNPAUSE_CMD`, for example `docker pause localstack`, the outbox ones `POLYTRANSIT_POSTGRES_URL`). CI job
`typescript-aws-sns-sqs`. The real-AWS test runs only with `POLYTRANSIT_AWS_REAL=1` and the default credential chain in a disposable account ([live cloud](live-cloud.md)); a real-account run passed on 2026-12-16 ([run](https://github.com/tomlazelle/PolyTransitProject/actions/runs/49904207601)) for events and commands, recorded in the feature matrix.

## Failed messages: inspect, count, replay

`AwsFailedMessageAdmin` (exported from `polytransit/aws-sns-sqs`, same optional peers) is the TypeScript counterpart of the .NET class of that name ([aws-sns-sqs.md](aws-sns-sqs.md)) and the Python one, with the same record, limits, audit lines and refusals ([design](failed-messages-design.md)).

```ts
import { AwsFailedMessageAdmin } from "polytransit/aws-sns-sqs";

const admin = new AwsFailedMessageAdmin({ region: "eu-west-1" }, console.log);
const records = await admin.inspectEvents("orders.placed", "billing", { limit: 20 });   // parked messages as FailedMessageRecord[]; payload hidden unless showPayload: true
const count = await admin.countEvents("orders.placed", "billing");                      // approximate: exact false, method "sqs-approximate"
const report = await admin.replayEvents("orders.placed", "billing", { limit: 5, dryRun: true });
await admin.replayCommands("billing", "orders.charge", { messageIds: ["..."], minIntervalMs: 500 });
const undelivered = await admin.inspectSubscriptionFailures("orders.placed", "billing"); // SNS could not deliver: the <queue>__sdl queue the .NET adapter can create
admin.close();
```

* **SQS has no peek.** Inspect (and a dry run) *receives* the parked messages with a 30 second hold and gives them back at once, so each look raises SQS's `ApproximateReceiveCount`; that number is a diagnostic in the record, never `attempts`. A crash mid-call loses nothing (the hold ends). A list taken while another operator holds messages in flight can be shorter than the count.
* **Replay goes to the source queue, never the topic** (a topic would fan the message out to every application), with only the `polytransit-headers` attribute: identity and trace headers stay (and every other header keeps its key as written), `x-retry-*`, `x-error-*`, `x-invalid-*` go, `x-replay-*` are added. The parked copy is deleted only after the send succeeded; a failure after some messages were replayed is a `ReplayReport.failure` listing who got through. `{ messageIds, limit = 10, dryRun, minIntervalMs }`.
* **Not PolyTransit messages stay put.** A parked message with no readable `polytransit-headers` or no `x-message-id` (reason `unrecognized`) is left in the parking queue and listed in `ReplayReport.unreplayable`. A message that fails again and is parked *during* the run is not replayed in the same run.
* **Retention.** SQS keeps parked messages 4 days by default (14 at most): replay or alert before they expire.
* **Subscription failures.** `inspectSubscriptionFailures` and `countSubscriptionFailures` read `<queue>__sdl`, stage `publish-to-subscription`, reason and description absent on a real SNS (it sends no `ERROR_CODE`/`ERROR_MESSAGE`; the adapter reads them when present). This transport never creates that queue (the .NET `SubscriptionDeadLetterQueue` option does, or infrastructure code); without it the call throws `TransportResourceMissingError` saying so. Replay is not offered for these.
* **Rights.** `sqs:GetQueueUrl`, `sqs:ReceiveMessage`, `sqs:ChangeMessageVisibility` (inspect); `sqs:GetQueueAttributes` (count); plus `sqs:DeleteMessage` on the parking queue and `sqs:SendMessage` on the source queue (replay). A denied action throws `UnsupportedTransportCapabilityError` naming it; bad or expired credentials surface as themselves.
* **Tests.** `typescript/test/aws-sns-sqs-admin.test.ts`: fake-client tests of a refused permission, a send failing midway and a delete failing after the copy was accepted, and LocalStack tests of a real failing consumer inspected, counted and replayed (dry run, by id, two operators, a foreign message left parked, a deleted source queue).

## Limitations

* Events, commands, requests and registry notifications; native scheduling and FIFO are not supported. No command-line failed-message tool (the library is [below](#failed-messages-inspect-count-replay)), no OpenTelemetry meters, no real-cloud run of the reliability tests, and the .NET standalone outbox dispatcher is not run against the TypeScript adapter in CI.
* LocalStack is an emulator: IAM is not enforced there, so the permission lists above are documented, not exercised.
* No .NET process is run against the TypeScript adapter here; the wire format is tested in both directions at the message level (a raw SQS read and a message written as .NET writes it).

The replay loop guard compares each message's `SentTimestamp` with the start of the run on the local clock: keep the clock of the machine running the replay in sync (NTP), or a skewed clock can make a freshly replayed copy look old and be replayed again.
