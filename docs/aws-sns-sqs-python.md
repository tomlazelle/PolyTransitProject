# AWS SNS/SQS transport (Python)

Contract-governed **events** over AWS SNS topics fanned out to SQS **Standard** queues, and point-to-point **commands** over SQS queues, for the Python SDK (PT-940, PT-941, PT-942). It uses the same topic and queue names, message attributes and
settlement behaviour as the .NET adapter ([AWS SNS/SQS (.NET)](aws-sns-sqs.md), ADR 017), so a Python producer and a .NET consumer (or the reverse, or two
Python services) exchange real SNS/SQS messages. **FIFO and native scheduling are not supported** here and fail explicitly
(`UnsupportedTransportCapabilityError`); the transport's settlement, failure and recovery behaviour and the Python outbox through it are described under [Reliability](#reliability-how-settlement-maps-to-sqs).

The adapter is separately optional: `pip install --pre "polytransit[aws]"` (adds `aioboto3`). `import polytransit` never loads the AWS SDK, so a RabbitMQ-only application is unaffected;
`import polytransit.aws_sns_sqs` without the extra raises an `ImportError` that names it.

```python
from polytransit import Messaging
from polytransit.aws_sns_sqs import AwsSnsSqsOptions, AwsSnsSqsTransport

transport = AwsSnsSqsTransport("billing", AwsSnsSqsOptions(region="eu-west-1"))   # credentials: the usual AWS chain (environment, profile, role)
m = Messaging("billing", transport=transport, registry_url="https://registry.example.com")
m.publishes("billing.invoice-issued:1.0")
m.consumes("orders.order-submitted:1.0", on_order_submitted)
async with m:
    await m.publish("billing.invoice-issued", {"orderId": "o-1"})
```

`Messaging` is unchanged: contract loading and validation, the canonical envelope, correlation and trace headers, retry policy and handler dispatch are the same as on RabbitMQ.
Messaging options that configure the RabbitMQ adapter (`prefetch`, `queue_type`, ...) are refused with a custom transport; set AWS settings on `AwsSnsSqsOptions`.

## Credentials and configuration

Nothing is invented: `AwsSnsSqsOptions` passes `region`, and optionally `profile`, `access_key_id` / `secret_access_key` / `session_token`, to `aioboto3`, which resolves everything else with the standard
AWS chain (environment variables, shared config and SSO profiles, ECS/EKS task or pod roles, EC2 instance roles). `service_url` points at an emulator such as LocalStack. The account that owns the topics is
`account_id`, or the caller's (`sts:GetCallerIdentity`, which needs no permission, asked once).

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
inside an escaped part, so two pairs never share a queue. `name_prefix` (default `pt-`; empty for none) scopes one environment and lets an IAM policy name `arn:aws:sns:*:*:pt-*`. A name that can never be a topic or queue
raises `ValueError` at startup, and a publish of such a contract is *rejected* (`PublishRejectedError`) before anything is sent.

`ttl_seconds` has no SNS meaning and is ignored (retention is the queue's `message_retention`); `persistent=False` has no meaning either: SQS messages are always durable.

## Commands (PT-941)

`m.sends("orders.cancel-order:1.0")` then `await m.send("orders.cancel-order", "billing", payload)` calls `sqs:SendMessage` on the queue `<prefix><endpoint>__<contract>__cmd`; the application named `billing` consumes it when it
registers `m.handles(...)`. SNS is never involved, so a command can never be fanned out or published as an event. As in .NET:

* **Queue resolution.** The sender looks the queue up by name (`sqs:GetQueueUrl`), in `command_queue_owner_account_id` when the endpoint lives in another account (that queue's policy must allow the sender `sqs:GetQueueUrl` and `sqs:SendMessage`; the option applies to every command this application sends). The URL is cached and dropped when the queue disappears.
* **Who creates the queue.** The *receiving* application, when it starts its handler: `CREATE_IF_MISSING` creates the queue and its parking queue, `VERIFY_EXISTING` (default) fails startup naming it (`TransportResourceMissingError`). A sender needs only `sqs:GetQueueUrl` and `sqs:SendMessage` and never creates a queue, so a mistyped endpoint is an error, not a new queue.
* **Missing destination.** A send to a queue that does not exist raises `EndpointNotFoundError` (outcome *unroutable*) naming the queue: never dropped, never sent as an event, never created. SQS gives the same answer when an identity may not see a queue, so check the sender's permissions too. Other outcomes are as for events.
* **Accepted is not handled.** `send` returns once SQS holds the command, whether or not a worker is running; it waits (up to the queue's retention, 4 days by default) for one.
* **At-least-once.** SQS Standard may deliver a command more than once (a publisher retry after an unknown outcome, a lost delete, a visibility timeout shorter than the handler), possibly to different workers, always with the same `x-message-id`. There is no exactly-once processing: make handlers idempotent or use the [inbox](idempotency.md) (tested with the in-memory store).
* **Settlement, visibility, retry, parking and shutdown** are the same as for events; retry and defer copies go back onto the command queue. The inbox consumer key is `<application>.<contract>._command`, as in every SDK. `ttl_seconds` and `persistent=False` are ignored as for events.

## Provisioning and permissions

| Mode | Behaviour | IAM needs |
| --- | --- | --- |
| `VERIFY_EXISTING` (default) | creates nothing; a consumer fails at start naming a missing queue, parking queue, subscription (or one without raw delivery), and a publisher a missing topic (unless `verify_topics=False`) | consumers: `sqs:GetQueueUrl`, `sqs:GetQueueAttributes`, `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:ChangeMessageVisibility`, `sqs:SendMessage` (retry copies and parking) on their queues and parking queues, `sns:ListSubscriptionsByTopic`, `sns:GetSubscriptionAttributes`, `sns:GetTopicAttributes`; publishers: `sns:Publish` (and `sns:GetTopicAttributes` unless `verify_topics` is off) |
| `CREATE_IF_MISSING` | creates the topic, parking queue (retention 14 days), queue (visibility timeout, retention, redrive policy, queue policy for the topic) and a raw-delivery subscription; never alters an existing queue | also `sns:CreateTopic`, `sns:Subscribe`, `sqs:CreateQueue`, `sqs:SetQueueAttributes` |

An ordinary runtime therefore needs **no admin credentials**: provision with infrastructure code (or one `CREATE_IF_MISSING` run with a privileged identity) and run the services in `VERIFY_EXISTING`.
Create the entities like this:

```
SNS topic            pt-orders_porder-submitted
SQS parking queue    pt-billing__orders_porder-submitted__dlq    (retention 14 days)
SQS queue            pt-billing__orders_porder-submitted         RedrivePolicy {deadLetterTargetArn: <parking queue>, maxReceiveCount: 10}
SQS queue policy     Allow Service sns.amazonaws.com sqs:SendMessage on the queue, Condition ArnEquals aws:SourceArn = <topic ARN>
SNS subscription     protocol sqs, endpoint <queue ARN>, attribute RawMessageDelivery=true
```

A queue that already exists with other settings is used as it is (logged), never altered; its policy must allow the topic to send to it. Topics may live in another account (`account_id`, plus the topic policy
described in the .NET guide); queues belong to the consuming application's account, and topic and queue must be in the same region.

## Behaviour

* **Publish outcomes** (the neutral vocabulary of [delivery semantics](delivery-semantics.md), `classify_publish_outcome`):

  | Situation | Raised | Outcome |
  | --- | --- | --- |
  | SNS accepted the message | returns | accepted (not that a queue received it or anyone processed it; a topic with no subscription accepts and drops it) |
  | the topic does not exist | `TransportResourceMissingError` (names the topic) | not sent |
  | the transport is not started or stopped; throttling | `TransportUnavailableError` | not sent |
  | not authorized, invalid parameter, KMS refusal | `PublishRejectedError` | rejected |
  | a timeout, a connection failure or a server error | `PublishOutcomeUnknownError` | unknown: the message may exist; retry with the same message id and consumers deduplicate |

* **Receive:** long polling (`wait_time_seconds`, 20 by default), at most `max_concurrent_calls` handlers per queue, never fetching more than there are free slots (up to 10 at a time).
* **Visibility:** SQS has no lock renewal, so while a handler runs the transport extends the visibility timeout at half its length, up to `max_visibility_extension` (30 minutes by default; counted in
  `transport.stats.visibility_extended`). A handler that outlives it loses the message to another delivery: set it above your longest handler. After a crash a message is redelivered when its visibility timeout
  (default 60 s) ends.
* **Settlement:** `Ack`/`Discard` delete; `Retry` and `Defer` send a copy with the new `x-retry-count` and a delivery delay (whole seconds, at most 15 minutes) and delete the original; `Invalid` and `Fault`
  are written to the parking queue with `polytransit-parked-reason` (`invalid`, `fault`, `unrecognized`), `polytransit-parked-detail` (at most 1024 characters) and the diagnostic headers
  (`x-error-*`, `x-invalid-*`), then deleted: written first, so a crash in between duplicates rather than loses. SQS also moves a message to the parking queue after `max_receive_count` receives. A message without
  the headers attribute (raw delivery off, or a foreign writer) is parked as `unrecognized` and never handled.
* **Shutdown:** `stop()` takes no new deliveries, lets in-flight handlers finish within `Messaging(shutdown_timeout=...)`, then cancels them and makes their messages visible at once.
* **Health:** `Messaging.is_ready` is false before start, after stop, when a poller has died, and for 10 seconds after the last connection problem. A failed receive is retried after a two second pause and never gives up while the transport runs.
* **Differences from .NET:** no OpenTelemetry meters and no parking-queue depth gauge yet (`transport.stats` counts published, failed publishes by outcome, settled by disposition, abandoned, unrecognized, visibility extended);
  `traceparent` propagation is the core's and works as on RabbitMQ. The health window is 10 seconds, not 30.

## Reliability: how settlement maps to SQS

The mapping is the .NET one ([reliability](aws-sns-sqs.md#reliability-how-settlement-maps-to-sqs)); this is what the Python adapter does and what its tests (`test_aws_sns_sqs_reliability.py`, and the settlement tests in `test_aws_sns_sqs.py`) prove.

| PolyTransit result | SQS action | Notes |
| --- | --- | --- |
| `Ack`, `Discard` | `DeleteMessage` | `Discard` is dropped on purpose by the handler's decision; nothing is parked |
| `Retry` (attempts left) | `SendMessage` of a copy to the same queue with `DelaySeconds`, then delete the original | `x-retry-count`, `x-retry-reason`, `x-retry-timestamp` (UTC) are set; `x-message-id` is unchanged (the SQS message id is always new); delay in whole seconds, at most 900 |
| `Defer` | the same copy, `x-retry-count` **not** advanced | no attempt is spent; at least one second of delay |
| `Fault`, `Invalid` | `SendMessage` to the parking queue with `polytransit-parked-reason`, then delete | the headers carry `x-error-*` / `x-invalid-*`; written first, so a crash in between duplicates rather than loses |
| the handler's exception escapes the pipeline, the connection is lost, settling fails | `ChangeMessageVisibility(0)` after a 1 second pause | SQS delivers it again; after `max_receive_count` receives it redrives the message to the parking queue **without** a reason attribute |
| shutdown timeout elapsed | `ChangeMessageVisibility(0)` | another worker gets it immediately |

* **Two counters, no conflict.** `x-retry-count` governs handler failures: each retry is a new copy, so SQS's receive count restarts. `max_receive_count` governs infrastructure failures, ending in the parking queue, never in silent loss (tested: three abandoned receives, then the parked message with its original `x-message-id`).
* **Visibility expiry.** SQS has no lock renewal: the transport extends the visibility at half its length while the handler runs, up to `max_visibility_extension` (a 13 second handler on a 5 second visibility is delivered once, tested). A handler that outlives it, or whose extension keeps failing, loses the message: SQS delivers it again **with the same message id** while the first handler is still running (tested). The first handler's later delete may then succeed or find the receipt handle stale; both are at-least-once. Use the [inbox](idempotency.md): a handler must tolerate being run twice.
* **Settlement ambiguity.** A delete that fails after the handler succeeded leaves the message to be delivered again, and a retry copy followed by a failed delete delivers twice. SQS Standard may also deliver a message twice on its own. All of these are at-least-once with the same message id, never loss.
* **Duplicates.** A message published twice under one id (a publisher retry after an unknown outcome) is delivered twice with that id; the inbox runs the handler once (tested for events and commands).
* **Replay identity.** Replay a parked message with the recipe in the [.NET guide](aws-sns-sqs.md#operating-it): the parked body and `x-message-id`, minus `x-retry-*`, `x-error-*` and `x-invalid-*`, with `x-replay-count` incremented, sent to the failing application's *queue* (not the topic, which would fan out). Tested: the replay reaches only that application, with the original canonical id and a full set of attempts. The recipe is now a library, `AwsFailedMessageAdmin` ([below](#failed-messages-inspect-count-replay)); the RabbitMQ `polytransit-admin` does not read SQS.
* **Transient connection failure and unknown outcomes.** A paused broker makes a publish *unknown* and `is_ready` false; the SDK reconnects by itself, the pollers retry every two seconds, and the same publish then succeeds (tested). A row whose outcome was unknown stays pending in the outbox, and its retry reuses the message id.
* **Counters.** `transport.stats` (`TransportStats`): `published`, `publish_failed` by neutral outcome, `settled` by disposition, `abandoned`, `unrecognized`, `visibility_extended`. The .NET adapter's OpenTelemetry meter and parking-depth gauge have no Python counterpart; export the counters yourself, and watch the parking queue's `ApproximateNumberOfMessages` with CloudWatch.
* **Unsupported, explicitly.** Native scheduling and FIFO queues raise `UnsupportedTransportCapabilityError`; retry delays use `DelaySeconds` on a copy, not a scheduler.

### Request/response

`requests`, `responds` and `request` work as on RabbitMQ ([request-response.md](request-response.md)), with the design and wire of [request-response-cloud-design.md](request-response-cloud-design.md) and the .NET adapter ([Request/response](aws-sns-sqs.md#requestresponse)): a request is a command to `<prefix><endpoint>__<contract>__cmd`; replies need **one short-lived queue per process**, `<prefix><application>__reply__<32 hex>`, created by the process's first request (even under `VERIFY_EXISTING`: the single exception to "an existing queue is never created"), read with long polling only while a request is pending, and deleted at a graceful stop. A start sweeps the same application's reply queues idle for 15 minutes; a live process touches its queue every 5 minutes.

* **Rights.** A requesting application needs `sqs:CreateQueue`, `sqs:TagQueue`, `sqs:DeleteQueue`, `sqs:ListQueues`, `sqs:GetQueueAttributes`, `sqs:SetQueueAttributes`, `sqs:ReceiveMessage` and `sqs:DeleteMessage` on `<prefix><application>__reply__*`; a responder needs `sqs:GetQueueUrl` and `sqs:SendMessage` on the requesters' reply queues. A denied `CreateQueue` raises `TransportResourceMissingError` naming it.
* **A reply to a caller that is gone** is dropped and logged at debug level. A request cancelled early keeps the process polling until its deadline; one that never left is forgotten at once. A request that expired in the queue is skipped by the responder (SQS has no per-message time to live).
* **Length.** The reply queue name adds 41 characters (`__reply__` and 32 hex) to the prefix and application, within SQS's 80: a long application name fails at `requests(...)` naming the limit.
* **Tests.** `python/tests/test_aws_sns_sqs.py` on LocalStack: round trip, rejection, many outstanding, lifecycle of the queue (created lazily, tagged, deleted at stop), a sibling start that never takes a live queue, a queue deleted behind the process's back, a stopped caller, timeout with a late reply, and a requester and a responder written the way the .NET transport writes its messages (raw wire, not the .NET assembly). No real-account run yet (#295).

### Outbox

The [Python outbox](outbox-python.md) dispatches events and commands through this transport like any other (it creates the event route on demand and calls `publish` with the stored bytes and id). Tested against LocalStack and PostgreSQL: a row is delivered with its stored message id; an unknown outcome leaves the row pending and the retry reuses the id; a dispatcher that dies after SNS accepted a row (before recording "sent") publishes it again after its lease expires, with the same id, so the consumer sees it twice and the inbox once, and the row is never lost. A missing topic is *not sent* but is charged against `max_attempts` (a configuration problem), unlike an unreachable broker. The .NET standalone outbox dispatcher writes the same messages (the same wire format) to the same topics and queues; a live run of the .NET dispatcher against a Python consumer is not part of CI, and no Python-side claim is made beyond the wire format being tested in both directions.

## Configuration reference (`AwsSnsSqsOptions`)

| Option | Default | Meaning |
| --- | --- | --- |
| `region` | `us-east-1` | AWS region (topic and queues must share it) |
| `service_url` | none | an emulator endpoint (LocalStack) |
| `access_key_id`, `secret_access_key`, `session_token`, `profile` | none | explicit credentials; unset: the default AWS chain |
| `account_id` | the caller's | account that owns the topics |
| `command_queue_owner_account_id` | the caller's | account that owns the command queues this application sends to |
| `name_prefix` | `pt-` | prefix of every topic and queue |
| `provisioning_mode` | `VERIFY_EXISTING` | or `CREATE_IF_MISSING` |
| `verify_topics` | `True` | a publisher checks its topic at start (`VERIFY_EXISTING`) |
| `max_concurrent_calls` | 1 | handlers per queue at once |
| `wait_time_seconds` | 20 | long-poll length (0-20) |
| `visibility_timeout` | 60 s | invisibility after a receive; also the queue default when created |
| `max_visibility_extension` | 30 min | longest a running handler's message is kept |
| `max_receive_count` | 10 | receives before SQS parks a message (queues this transport creates) |
| `message_retention` | 4 days | SQS retention (queues this transport creates) |
| `operation_timeout` | 30 s | one AWS call; past it a publish's outcome is unknown |
| `max_retries` | 3 | retries inside the SDK |

## Tests

`python/tests/test_aws_sns_sqs.py`: unit tests (names, options, outcome mapping, headers) need no broker; the rest run against **LocalStack 4.4** (`docker run -p 4566:4566 -e SERVICES=sns,sqs,sts localstack/localstack:4.4`,
`POLYTRANSIT_AWS_ENDPOINT_URL=http://localhost:4566`): fan-out to independent applications, work sharing, the wire format both ways (a message written the way the .NET transport writes one is consumed),
a command to one of several workers, never fanned out, a missing endpoint, a missing command queue at startup, a duplicate command with the inbox, validation and parking, `VERIFY_EXISTING` against provisioned and missing resources, the `CREATE_IF_MISSING` topology, retry then fault, a stop mid-handler, and visibility extension. `python/tests/test_aws_sns_sqs_reliability.py` adds the failure and recovery tests (the paused-broker ones need `POLYTRANSIT_AWS_PAUSE_CMD` / `POLYTRANSIT_AWS_UNPAUSE_CMD`, the outbox ones `POLYTRANSIT_POSTGRES_URL`). CI job `python-aws-sns-sqs`.
`test_real_aws_*` run only with `POLYTRANSIT_AWS_REAL=1` and the default credential chain in a disposable account ([live cloud](live-cloud.md)); a real-account run passed on 2026-12-16 ([run](https://github.com/tomlazelle/PolyTransitProject/actions/runs/49904207601)) for events and commands, recorded in the feature matrix.

## Failed messages: inspect, count, replay

`polytransit.aws_sns_sqs_admin` (same `aws` extra) is the Python counterpart of the .NET `AwsFailedMessageAdmin` ([aws-sns-sqs.md](aws-sns-sqs.md)), with the same record, limits, audit lines and refusals ([design](failed-messages-design.md)).

```python
from polytransit.aws_sns_sqs import AwsSnsSqsOptions
from polytransit.aws_sns_sqs_admin import AwsFailedMessageAdmin, ReplayOptions

async with AwsFailedMessageAdmin(AwsSnsSqsOptions(region="eu-west-1"), audit=print) as admin:
    records = await admin.inspect_events("orders.placed", "billing", limit=20)      # parked messages as FailedMessageRecord; payload hidden unless show_payload=True
    count = await admin.count_events("orders.placed", "billing")                    # approximate: exact=False, method "sqs-approximate"
    report = await admin.replay_events("orders.placed", "billing", ReplayOptions(limit=5, dry_run=True))
    await admin.replay_commands("billing", "orders.charge", ReplayOptions(message_ids=["..."], min_interval=0.5))
    sdl = await admin.inspect_subscription_failures("orders.placed", "billing")      # SNS could not deliver: the <queue>__sdl queue the .NET adapter can create
```

* **SQS has no peek.** Inspect (and a dry run) *receives* the parked messages with a 30 second hold and gives them back at once, so each look raises SQS's `ApproximateReceiveCount`; that number is a diagnostic in the record, never `attempts`. A crash mid-call loses nothing (the hold ends). A list taken while another operator holds messages in flight can be shorter than the count.
* **Replay goes to the source queue, never the topic** (a topic would fan the message out to every application), with only the `polytransit-headers` attribute: the identity and trace headers stay, `x-retry-*`, `x-error-*`, `x-invalid-*` go, `x-replay-*` are added. The parked copy is deleted only after the send succeeded; a failure after some messages were replayed is a `ReplayReport.failure` listing who got through. `ReplayOptions(message_ids=..., limit=10, dry_run=False, min_interval=0.0)`.
* **Not PolyTransit messages stay put.** A parked message with no readable `polytransit-headers` or no `x-message-id` (reason `unrecognized`) is left in the parking queue and listed in `ReplayReport.unreplayable`: replaying it would only park it again. A message that fails again and is parked *during* the run is not replayed in the same run.
* **Retention.** SQS keeps parked messages 4 days by default (14 at most): replay or alert before they expire.
* **Subscription failures.** `inspect_subscription_failures` and `count_subscription_failures` read `<queue>__sdl`, stage `publish-to-subscription`, reason and description absent on a real SNS (it sends no `ERROR_CODE`/`ERROR_MESSAGE`; the adapter reads them when present). The Python transport never creates that queue (the .NET `SubscriptionDeadLetterQueue` option does, or infrastructure code); without it the call raises `TransportResourceMissingError` saying so. Replay is not offered for these: fix the cause, then let the producer publish again.
* **Rights.** `sqs:GetQueueUrl`, `sqs:ReceiveMessage`, `sqs:ChangeMessageVisibility` (inspect); `sqs:GetQueueAttributes` (count); plus `sqs:DeleteMessage` on the parking queue and `sqs:SendMessage` on the source queue (replay). A denied action raises `UnsupportedTransportCapabilityError` naming it; bad or expired credentials surface as themselves.
* **Tests.** `python/tests/test_aws_sns_sqs_admin.py`: fake-client tests of a refused permission, a send failing midway and a delete failing after the copy was accepted, and LocalStack tests of a real failing consumer inspected, counted and replayed (dry run, by id, two operators, a foreign message left parked, a deleted source queue).

## Limitations

* Native scheduling and FIFO are not supported. No command-line tool for failed messages and no purge (the library is [below](#failed-messages-inspect-count-replay)); no OpenTelemetry meters.
* LocalStack is an emulator: IAM is not enforced there, so the permission lists above are documented, not exercised.
* No .NET process is run against the Python adapter here; the wire format is tested in both directions at the message level (a raw SQS read and a message written as .NET writes it).

## Registry notifications

`Messaging(..., refresh_on_notification=True)` or `m.on_contract_published(handler)` works on this transport: the process listens on its own queue `<prefix><application>__contracts__<16 hex>`, subscribed with raw delivery to the SNS topic `pt-polytransit_pcontracts` that a registry with `Notifications:Transport=awssnssqs` publishes to (design `docs/contract-notifications-cloud-design.md`, wire `docs/aws-sns-sqs.md`). The queue is created even under `VERIFY_EXISTING` (needs `sqs:CreateQueue`, `SetQueueAttributes`, `TagQueue`, `GetQueueAttributes`, `DeleteQueue`, `ListQueues` on `<prefix><application>__contracts__*` and `sns:Subscribe`, `Unsubscribe`, `ListSubscriptionsByTopic` on the topic), kept alive every 5 minutes, deleted with its subscription at a graceful stop, recreated if a sibling swept it, and abandoned ones of this application are removed at the next start. `AwsSnsSqsOptions(notification_queue="name")` listens on an existing, already subscribed queue instead and creates nothing. The topic is never created: a missing one fails startup naming it. Notifications are hints; the runtime reconciles with the registry after the listener starts and after a receive problem (at most once a minute). Tested on LocalStack (`python/tests/test_aws_sns_sqs_notifications.py`), which does not enforce IAM; not run on a real account.
