# ADR 017: AWS SNS/SQS event transport

Status: accepted (PT-806, #125). Builds on [ADR 015](015-transport-providers.md); the Azure adapter ([ADR 016](016-azure-service-bus-events.md)) is the reference for the shared behaviour, not shared code. Extended by PT-807 (commands) and PT-808 (reliability).

## Context

SNS fans a published message out to subscribed endpoints; SQS Standard holds messages for competing receivers. Neither has a per-subscription redelivery, a native retry delay beyond a 15 minute
delivery delay, or message mutation. SNS and SQS allow ten message attributes per message, SNS topic names are limited to letters, digits, `-` and `_` (256 characters) and SQS queue names to
the same set (80 characters), and the AWS SDK offers no lock renewal. The adapter has to give PolyTransit the same logical behaviour as the other transports without sharing code with them.

## Decision

**Mapping.** One **SNS topic per event contract**; one **SQS Standard queue per (application, contract)**, subscribed to the topic. Workers of one application compete on its queue; two applications
each get their own queue and so their own copy. A contract name's dots and slashes are not valid in AWS names, so names go through an **injective escape** (`_` -> `_u`, `.` -> `_p`, `/` -> `_s`;
`AwsSnsSqsNames`) behind a configurable prefix (default `pt-`): `orders.order-submitted` is the topic `pt-orders_porder-submitted`, and the queue of application `billing` is
`pt-billing__orders_porder-submitted` (`__` cannot occur in an escaped name, so application and contract never run together). Too long a name fails at start naming the limit; nothing is truncated or hashed.

**Wire format.** Subscriptions use **raw message delivery**, so the queue message body is the canonical JSON the publisher sent, byte for byte, never an SNS notification wrapper. Every PolyTransit
header travels in **one** message attribute, `polytransit-headers`, a JSON object (the envelope has more headers than the ten attributes AWS allows). The canonical id is `x-message-id` inside
it; SNS's and SQS's own message ids are provider ids, logged at debug level and never used for deduplication. A message without that attribute is not PolyTransit's (raw delivery off, or a foreign
writer): it is **parked with reason `unrecognized`**, never handled and never lost. At startup `VerifyExisting` checks the subscription exists and has `RawMessageDelivery=true`.

**Publish.** `PublishAsync` is an SNS `Publish`; returning means SNS accepted the message, not that any queue received it or anyone processed it. Failures map to the neutral outcomes: missing topic ->
`TransportResourceMissingException` (not sent); authorization, invalid parameter or KMS refusal -> `PublishRejectedException`; throttling -> `TransportUnavailableException` (not sent); a timeout, a
connection failure or a server error -> `PublishOutcomeUnknownException` (a retry keeps the same message id). Topics with no subscription accept and drop: `UnroutableDetection` is not declared.

**Consume.** A long-polling loop per consumed contract (`WaitTimeSeconds`, default 20) with `MaxConcurrentCalls` handlers in flight, never fetching more than it has free slots for. SQS has no lock
renewal, so while a handler runs the transport **extends the visibility timeout** at half its length, up to `MaxVisibilityExtension`. Settlement:

| Intent | SQS |
| --- | --- |
| `Ack`, `Discard` | delete |
| `Retry` | send a **copy** with `x-retry-count` + 1 and a delivery delay (the retry delay rounded up to whole seconds, at most 15 minutes), then delete the original |
| `Defer` | send a copy after the delay, same count, then delete |
| `Invalid`, `Fault` | send to the **parking queue** (`<queue>__dlq`) with `polytransit-parked-reason` and the diagnostic headers, then delete: written first, so a crash in between duplicates rather than loses |
| handler throws, shutdown timeout | make the message visible now (after a 1 second pause on a throw, so a broken dependency is not hammered) |

The parking queue is also the queue's SQS redrive target (`MaxReceiveCount`, default 10) for infrastructure failures, so every path that gives up ends in a queue, never in a drop.

**Provisioning.** `VerifyExisting` is the default: nothing is created; the transport needs `sqs:GetQueueUrl`, `sqs:GetQueueAttributes`, `sns:GetTopicAttributes` and `sns:ListSubscriptionsByTopic`/`GetSubscriptionAttributes`
and fails at start naming the missing topic, queue, parking queue or subscription. `CreateIfMissing` creates the topic, the parking queue, the queue (visibility, retention, redrive and the policy
that lets exactly that topic send to it) and the subscription; it is idempotent and never alters an existing entity. Both are declared capabilities.

**Accounts and regions.** Topics are addressed by constructed ARN: the region comes from the options or the SDK, the account from `AccountId` (the topics' owner) or, when unset, the caller's own account
through STS. Queues always belong to the consuming application's account. Cross-account use needs the topic policy to allow the consumer account to subscribe and the queue policy to allow the topic to send (docs/aws-sns-sqs.md).

**Commands (PT-807).** A command goes straight to one SQS Standard queue per (endpoint, contract), `<prefix><endpoint>__<contract>__cmd`, through `SendMessage`; SNS is not involved. The suffix keeps command queues disjoint from event queues (one `__`) and parking queues (`__dlq`). The receiving application creates or verifies the queue and its parking queue at startup; a sender only looks the queue up (`GetQueueUrl`, optionally in `CommandQueueOwnerAccountId`) and never creates one, so a wrong endpoint is an error. A missing queue becomes `EndpointNotFoundException` (unroutable), the AWS counterpart of a returned mandatory publish; `UnroutableDetection` stays undeclared. Settlement, visibility extension and parking are shared with events. Delivery is at-least-once, so one competing handler per delivery never means exactly-once processing.

**Reliability (PT-808).** The settlement mapping, the two counters (PolyTransit's retry count for handler failures, SQS's receive count with redrive for infrastructure failures, each ending in the parking queue), the limits (15 minute delay, 12 hour visibility, 256 KB) and the operations policy (parking monitoring, replay, IAM, which distinctions need admin tooling) are specified in the guide. One addition: the `polytransit.aws.parking_depth` gauge, polled per consumed queue every `ParkingDepthInterval`. No settlement behaviour changed: the story added the scenarios that prove it (visibility expiry, paced redrive, parking diagnostics, duplicates with the inbox, restart, outage) and relies on the shared suite for outbox dispatch of events and commands.

**Not supported here:** request/response, FIFO topics and queues, native delayed delivery and scheduling, unroutable detection. They are not declared, so using them fails deterministically.

**Tests.** The shared conformance suite (ADR 015) runs against LocalStack with SNS, SQS and STS in a container (the last community image that runs without an account token, 4.4, is pinned),
including `CreateIfMissing` from nothing, pre-provisioned resources, pause/resume outages with unknown outcomes, and the outbox dispatcher. AWS specific tests cover raw delivery and subscription checks,
foreign messages, fan-out with more than ten headers. A smoke test against real AWS is gated on `POLYTRANSIT_AWS_SMOKE=1`, which CI does not set.
