# Cloud operations: permissions, costs and shutdown

Use this page to give each application the permissions it needs on Azure Service Bus or AWS SNS/SQS and no more, to see what drives the bill, and to know what happens to messages when a process stops. The transport pages explain the mapping; this page collects what an operator asks for.

## At a glance

- **Production identities create nothing.** The default `VerifyExisting` mode only checks that entities exist and fails at startup, naming what is missing. On Azure the topic check goes through the management API, which needs Manage; set `UseManagementApi` to `false` to keep production identities to Send and Listen. Create the entities in your infrastructure code; use `CreateIfMissing` in development or in a provisioning job.
- **A sender never creates a queue.** A command to a missing queue is an error, never a new queue.
- **A consumer needs to send as well as receive**, because retries and parking are sends.
- **Costs follow the number of broker operations**, not the number of messages alone: retries, parking, polling and (on AWS) the parking-depth gauge all add operations.
- **A stopping process hands its messages back at once** after the shutdown timeout. Nothing is lost; some messages are delivered again.

The permission lists below are the same in .NET, Python, TypeScript and Go, because the four SDKs use the same names and the same wire; the gateway rows are the identity of the gateway service, not of an SDK.

::: warning Support
Every SDK has a failed-message library for both clouds (in Go the type is `FailedMessageAdmin`), but they differ in detail: the Go Azure admin does not read the transfer dead-letter queue (the Azure SDK for Go has none), except for its management-API count, and the Service Bus emulator has no management API, so counts there are made by peeking. See `docs/feature-matrix.json` and the [transport pages](/transports/overview).
:::

## Minimum permissions by role

### Azure Service Bus

Roles are Azure RBAC built-ins; scope them to the entities, not to the namespace.

| Role of the application | Needs | On |
| --- | --- | --- |
| Publishes events | *Azure Service Bus Data Sender* | the topic of each contract it publishes (topic = contract name) |
| Sends commands | *Data Sender* | the queue `<endpoint>/<contract>._command` of each endpoint it sends to |
| Consumes events or handles commands | *Data Sender* and *Data Receiver* | its own subscriptions and command queues (a retry copy is a send), and their dead-letter queues |
| Sends requests (request/response) | *Data Sender* on the command queue, *Data Receiver* on its own reply queue | `<application>._reply` is a session-enabled queue; the requester creates or verifies it at start |
| Answers requests | *Data Sender* | the requester's reply queue `<requester>._reply` (never created by the responder) |
| Provisions (`CreateIfMissing`) | *Data Owner* or a custom role with Manage | the namespace; use it in a provisioning job |
| Checks topics at start (`VerifyExisting` with `UseManagementApi` on, the default) | Manage | the namespace; turn `UseManagementApi` off to avoid granting it, and the topic check is skipped |
| Inspects failed messages | *Data Receiver* | the entity; an exact count through the management API also needs Manage (without it the count is made by peeking, up to 10,000 messages) |
| Replays failed messages | *Data Receiver* on the dead-letter queue, *Data Sender* on the topic or command queue the copy goes to | the failing entity |
| Scheduling gateway (`Gateway__Transport=azureservicebus`) | *Data Sender* | the topic of each served event contract and the command queue of each command endpoint; nothing is created under `VerifyExisting` |

A missing right is reported when the transport first touches the entity: at startup for a subscription or queue it verifies (the error names the entity), or on the first publish or send.

### AWS SNS/SQS

Scope each statement by the name prefix (`pt-` by default, one prefix per environment) rather than `*`. Queue names are `pt-<application>__<contract>`, parking queues add `__dlq`, command queues are `pt-<endpoint>__<contract>__cmd`.

| Role of the application | Needs | On |
| --- | --- | --- |
| Publishes events | `sns:Publish`, and `sns:GetTopicAttributes` unless `VerifyTopics` is off | the topics `pt-*` |
| Sends commands | `sqs:GetQueueUrl`, `sqs:SendMessage` | the command queues it sends to |
| Consumes events or handles commands | `sqs:GetQueueUrl`, `GetQueueAttributes`, `ReceiveMessage`, `DeleteMessage`, `ChangeMessageVisibility`, `SendMessage` (retry copies and parking) | its own queues and parking queues |
| Consumes events (verification at start) | `sns:GetTopicAttributes`, `ListSubscriptionsByTopic`, `GetSubscriptionAttributes` | the topics it subscribes to |
| Sends requests (request/response) | the "Sends commands" permissions, and `sqs:CreateQueue`, `TagQueue`, `DeleteQueue`, `ListQueues`, `GetQueueAttributes`, `ReceiveMessage`, `DeleteMessage` | `pt-<application>__reply__*`. This is the one case where a `VerifyExisting` application creates a queue: its own short-lived reply queue |
| Answers requests | `sqs:GetQueueUrl`, `sqs:SendMessage` | the requester's reply queues `pt-*__reply__*` |
| Provisions (`CreateIfMissing`) | also `sns:CreateTopic`, `sns:Subscribe`, `sqs:CreateQueue`, `sqs:SetQueueAttributes`, `sqs:TagQueue` | the same patterns; use it in development or in a provisioning job |
| Inspects failed messages | `sqs:GetQueueUrl`, `ReceiveMessage`, `ChangeMessageVisibility` (inspect), `GetQueueAttributes` (count) | the parking queue |
| Replays failed messages | `sqs:ReceiveMessage`, `DeleteMessage` on the parking queue, `sqs:SendMessage` on the source queue | the parking and source queues |
| Scheduling gateway (`Gateway__Transport=awssnssqs`) | `sns:Publish`, and `sqs:GetQueueUrl` plus `sqs:SendMessage` on command queues | each served event contract's topic and each command endpoint's queue; nothing is created under `VerifyExisting` |

Without an `AccountId` setting the transport asks STS who the caller is; `sts:GetCallerIdentity` needs no permission. The queue policy must also let the topic write to the queue (events) or the foreign sender write to it (cross-account commands); the transport page shows the policy.

If a topic or queue uses a customer-managed KMS key, its key policy must allow `sns.amazonaws.com` to use it.

## Provisioning modes

| | `VerifyExisting` (default) | `CreateIfMissing` |
| --- | --- | --- |
| Creates | nothing | missing topics, subscriptions, queues and parking queues |
| Alters existing entities | never | never |
| Missing entity | startup fails and names it | created |
| Use it for | production identities | development, provisioning jobs |

Two exceptions are fixed by design and hold in both modes: a **sender never creates** a command queue, and a **requesting process creates its own reply queue** (AWS creates it on the first request; Azure creates or verifies `<application>._reply` at start, and a queue without sessions fails startup).

On Azure, `CreateIfMissing` needs the management API (`UseManagementApi`, on by default). The Service Bus emulator has none: use `VerifyExisting` there. The subscription rule that routes retry copies to the failing application only (`x-target-application`) is part of what you create; see the [Azure page](/transports/azure-service-bus).

## Retention, parking and dead letters

| | Azure Service Bus | AWS SNS/SQS |
| --- | --- | --- |
| Where failed messages go | the entity's own dead-letter queue, reason `fault` or `invalid` | a parking queue `<queue>__dlq`, attribute `polytransit-parked-reason` (`fault`, `invalid`, `unrecognized`) |
| Broker-side poison | after `MaxDeliveryCount` (10 by default) the broker dead-letters it | after `MaxReceiveCount` (10 by default) SQS moves it to the parking queue, without a reason |
| How long a failed message stays | until you act on it; the dead-letter queue has no expiry unless you configure one | until the queue's retention ends: 4 days by default, 14 at most, and **the parking queue deletes too**. A message SQS moved keeps its original enqueue time, so it can have little time left |
| Delivery failures to a subscription | not applicable | optional subscription dead-letter queue `<queue>__sdl` in .NET (`SubscriptionDeadLetterQueue`); without it SNS drops a message it cannot deliver |
| Reply queue | `<application>._reply`, replies live one minute (or until the request's deadline) | `pt-<application>__reply__<32 hex>`, retention 60 seconds |

Alert on parking or dead-letter depth above zero, and replay or investigate inside the retention period. See [Inspecting and replaying failures](/operations/replay) and [Failed messages on Azure and AWS](/operations/failed-messages-cloud).

## Graceful shutdown

On stop the transport stops taking deliveries, lets running handlers finish for `ShutdownTimeout` (30 seconds by default in .NET), then cancels them.

| | Azure Service Bus | AWS SNS/SQS |
| --- | --- | --- |
| A handler cancelled at shutdown | its message is abandoned and delivered again at once | its visibility is set to zero and another worker gets it at once |
| After a crash (no graceful stop) | the lock expires (the entity's lock duration; 1 minute when the transport creates it), then it is delivered again | the visibility timeout (default 60 seconds, extended while a handler runs, up to 30 minutes) ends, then it is delivered again |
| Reply queue | nothing to clean up (one queue per application) | a graceful stop deletes the process's reply queue; after a crash the next start of the same application deletes reply queues untouched for 15 minutes |

Set your orchestrator's termination grace period longer than the shutdown timeout, or the process is killed first and the broker redelivers what was in flight. Delivery stays at-least-once either way: use the [inbox](/guide/idempotency).

## What drives the cost

Prices change and depend on region, tier and contract, so none are given here. These are the factors that scale the bill, and the setting that controls each.

### AWS SNS/SQS

- **SQS requests.** Every `ReceiveMessage`, `SendMessage`, `DeleteMessage`, `ChangeMessageVisibility` and `GetQueueAttributes` is a request. One handled message costs at least a receive and a delete. A **retry** adds a send and a delete; **parking** adds a send; a **long handler** adds visibility extensions (at half the visibility timeout); a **replay** adds a send and a delete.
- **Polling.** Each consumed queue is polled with long polling (`WaitTimeSeconds`, 20 seconds by default, the SQS maximum), so an idle queue costs a few requests per minute rather than a request per second. Keep it at 20. More consumed contracts means more polled queues, and every instance of an application polls its queues.
- **Parking-depth gauge.** One `GetQueueAttributes` per parking queue per `ParkingDepthInterval` (one minute by default). It is small, but it is a request on every parking queue of every instance.
- **Idle reply queues.** A requesting process creates a queue on its first request and polls it only while a request is pending; with no request in flight there are no receive calls. Reply queues of crashed processes are deleted at the next start.
- **SNS.** Each publish is one SNS request plus one delivery per subscribed queue, so the number of consuming applications multiplies the deliveries of an event. A topic with no subscription accepts and drops the message.
- **Message size.** SQS and SNS bill by 64 KB chunk of a request; a message is at most 256 KB.
- **Idle queues** with no traffic cost almost nothing apart from their polling.

### Azure Service Bus

- **Tier.** Topics and sessions (used by the request/response reply queue) need the Standard or Premium tier; the Basic tier has queues only. Standard bills a base charge plus the number of operations; Premium bills reserved capacity.
- **Operations.** A handled message is a receive and a settle. A **retry** schedules a copy and completes the original (a send and a settle); **dead-lettering** is a settle; lock renewals while a handler runs are further calls to the broker. A **replay** is a send and a settle.
- **Subscriptions.** Each consuming application has its own subscription, so every event is stored and delivered once per subscribed application.
- **Management API.** Used at startup (and for exact counts), not per message.
- **Message size and retention.** Message size limits depend on the tier; messages stay until consumed, expired or dead-lettered, and stored data counts toward the entity's size quota.

## Checklist before production

- [ ] Entities exist, created by infrastructure code, with the subscription target rule (Azure) or the queue policy for the topic (AWS).
- [ ] Application identities hold only the roles above, scoped by prefix or entity; none holds Manage (Azure, with `UseManagementApi` off), `sns:CreateTopic` or `sqs:CreateQueue` except the reply-queue exception.
- [ ] Parking or dead-letter depth is alerted on, and retention is longer than your response time.
- [ ] Handlers are idempotent or the inbox is on.
- [ ] The termination grace period is longer than `ShutdownTimeout`, and `MaxVisibilityExtension` (AWS) or `MaxAutoLockRenewalDuration` (Azure) exceeds your longest handler.
- [ ] You have read the real-account status: the cloud adapters are tested on the Service Bus emulator and LocalStack; a run on a real namespace and account is still to be done.

## Next

- [Azure Service Bus](/transports/azure-service-bus)
- [AWS SNS/SQS](/transports/aws-sns-sqs)
- [Running in production](/operations/running)

## Going deeper

- [AWS SNS/SQS: operating it](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs.md)
- [Azure Service Bus: operating it](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus.md)
- [Request and response on the clouds](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/request-response-cloud-design.md)
- [Scheduling gateway](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/scheduling-gateway.md)
