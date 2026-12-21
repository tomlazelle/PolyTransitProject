# Failed messages on Azure and AWS: count, inspect, replay, alert

When a message fails on Azure Service Bus or AWS SNS/SQS you want to know how many there are, why, and whether it is safe to send them back, and you want to be told before anyone has to look. This page gives the recipe for each cloud: where failures land, what rights each step needs, what to alert on, and what can go wrong.

PolyTransit gives you a library for inspect, count and replay (see [Inspecting and replaying failures](/operations/replay)), not a notification system. Alerting belongs to Azure Monitor and CloudWatch, which already watch your queues.

## The calls, per language

The prose below uses one name for each operation; this is how each SDK spells it. Azure is `AzureFailedMessageAdmin` in .NET, Python and TypeScript and `FailedMessageAdmin` in the Go package `azureservicebus`; AWS is `AwsFailedMessageAdmin` and `FailedMessageAdmin` in `awssnssqs`.

| Operation | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- |
| Inspect | `InspectEventsAsync`, `InspectCommandsAsync` | `inspect_events`, `inspect_commands` | `inspectEvents`, `inspectCommands` | `InspectEvents`, `InspectCommands` |
| Count | `CountEventsAsync`, `CountCommandsAsync` | `count_events`, `count_commands` | `countEvents`, `countCommands` | `CountEvents`, `CountCommands` |
| Replay | `ReplayEventsAsync`, `ReplayCommandsAsync` | `replay_events`, `replay_commands` | `replayEvents`, `replayCommands` | `ReplayEvents`, `ReplayCommands` |
| AWS subscription failures | `InspectSubscriptionFailuresAsync`, `CountSubscriptionFailuresAsync` | `inspect_subscription_failures`, `count_subscription_failures` | `inspectSubscriptionFailures`, `countSubscriptionFailures` | `InspectSubscriptionFailures`, `CountSubscriptionFailures` |

The examples below use Python for Azure and TypeScript for AWS; the other languages differ only in spelling and in passing a `context` (Go) or a `CancellationToken` (.NET). Inspect, count and a dry-run replay for each language and each cloud are in [Inspecting and replaying failures](/operations/replay#azure-service-bus-and-aws-sns-sqs).

## The failure stages and where each lands

| Stage | What happened | Azure Service Bus | AWS SNS/SQS |
| --- | --- | --- | --- |
| `consumer-processing` | the handler kept failing and its attempts ran out (`fault`) | the entity's dead-letter queue, reason `fault` | the parking queue `<queue>__dlq`, `polytransit-parked-reason` = `fault` |
| `validation` | the message broke its contract (`invalid`) | dead-letter queue, reason `invalid`, with the failing paths in `x-invalid-errors` | parking queue, reason `invalid` |
| the broker gave up (no PolyTransit reason) | the broker gave up on its own: Azure max delivery count (`MaxDeliveryCountExceeded`), SQS `maxReceiveCount` redrive | dead-letter queue, the broker's reason; the record has no stage | parking queue, no reason attribute; the record reads it as `consumer-processing` (a consumer that never finished causes it, but so can a crash or a lost visibility timeout, so do not read it as a handler fault) |
| `unrecognized` | the queue held something that is not a PolyTransit message | dead-lettered with reason `invalid` (a delivery that is not an envelope) | parking queue, reason `unrecognized`; replay lists it and leaves it |
| `publish-to-subscription` | the broker could not deliver a published event to a subscriber | not applicable (Service Bus delivers to the subscription or fails the send) | the subscription dead-letter queue `<queue>__sdl`, only when it was enabled; a real SNS gives no reason, so the native reason is empty (verified live, 2026-12-20) |
| `forwarding` | the broker could not move a message between entities | the transfer dead-letter queue (`<entity>/$Transfer/$deadletterqueue`) | not applicable |

Absent means unknown: a record never guesses a reason, a time or an attempt count the broker did not give. SQS does not count attempts for you (its receive count includes every inspection), so on AWS `attempts` is empty and the receive count is shown as a diagnostic.

Provider references: [Service Bus dead-letter queues](https://learn.microsoft.com/azure/service-bus-messaging/service-bus-dead-letter-queues), [SQS dead-letter queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html) and [SNS dead-letter queues](https://docs.aws.amazon.com/sns/latest/dg/sns-dead-letter-queues.html).

## Rights: read-only versus replay

Give diagnosis and replay to different identities. A read-only identity can look at everything and change nothing that matters.

| Step | Azure Service Bus role | AWS IAM actions |
| --- | --- | --- |
| Inspect, count by peek | *Azure Service Bus Data Receiver* on the entity | `sqs:GetQueueUrl`, `sqs:ReceiveMessage`, `sqs:ChangeMessageVisibility` on the parking queue |
| Exact count (management API) | *Azure Service Bus Data Owner* (or a SAS key with Manage). Without it the count is refused with an error naming that need; it does not fall back on its own. Turn the management API off (`UseManagementApi = false`, `use_management_api=False`, `useManagementApi: false`, `DisableManagementAPI`) to count by peeking | `sqs:GetQueueAttributes` on the parking queue (counts are approximate) |
| Replay | *Data Receiver* on the dead-letter queue and *Data Sender* on the topic or command queue | `sqs:GetQueueUrl`, `sqs:ReceiveMessage`, `sqs:ChangeMessageVisibility` and `sqs:DeleteMessage` on the parking queue, `sqs:GetQueueUrl` and `sqs:SendMessage` on the source queue |

A missing right is refused before anything changes, with an `UnsupportedTransportCapability` error (`UnsupportedCapabilityError` in Go) that names the capability and the missing role or action. A wrong or expired credential is not reported as a missing right: it surfaces as itself.

::: warning Inspecting SQS is not strictly read-only
SQS has no peek. Inspecting a parking queue receives the messages and hands them back at once, so each look raises `ApproximateReceiveCount` and hides the messages for up to 30 seconds. A crash mid-call loses nothing. Do not run inspect in a tight loop, and do not read the receive count as the number of failures.
:::

## Azure Service Bus

**Count.** The dead-letter count of an entity is a metric you can read without PolyTransit:

```bash
az servicebus topic subscription show -g <group> --namespace-name <ns> --topic-name orders.placed -n billing \
  --query countDetails.deadLetterMessageCount
```

From code, `CountEvents` and `CountCommands` give the same number, `exact` when it comes from the management API and counted by peek (up to 10,000) when the management API is off. The Service Bus emulator has no management API, so use peek there.

**Inspect and diagnose.** `InspectEvents(contract, application)` lists the oldest failed messages of that application's subscription as records: `messageId`, `failureStage`, `nativeReason`, `nativeDescription`, `consumerApplication`, `lastFailedAt`, `attempts`, the failing paths of an invalid message, and the replay history. The payload stays hidden until you ask for it. Peeking takes no lock and changes no delivery count. Read `nativeReason`:

- `fault`: your consumer failed. Fix the consumer or the dependency it needs, then replay.
- `invalid`: the data broke the contract. Fix the producer or the contract version first; a replayed invalid message goes back to the dead-letter queue.
- `MaxDeliveryCountExceeded`: the message was delivered and abandoned too often (a crash, a lost lock). Look at the consumer's health and lock duration.

**Replay.**

```python
from polytransit.azure_servicebus import AzureServiceBusOptions
from polytransit.azure_servicebus_admin import AzureFailedMessageAdmin, ReplayOptions

async with AzureFailedMessageAdmin(AzureServiceBusOptions(connection_string=conn), audit=print) as admin:
    await admin.replay_events("orders.placed", "billing", ReplayOptions(limit=5, dry_run=True))   # what would happen
    await admin.replay_events("orders.placed", "billing", ReplayOptions(message_ids=["<messageId>"]))
```

An event goes back to the topic addressed to the failing application only (`x-target-application`); a command goes back to its queue. The dead-letter original is completed only after the broker accepted the copy. Messages a run does not take are released, which raises their delivery count by one; it is only a counter, a dead-lettered message is not dead-lettered again for it. Name the ids you want, or keep batches small.

**Retention.** A message in a dead-letter queue does not expire, and Service Bus keeps it until you remove it, so the risk is not loss but a queue that grows until the entity reaches its size quota, after which sends fail. Alert on the count, not on age.

**Alert.** Azure Monitor has a namespace metric `DeadletteredMessages` with an `EntityName` dimension. It is per entity (for a topic, the topic), so this alert fires per topic, not per consuming application; use the `az` count above, or `CountEvents`, to find which subscription holds the messages:

```bash
az monitor metrics alert create -g <group> -n orders-dead-letters \
  --scopes /subscriptions/<sub>/resourceGroups/<group>/providers/Microsoft.ServiceBus/namespaces/<ns> \
  --condition "max DeadletteredMessages > 0 where EntityName includes orders.placed" \
  --window-size 5m --evaluation-frequency 5m --action <action-group-id>
```

## AWS SNS/SQS

**Count.** `CountEvents` and `CountCommands` read the parking queue's attributes: visible, in flight and delayed messages added together. SQS only estimates these, so the count says `exact: false` (method `sqs-approximate`). The AWS CLI shows the same numbers:

```bash
aws sqs get-queue-attributes --queue-url <parking-queue-url> \
  --attribute-names ApproximateNumberOfMessages ApproximateNumberOfMessagesNotVisible ApproximateNumberOfMessagesDelayed
```

**Inspect and diagnose.** `InspectEvents(contract, application)` lists the parking queue `<queue>__dlq` in the order SQS returns it (not guaranteed). With the optional subscription dead-letter queue enabled (a .NET option, `AwsSnsSqsOptions.SubscriptionDeadLetterQueue = true`, off by default; the other SDKs only read the queue, they do not create it), `InspectSubscriptionFailures` lists what SNS could not deliver to the queue (`<queue>__sdl`); read `nativeReason` (`AuthorizationError`, `KMS.*`, a missing queue) and fix the queue, its policy or its key. Replay is not offered for those: once the cause is fixed the producer publishes again.

**Replay.**

```ts
import { AwsFailedMessageAdmin } from "polytransit/aws-sns-sqs";

const admin = new AwsFailedMessageAdmin({ region: "eu-west-1" }, console.log);
await admin.replayEvents("orders.placed", "billing", { limit: 5, dryRun: true });          // receives and releases, sends nothing
await admin.replayEvents("orders.placed", "billing", { messageIds: ["<messageId>"], minIntervalMs: 200 });
admin.close();
```

Each message is sent to its source queue, never the SNS topic (a topic would fan it out to every application), and the parked copy is deleted only after SQS accepted the send. A message with no readable PolyTransit headers stays parked and is listed as `unreplayable`. A run never takes messages parked after it started; it compares SQS's send time with the clock of the machine running it, so keep that clock in sync.

SQS's own *redrive* (`StartMessageMoveTask`) is fine for messages SQS itself moved at `maxReceiveCount`, but it moves messages back unchanged: no audit headers and, for `fault` and `invalid` messages, the failure headers travel back with them.

**Retention.** SQS deletes a message when its retention ends, parking queue included. A message PolyTransit parked starts a fresh clock (14 days on queues the transport creates); a message SQS redrove keeps its original enqueue time and may have little time left. Watch `ApproximateAgeOfOldestMessage` as well as the depth.

**Alert.** CloudWatch, on the parking queue and on SNS:

```bash
aws cloudwatch put-metric-alarm --alarm-name orders-parking-queue \
  --namespace AWS/SQS --metric-name ApproximateNumberOfMessagesVisible \
  --dimensions Name=QueueName,Value=pt-billing__orders_pplaced__dlq \
  --statistic Maximum --period 300 --evaluation-periods 1 --threshold 0 \
  --comparison-operator GreaterThanThreshold --alarm-actions <sns-topic-arn>

aws cloudwatch put-metric-alarm --alarm-name orders-sns-failed \
  --namespace AWS/SNS --metric-name NumberOfNotificationsFailed \
  --dimensions Name=TopicName,Value=pt-orders_pplaced \
  --statistic Sum --period 300 --evaluation-periods 1 --threshold 0 \
  --comparison-operator GreaterThanThreshold --alarm-actions <sns-topic-arn>
```

If you enabled the subscription dead-letter queue, alarm on its depth the same way (`QueueName` = `pt-billing__orders_pplaced__sdl`). SNS reports the messages it moved there under `NumberOfNotificationsRedrivenToDlq` and `NumberOfNotificationsFailedToRedriveToDlq` rather than only under `NumberOfNotificationsFailed`, so the `NumberOfNotificationsFailed` alarm alone can stay quiet once that queue exists.

Queue and topic names are escaped (`.` becomes `_p`); copy them from your topology. In .NET the gauge `polytransit.aws.parking_depth{queue}` reports the same depth through OpenTelemetry.

## What was tested

The library calls on this page (inspect, count, replay, dry run, ids, refusals, a copy rejected midway) are exercised by the SDKs' own tests against the Service Bus emulator and LocalStack, with fakes for the permission refusals and the interrupted runs; see the [feature matrix](/reference/feature-matrix). The `az` and `aws` commands, the Azure Monitor and CloudWatch alert definitions and the role and action lists have **not** been run against a real subscription or account (tracked in the real-cloud verification work); check them in a test environment before you rely on them.

## Next

- [Inspecting and replaying failures](/operations/replay)
- [Retries and error queues](/guide/error-handling)
- [Idempotent consumers](/guide/idempotency)

## Going deeper

- [Failed-message design](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/failed-messages-design.md)
- [Azure Service Bus operations](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus.md)
- [AWS SNS/SQS operations](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs.md)
