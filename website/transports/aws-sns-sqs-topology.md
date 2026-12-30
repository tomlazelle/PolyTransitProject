# AWS SNS/SQS: queues and topology

You can see which topics and queues PolyTransit uses on AWS, decide whether the SDK creates them or your infrastructure code does, and give each identity only the IAM it needs. For the connection settings see [AWS SNS/SQS](/transports/aws-sns-sqs). For the other transports see [RabbitMQ](/transports/rabbitmq-topology) and [Azure Service Bus](/transports/azure-service-bus-topology).

## At a glance

- **One SNS topic per contract, one SQS queue per application and contract:** the topic is named for the contract, the queue for the application and the contract. The contract is part of the queue name; there is no queue per domain.
- **A parking queue beside every queue:** `__dlq`, for messages that failed or were invalid.
- **Verify by default:** `VerifyExisting` creates nothing and fails at start naming what is missing. `CreateIfMissing` creates what is missing and never alters what exists.
- **Commands skip SNS:** they go straight to an SQS queue, `__cmd`, created by the receiving application.
- **Escaped names:** AWS allows only letters, digits, `-` and `_`, so `.`, `/` and `_` in a contract or application name are escaped.
- **Two exceptions to "never creates under `VerifyExisting`":** a requesting process creates its own reply queue, and a notification listener creates its own queue and subscription.

## One queue per application and contract

Each event contract has one SNS topic. Each application that consumes the contract has one SQS queue, subscribed to the topic with raw message delivery. Contract names are dotted, so a queue such as `pt-commerce-accounting__commerce_pprocurement_psupplier-invoice-received` is the application `commerce-accounting` consuming the contract `commerce.procurement.supplier-invoice-received`. The dots in a contract name are only part of its name: one queue that takes every procurement contract does not exist.

Every application gets its own copy of each event, and workers that share an application name compete on that application's queue. One queue per contract keeps each contract's parked messages and receive counts separate.

## Names

For the contract `orders.order-submitted` consumed by the application `billing`, with the prefix `pt-`:

| PolyTransit | AWS |
| --- | --- |
| Event contract `orders.order-submitted` | SNS topic `pt-orders_porder-submitted` |
| Application `billing` consuming it | SQS queue `pt-billing__orders_porder-submitted`, subscribed with raw message delivery |
| The queue's failures | parking queue `pt-billing__orders_porder-submitted__dlq` |
| Command `orders.cancel-order` to endpoint `billing` | SQS queue `pt-billing__orders_pcancel-order__cmd` (no SNS) |
| Replies to requests from `billing` | one short-lived queue per process, `pt-billing__reply__<32 hex>` |
| Registry announcements | SNS topic `pt-polytransit_pcontracts`, and a queue `pt-billing__contracts__<16 hex>` per listening process |

AWS names allow only letters, digits, `-` and `_`, so `.` becomes `_p`, `/` becomes `_s` and `_` becomes `_u`. Use one prefix per environment and scope IAM with `arn:aws:sns:*:*:pt-*`. A topic name can be 256 characters and a queue name 80, including the parking suffix. A name that does not fit fails at startup.

All headers travel in one message attribute, `polytransit-headers`, because AWS allows only ten attributes per message. The message body is the canonical JSON.

## What creates each entity

| Entity | Created by | `VerifyExisting` (default) | `CreateIfMissing` |
| --- | --- | --- | --- |
| SNS topic of an event contract | the application that publishes or consumes it | start fails naming a missing topic while the topic check is on (the default; `VerifyTopics` in .NET, `verify_topics` in Python, `verifyTopics` in TypeScript, and in Go on unless `SkipTopicCheck` is set); a send to a missing topic is reported as not sent | created if missing |
| SQS queue, parking queue and subscription | the consuming application, at start | start fails and names what is missing, or a subscription without raw delivery | created; never altered afterwards |
| Command queue `__cmd` and its parking queue | the receiving application, at start | start fails and names the queue | created if missing |
| Reply queue | each requesting process, on its first request | **created anyway** | created |
| Notification queue and subscription | each listening process | **created anyway**, unless you name an existing queue | created |

A command sender never creates a queue: a mistyped endpoint is an error (endpoint not found), not a new queue. Reply and notification queues are the only things an application creates when it is told to verify, because a queue named for one process cannot be made ahead of time.

### Reply and notification queues

- **Reply queue.** Created by the first request, with a message retention of 60 seconds and tagged `polytransit:owner = <application>`. A graceful stop deletes it, and the next start of the same application deletes its own leftovers that were untouched for 15 minutes. SQS refuses to create a name deleted in the last 60 seconds, so a queue deleted behind a process's back is created again only after a minute.
- **Notification queue.** Created with a queue policy that lets the registry topic send, a retention of 10 minutes and the same owner tag. A graceful stop deletes the queue and its subscription.

Both need extra IAM, listed below.

## Provisioning and permissions

| Mode | What happens | IAM needs |
| --- | --- | --- |
| `VerifyExisting` (default) | Creates nothing. Startup fails and names a missing queue, parking queue or subscription (or one without raw delivery). | Consumers: `sqs:GetQueueUrl`, `GetQueueAttributes`, `ReceiveMessage`, `DeleteMessage`, `ChangeMessageVisibility`, `SendMessage` on their queues, and `sns:ListSubscriptionsByTopic`, `GetSubscriptionAttributes`, `GetTopicAttributes` on the topics. Publishers: `sns:Publish` and `sns:GetTopicAttributes`. |
| `CreateIfMissing` | Creates the topic, parking queue, queue and subscription. Never alters existing ones. | Also `sns:CreateTopic`, `sns:Subscribe`, `sqs:CreateQueue`, `sqs:SetQueueAttributes`, `sqs:TagQueue` |

Beyond that table:

- **Reply queues, even under `VerifyExisting`:** a requesting application needs `sqs:CreateQueue`, `TagQueue`, `DeleteQueue`, `ListQueues`, `GetQueueAttributes`, `SetQueueAttributes`, `ReceiveMessage` and `DeleteMessage` on `<prefix><application>__reply__*`. A responder needs `sqs:GetQueueUrl` and `sqs:SendMessage` on the requesters' reply queues.
- **Commands:** a sender needs only `sqs:GetQueueUrl` and `sqs:SendMessage` on the command queue.
- **Notifications:** the listener needs `sqs:CreateQueue`, `DeleteQueue`, `SetQueueAttributes`, `TagQueue`, `GetQueueAttributes`, `ListQueues`, `ReceiveMessage` and `DeleteMessage` on `<prefix><application>__contracts__*`, and `sns:Subscribe`, `Unsubscribe` and `ListSubscriptionsByTopic` on the registry topic. If you cannot grant these, name an existing, already subscribed queue (the notification-queue option) and nothing is created.

Identities, costs and shutdown are covered in [Cloud operations](/operations/cloud-operations).

### Creating the resources yourself

When you create resources in CloudFormation, Terraform or CDK, make them like this:

```
SNS topic            pt-orders_porder-submitted
SQS parking queue    pt-billing__orders_porder-submitted__dlq    (retention 14 days)
SQS queue            pt-billing__orders_porder-submitted         RedrivePolicy {deadLetterTargetArn: <parking queue>, maxReceiveCount: 10}
SQS queue policy     Allow Service sns.amazonaws.com sqs:SendMessage on the queue, Condition ArnEquals aws:SourceArn = <topic ARN>
SNS subscription     protocol sqs, endpoint <queue ARN>, attribute RawMessageDelivery=true
```

A topic and its queues must be in the same region. Topics can live in another account: set the topic owner's account id and let the topic policy allow your account to subscribe.

In .NET you can also give the subscription its own dead-letter queue, `<queue>__sdl`, for SNS delivery failures (`AwsSnsSqsOptions.SubscriptionDeadLetterQueue`, off by default). Without it SNS drops a message it cannot deliver. See the [.NET guide](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs.md) for the policy and redrive settings.

## Changing an entity

The SDK never alters an existing queue or subscription. To change one, create the new entity next to the old one, move consumers and publishers over, drain the old queue and its parking queue, then delete it. A queue left behind keeps its messages until SQS retention ends: four days by default (at most 14) for the event and command queues, and 14 days for a parking queue the SDK created.

## Next

- [AWS SNS/SQS](/transports/aws-sns-sqs)
- [Cloud operations: permissions, costs and shutdown](/operations/cloud-operations)
- [Inspecting and replaying failures](/operations/replay)

## Going deeper

- [AWS SNS/SQS (.NET)](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs.md)
- [Request and response design](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/request-response-cloud-design.md)
- [Contract notifications design](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/contract-notifications-cloud-design.md)
