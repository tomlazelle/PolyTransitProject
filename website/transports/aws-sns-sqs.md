# AWS SNS/SQS

You can run events and commands over AWS SNS topics and SQS Standard queues from .NET, Python, TypeScript and Go, and choose between creating the resources or verifying existing ones.

## At a glance

- **Events and commands:** events fan out through SNS topics to per-application SQS queues, and commands go straight to the receiving endpoint's SQS queue.
- **Create or verify:** `VerifyExisting` is the default and creates nothing; `CreateIfMissing` creates the topic, queues and subscription and never alters existing ones.
- **Same wire everywhere:** the same names and the single `polytransit-headers` attribute in .NET, Python, TypeScript and Go.
- **Built-in parking queue:** failed messages land in a `__dlq` queue with a `polytransit-parked-reason` attribute.
- **Long handlers are covered:** the transport extends the SQS visibility timeout while a handler runs, up to a maximum you set.
- **Honest limits:** registry notifications in all four SDKs (not yet verified on a real account), no broker-native scheduling or FIFO (scheduled messages go through the [scheduling gateway](/guide/scheduling), which can dispatch to AWS SNS/SQS), and delivery is at-least-once.

## Install

::: code-group

```bash [.NET]
dotnet add package PolyTransit.AwsSnsSqs
```

```bash [Python]
pip install "polytransit[aws]"
```

```bash [TypeScript]
npm install @aws-sdk/client-sns @aws-sdk/client-sqs @aws-sdk/client-sts
# then: import { AwsSnsSqsTransport } from "polytransit/aws-sns-sqs"
```

```bash [Go]
go get github.com/tomlazelle/PolyTransitProject/go/awssnssqs
```

:::

::: warning Support
The Go adapter is its own module, released with the core under the same version. No release has been cut yet, so `go get` resolves only from the first release on; see [Installation](/getting-started/installation). Until then, depend on a checkout of the repository.
:::

## Configure

Credentials come from the standard AWS chain: environment, shared profile or SSO, container or instance role.

::: code-group

```csharp [.NET]
using PolyTransit.Client.Hosting;
using PolyTransit.AwsSnsSqs;
using PolyTransit.Transport;

builder.Services.AddMessaging(o =>
{
    o.ApplicationName = "billing";
    o.UseContractRegistry("https://registry.example.com");
    o.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>();
    o.UseAwsSnsSqs(a =>
    {
        a.Region = "eu-west-1";
        a.ProvisioningMode = TransportProvisioningMode.VerifyExisting;   // default
        a.MaxConcurrentCalls = 4;
    });
});
```

```python [Python]
from polytransit import Messaging
from polytransit.aws_sns_sqs import AwsSnsSqsOptions, AwsSnsSqsTransport

transport = AwsSnsSqsTransport("billing", AwsSnsSqsOptions(region="eu-west-1"))
m = Messaging("billing", transport=transport, registry_url="https://registry.example.com")
m.publishes("billing.invoice-issued:1.0")
m.consumes("orders.order-submitted:1.0", on_order_submitted)
async with m:
    await m.publish("billing.invoice-issued", {"orderId": "o-1"})
```

```ts [TypeScript]
import { Messaging } from "polytransit";
import { AwsSnsSqsTransport } from "polytransit/aws-sns-sqs";

const transport = new AwsSnsSqsTransport("billing", { region: "eu-west-1" });
const m = new Messaging({ applicationName: "billing", transport, registryUrl: "https://registry.example.com" });
m.publishes("billing.invoice-issued:1.0");
m.consumes("orders.order-submitted:1.0", onOrderSubmitted);
await m.start();
await m.publish("billing.invoice-issued", { orderId: "o-1" });
```

```go [Go]
import (
    polytransit "github.com/tomlazelle/PolyTransitProject/go"
    "github.com/tomlazelle/PolyTransitProject/go/awssnssqs"
)

transport, err := awssnssqs.New("billing", awssnssqs.Options{Region: "eu-west-1"})
m, err := polytransit.New(polytransit.Config{ApplicationName: "billing", Transport: transport, RegistryURL: "https://registry.example.com"})
m.Publishes("billing.invoice-issued:1.0")
m.Consumes("orders.order-submitted:1.0", onOrderSubmitted)
err = m.Start(ctx)
id, err := m.Publish(ctx, "billing.invoice-issued", map[string]string{"orderId": "o-1"})
```

:::

You pass the transport to `Messaging`; RabbitMQ options are refused together with it. A local emulator such as LocalStack is reached with the service URL option (`ServiceUrl`, `service_url`, `serviceUrl`, `ServiceURL`).

| Setting | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- |
| Region | `Region` | `region` | `region` | `Region` (default `us-east-1`) |
| Name prefix (default `pt-`) | `NamePrefix` | `name_prefix` | `namePrefix` | `NamePrefix`, `NoPrefix` |
| Account that owns the topics | `AccountId` | `account_id` | `accountId` | `AccountID` |
| Account that owns command queues you send to | `CommandQueueOwnerAccountId` | `command_queue_owner_account_id` | `commandQueueOwnerAccountId` | `CommandQueueOwnerAccountID` |
| Check topics at startup | `VerifyTopics` | `verify_topics` | `verifyTopics` | `SkipTopicCheck` (inverted) |
| Concurrent messages per queue (1) | `MaxConcurrentCalls` | `max_concurrent_calls` | `maxConcurrentCalls` | `MaxConcurrentCalls` |
| Visibility timeout (60 s) | `VisibilityTimeout` | `visibility_timeout` | `visibilityTimeoutSeconds` | `VisibilityTimeout` |
| Longest visibility extension (30 min) | `MaxVisibilityExtension` | `max_visibility_extension` | `maxVisibilityExtensionSeconds` | `MaxVisibilityExtension` |
| Receives before the parking queue (10) | `MaxReceiveCount` | `max_receive_count` | `maxReceiveCount` | `MaxReceiveCount` |

SQS has no lock renewal, so the transport extends the visibility timeout while a handler runs, up to the maximum extension. Set that above your longest handler.

## How names map

| PolyTransit | AWS |
| --- | --- |
| Event contract `orders.order-submitted` | SNS topic `pt-orders_porder-submitted` |
| Application `billing` consuming it | SQS queue `pt-billing__orders_porder-submitted`, subscribed with raw message delivery |
| The queue's failures | parking queue `pt-billing__orders_porder-submitted__dlq` |
| Command `orders.cancel-order` to endpoint `billing` | SQS queue `pt-billing__orders_pcancel-order__cmd` (no SNS) |

AWS names allow only letters, digits, `-` and `_`, so `.` becomes `_p`, `/` becomes `_s` and `_` becomes `_u`. Use one prefix per environment and scope IAM with `arn:aws:sns:*:*:pt-*`. A topic name can be 256 characters and a queue name 80, including the parking suffix. A name that does not fit fails at startup.

All headers travel in one message attribute, `polytransit-headers`, because AWS allows only ten attributes per message. The message body is the canonical JSON.

## Provisioning and permissions

| Mode | What happens | IAM needs |
| --- | --- | --- |
| `VerifyExisting` (default) | Creates nothing. Startup fails and names a missing queue, parking queue or subscription (or one without raw delivery). | Consumers: `sqs:GetQueueUrl`, `GetQueueAttributes`, `ReceiveMessage`, `DeleteMessage`, `ChangeMessageVisibility`, `SendMessage` on their queues, and `sns:ListSubscriptionsByTopic`, `GetSubscriptionAttributes`, `GetTopicAttributes` on the topics. Publishers: `sns:Publish` and `sns:GetTopicAttributes`. |
| `CreateIfMissing` | Creates the topic, parking queue, queue and subscription. Never alters existing ones. | Also `sns:CreateTopic`, `sns:Subscribe`, `sqs:CreateQueue`, `sqs:SetQueueAttributes` |

When you create resources in CloudFormation, Terraform or CDK, make them like this:

```
SNS topic            pt-orders_porder-submitted
SQS parking queue    pt-billing__orders_porder-submitted__dlq    (retention 14 days)
SQS queue            pt-billing__orders_porder-submitted         RedrivePolicy {deadLetterTargetArn: <parking queue>, maxReceiveCount: 10}
SQS queue policy     Allow Service sns.amazonaws.com sqs:SendMessage on the queue, Condition ArnEquals aws:SourceArn = <topic ARN>
SNS subscription     protocol sqs, endpoint <queue ARN>, attribute RawMessageDelivery=true
```

A topic and its queues must be in the same region. Topics can live in another account: set the topic owner's account id and let the topic policy allow your account to subscribe.

## Commands

A command goes straight to an SQS queue, never through SNS, so it cannot be fanned out. The receiving application creates (or verifies) the queue when it registers its command handler. A sender needs only `sqs:GetQueueUrl` and `sqs:SendMessage`.

| Situation | Result |
| --- | --- |
| The queue does not exist, or the identity may not see it | endpoint-not-found error (unroutable), never created by a sender |
| The topic for an event does not exist | not sent (resource-missing error) |
| Throttling | not sent |
| Not authorized, bad parameter | rejected |
| Timeout or connection failure | unknown outcome; a retry is a new message, so consumers must be idempotent |

See [Commands](/guide/commands) for the API.

## Limits

::: warning Support
Request and response work in all four SDKs through a short-lived reply queue per process. Native scheduling and FIFO topics and queues are not supported in any SDK and fail with an unsupported-capability error. Registry notifications are announced on the SNS topic `pt-polytransit_pcontracts` (set `Notifications:Transport=awssnssqs` on the registry) and .NET listens with `UseAwsContractNotifications` / `RefreshContractsOnAwsNotification`: each instance creates its own queue and SNS subscription (needs `sqs:CreateQueue`, `sqs:SetQueueAttributes`, `sns:Subscribe`, `sns:Unsubscribe`, `sqs:DeleteQueue`) or reads a named queue (`NotificationQueue`); Python (`notification_queue`), TypeScript (`notificationQueue`) and Go (`NotificationQueue`) listen the same way; to schedule, use the [scheduling gateway](/guide/scheduling) with `Gateway__Transport=awssnssqs`. A topic with no subscription accepts and drops a message (no unroutable detection). The `polytransit-admin` tool reads RabbitMQ only; in all four SDKs the `AwsFailedMessageAdmin` library (in Go `FailedMessageAdmin`) inspects, counts and replays parked messages (`docs/feature-matrix.json`).
:::

- Delivery is at-least-once, and SQS Standard can occasionally deliver a message twice. Use the [inbox](/guide/idempotency).
- A retry or deferral delay is whole seconds and at most 15 minutes. A longer configured delay is shortened.
- A message (body plus attributes) is at most 256 KB. SQS keeps messages for 4 days by default (at most 14).
- Failed messages land in the parking queue with `polytransit-parked-reason` (`fault`, `invalid` or `unrecognized`). Messages that SQS itself moves after the receive count arrive without a reason. See [Inspecting and replaying failures](/operations/replay).

## Next

- [Choosing a transport](/transports/overview)
- [Commands](/guide/commands)
- [Running in production](/operations/running)
- [Cloud operations: permissions, costs and shutdown](/operations/cloud-operations)

## Going deeper

- [AWS SNS/SQS (.NET)](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs.md)
- [Python](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs-python.md), [TypeScript](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs-typescript.md), [Go](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs-go.md)
