# Inspecting and replaying failures

You can look at the messages in a RabbitMQ `._error` or `._invalid` queue, and send them back to the consumer once the cause is fixed, without the RabbitMQ management UI. Nothing is deleted automatically.

A message lands in `<queue>._error` when its handler kept failing, and in `<queue>._invalid` when it broke the contract. See [Retries and error queues](/guide/error-handling).

## At a glance

- **Inspect without the broker UI:** list messages in `._error` and `._invalid` queues with their reason, retry count and failing paths.
- **Payloads hidden by default:** add `--show-payload` only when you need to see the data.
- **Safe replay:** a message returns to its original queue and the original is removed only after the broker confirms the copy.
- **Same four SDKs:** the same commands in all four, and also available as a library.
- **RabbitMQ has the command-line tool:** on Azure Service Bus and AWS SNS/SQS inspect, count and replay are a library in .NET, Python, TypeScript and Go (no command, no purge).

## Install the tool

::: code-group

```bash [.NET]
dotnet tool install --global PolyTransit.Admin     # command: polytransit-admin
```

```bash [Python]
pip install --pre polytransit                             # installs polytransit-admin
```

```bash [TypeScript]
npm install polytransit@next                             # installs the polytransit-admin bin
```

```bash [Go]
go install github.com/tomlazelle/PolyTransitProject/go/cmd/polytransit-admin@latest
```

:::

All four have the same commands and can replay messages written by any SDK. Set the broker URL once:

```bash
export POLYTRANSIT_AMQP_URL=amqp://ops:secret@broker:5672/
```

Use the environment variable rather than `--amqp-url`, so the password stays out of your shell history.

## Inspect

```bash
polytransit-admin inspect orders-service.orders.order-submitted._error --limit 20
```

For each message it prints `messageId`, `kind`, `queue`, `originalQueue`, `contract`, `contractVersion`, `reason`, `failedAt`, `consumer`, `retryCount`, `replayCount` and `sizeBytes`. For invalid messages it lists the failing paths. The payload is hidden because it may hold personal or secret data; add `--show-payload` when you need it.

Inspecting does not consume. The messages are read and put straight back, so they may change position in the queue.

## Replay

```bash
polytransit-admin replay orders-service.orders.order-submitted._error --dry-run          # what would happen
polytransit-admin replay orders-service.orders.order-submitted._error --id <messageId>   # one message
polytransit-admin replay orders-service.orders.order-submitted._error --limit 50         # the first 50
```

What a replay does:

- It moves the message back to the queue named in its `x-original-queue` header, so only the application that failed sees it again.
- It publishes the copy with confirms, and only after the broker confirmed it does it remove the original. If the publish fails, the original stays, the run stops and the exit code is 1.
- The message id is kept, and so are correlation, causation and trace headers. The `x-error-*`, `x-invalid-*` and `x-retry-*` headers are dropped, so the message gets a full set of attempts again.
- It adds `x-replay-count`, `x-replayed-at` (UTC) and `x-replayed-from`.
- A batch is capped by `--limit` (default 10, at most 1000). Ctrl+C stops between messages. A message id is replayed at most once per run. If the scan cap of 10,000 messages is reached first, the report says `incomplete` and the exit code is 1.

Replay an `_invalid` message only after you fixed the consumer's contract version or the data. Otherwise it returns to `_invalid` with a higher `x-replay-count`.

Replay is at-least-once. If the tool is killed after the broker confirmed the copy but before the original was removed, the message exists twice. The preserved message id is the deduplication key, so turn on the [inbox](/guide/idempotency).

## From code

The same operations are available as a library, for example from an admin endpoint of your own.

::: code-group

```csharp [.NET]
using PolyTransit.RabbitMQ.Admin;

var admin = new FailedMessageAdmin(new Uri("amqp://ops:secret@broker:5672/"));
var queue = "orders-service.orders.order-submitted._error";
var failed = await admin.InspectAsync(queue, limit: 20);
var report = await admin.ReplayAsync(queue, ids: new[] { failed[0].MessageId! }, dryRun: true);
```

```python [Python]
from polytransit import admin

queue = "orders-service.orders.order-submitted._error"
failed = await admin.inspect("amqp://ops:secret@broker:5672/", queue, limit=20)
report = await admin.replay("amqp://ops:secret@broker:5672/", queue, ids=[failed[0]["messageId"]], dry_run=True)
```

```ts [TypeScript]
import { inspect, replay } from "polytransit/admin";

const url = "amqp://ops:secret@broker:5672/";
const queue = "orders-service.orders.order-submitted._error";
const failed = await inspect(url, queue, { limit: 20 });
const report = await replay(url, queue, { ids: [failed[0].messageId!], dryRun: true });
```

```go [Go]
failed, err := polytransit.InspectFailed(ctx, url, queue, polytransit.AdminOptions{Limit: 20})
report, err := polytransit.ReplayFailed(ctx, url, queue, polytransit.AdminOptions{IDs: []string{failed[0].MessageID}, DryRun: true})
```

:::

## Access control

The tools speak AMQP with the credentials you give them. There is no HTTP endpoint and no unauthenticated mode. Create a dedicated RabbitMQ user for operators instead of reusing application credentials:

```bash
rabbitmqctl add_user ops '<password>'
# configure: nothing; write: the default exchange only (replay); read: the failure queues only
rabbitmqctl set_permissions -p / ops '^$' '^amq\.default$' '^.*\._(error|invalid)$'
```

Grant it only to people who may see failed-message metadata and re-inject messages. PolyTransit has no access control of its own for replay; the broker's permissions and its audit log are the control. A replayed message goes through the same consumer pipeline, so contract validation cannot be bypassed.

## Azure Service Bus and AWS SNS/SQS

::: warning Support
`polytransit-admin` reads RabbitMQ only, in all four SDKs. For the cloud transports, **all four SDKs** have a library (`AzureFailedMessageAdmin` and `AwsFailedMessageAdmin`, in Go `FailedMessageAdmin` in each adapter module: inspect, count, replay; `docs/feature-matrix.json`, row `admin`). Purge is not offered anywhere.
:::

Where failures sit:

| Transport | Failed messages | Reason |
| --- | --- | --- |
| Azure Service Bus | the entity's dead-letter queue (`<subscription>/$deadletterqueue` or `<queue>/$deadletterqueue`) | `fault` or `invalid`; the broker adds `MaxDeliveryCountExceeded` |
| AWS SNS/SQS | the parking queue `<queue>__dlq` | attribute `polytransit-parked-reason`: `fault`, `invalid` or `unrecognized`; none when SQS moved it after the receive count |

The library does what the tool does, with the cloud's own limits. Inspect and count never remove anything: Azure peeks the dead-letter queue, but SQS has no peek, so inspecting the parking queue receives the messages and gives them back at once and its counts are approximate. Replay sends each message back to the entity it came from (the queue, never the SNS topic, on AWS; the topic addressed to the failing application, on Azure events), keeps `x-message-id`, adds `x-replay-count`, `x-replayed-at` and `x-replayed-from`, removes the parked copy only after the broker accepted the copy, supports a dry run and a limit, and writes one audit line per message. The full operator recipe (rights, alerts, retention) is in [Failed messages on Azure and AWS](/operations/failed-messages-cloud); the API is in the implementation docs linked below.

**Azure Service Bus.** Inspect, count and a dry-run replay of the events `orders.placed` that the application `billing` failed on:

::: code-group

```csharp [.NET]
using PolyTransit.AzureServiceBus;
using PolyTransit.AzureServiceBus.Admin;

await using var admin = new AzureFailedMessageAdmin(new AzureServiceBusOptions { ConnectionString = conn }, Console.WriteLine);
foreach (var record in await admin.InspectEventsAsync("orders.placed", "billing"))
    Console.WriteLine($"{record.MessageId} {record.FailureStage} {record.NativeReason}");
var count = await admin.CountEventsAsync("orders.placed", "billing");           // count.Count, count.Exact, count.Method
var report = await admin.ReplayEventsAsync("orders.placed", "billing", new ReplayOptions(Limit: 5, DryRun: true));
```

```python [Python]
from polytransit.azure_servicebus import AzureServiceBusOptions
from polytransit.azure_servicebus_admin import AzureFailedMessageAdmin, ReplayOptions

async with AzureFailedMessageAdmin(AzureServiceBusOptions(connection_string=conn), audit=print) as admin:
    for record in await admin.inspect_events("orders.placed", "billing"):
        print(record.message_id, record.failure_stage, record.native_reason)
    count = await admin.count_events("orders.placed", "billing")             # count.count, count.exact, count.method
    await admin.replay_events("orders.placed", "billing", ReplayOptions(limit=5, dry_run=True))
```

```ts [TypeScript]
import { AzureFailedMessageAdmin } from "polytransit/azure-servicebus";

const admin = new AzureFailedMessageAdmin({ connectionString: conn }, console.log);
for (const record of await admin.inspectEvents("orders.placed", "billing"))
  console.log(record.messageId, record.failureStage, record.nativeReason);
const count = await admin.countEvents("orders.placed", "billing");           // count.count, count.exact, count.method
await admin.replayEvents("orders.placed", "billing", { limit: 5, dryRun: true });
await admin.close();
```

```go [Go]
import "github.com/tomlazelle/PolyTransitProject/go/azureservicebus"

admin, err := azureservicebus.NewFailedMessageAdmin(azureservicebus.Options{ConnectionString: conn}, func(line string) { log.Println(line) })
if err != nil { return err }
records, err := admin.InspectEvents(ctx, "orders.placed", "billing", azureservicebus.InspectOptions{})
for _, r := range records {
    fmt.Println(r.OriginalDestination, r.FailureStage, r.NativeReason)       // pointers: nil means the broker did not say
}
count, err := admin.CountEvents(ctx, "orders.placed", "billing", azureservicebus.DeadLetter)   // count.Count, count.Exact, count.Method
report, err := admin.ReplayEvents(ctx, "orders.placed", "billing", azureservicebus.ReplayOptions{Limit: 5, DryRun: true})
```

:::

**AWS SNS/SQS.** The same for the parking queue of the application `billing`:

::: code-group

```csharp [.NET]
using PolyTransit.AwsSnsSqs;
using PolyTransit.AwsSnsSqs.Admin;

using var admin = new AwsFailedMessageAdmin(new AwsSnsSqsOptions { Region = "eu-west-1" }, Console.WriteLine);
foreach (var record in await admin.InspectEventsAsync("orders.placed", "billing"))
    Console.WriteLine($"{record.MessageId} {record.FailureStage} {record.NativeReason}");
var count = await admin.CountEventsAsync("orders.placed", "billing");           // approximate: count.Exact is false
var report = await admin.ReplayEventsAsync("orders.placed", "billing", new ReplayOptions(Limit: 5, DryRun: true));
```

```python [Python]
from polytransit.aws_sns_sqs import AwsSnsSqsOptions
from polytransit.aws_sns_sqs_admin import AwsFailedMessageAdmin, ReplayOptions

async with AwsFailedMessageAdmin(AwsSnsSqsOptions(region="eu-west-1"), audit=print) as admin:
    for record in await admin.inspect_events("orders.placed", "billing"):
        print(record.message_id, record.failure_stage, record.native_reason)
    count = await admin.count_events("orders.placed", "billing")             # approximate: count.exact is False
    await admin.replay_events("orders.placed", "billing", ReplayOptions(limit=5, dry_run=True))
```

```ts [TypeScript]
import { AwsFailedMessageAdmin } from "polytransit/aws-sns-sqs";

const admin = new AwsFailedMessageAdmin({ region: "eu-west-1" }, console.log);
for (const record of await admin.inspectEvents("orders.placed", "billing"))
  console.log(record.messageId, record.failureStage, record.nativeReason);
const count = await admin.countEvents("orders.placed", "billing");           // approximate: count.exact is false
await admin.replayEvents("orders.placed", "billing", { limit: 5, dryRun: true });
await admin.close();
```

```go [Go]
import "github.com/tomlazelle/PolyTransitProject/go/awssnssqs"

admin, err := awssnssqs.NewFailedMessageAdmin(ctx, awssnssqs.Options{Region: "eu-west-1"}, func(line string) { log.Println(line) })
if err != nil { return err }
records, err := admin.InspectEvents(ctx, "orders.placed", "billing", awssnssqs.InspectOptions{})
count, err := admin.CountEvents(ctx, "orders.placed", "billing")             // approximate: count.Exact is false
report, err := admin.ReplayEvents(ctx, "orders.placed", "billing", awssnssqs.ReplayOptions{Limit: 5, DryRun: true})
```

:::

The recipe behind the library is the same idea in any language: send the parked body and headers again to the same entity (the queue, not the SNS topic, on AWS) with the same `x-message-id`, minus the retry and failure properties, and remove the parked copy only after the send succeeded. Do not replay in bulk before the cause is fixed: the messages park again. The full steps and a .NET sample are in the implementation docs linked below. The permissions a replay identity needs are *Listen* on the dead-letter queue and *Send* on the entity (Azure), or `sqs:ReceiveMessage` and `DeleteMessage` on the parking queue plus `sqs:SendMessage` on the queue (AWS).

## Next

- [Retries and error queues](/guide/error-handling)
- [Idempotent consumers](/guide/idempotency)
- [Running in production](/operations/running)

## Going deeper

- [Replay audit and message identity](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/transports.md)
- [Azure Service Bus operations](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus.md)
- [AWS SNS/SQS operations](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs.md)
- [Protocol, section 6.4: replay metadata](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/protocol.md)
