# RabbitMQ: queues and topology

You can predict every exchange and queue PolyTransit creates on RabbitMQ, see when each one is created, find the queue a failed message sits in, choose the queue type, and change it safely later. For the connection settings see [RabbitMQ](/transports/rabbitmq). For the other transports see [Azure Service Bus](/transports/azure-service-bus#how-names-map) and [AWS SNS/SQS](/transports/aws-sns-sqs#how-names-map).

## At a glance

- **One queue per application and contract:** `<application>.<contract-name>`. The contract is part of the queue name; there is no queue per domain or per application.
- **Created for you:** the SDK declares its exchanges and queues when it starts. There is nothing to provision first.
- **Predictable names:** exchange `message.<contract>`, queue `<application>.<contract>` and `._error`, `._invalid` and retry wait queues.
- **Durable and never deleted:** the SDK never deletes, purges or alters a queue.
- **Queue type is configurable:** `classic` (default) or `quorum`, globally or per contract; retry wait queues are always quorum.
- **Conflicts fail fast:** a configured type that differs from an existing queue stops startup and modifies nothing.
- **Checked before connecting:** prefetch and concurrency settings are validated at startup, before any broker connection.

## One queue per application and contract

Each consuming application owns one queue for every contract it consumes. The queue name is the application name, a dot, and the full contract name. Contract names are dotted too, so a queue such as `commerce-accounting.commerce.procurement.supplier-invoice-received` is the application `commerce-accounting` consuming the contract `commerce.procurement.supplier-invoice-received`. The dots inside a contract name are only part of its name: a queue named `commerce-accounting.commerce.procurement` that takes every procurement contract does not exist.

One queue per contract keeps each contract's failures, retries and duplicate checks separate: a poison message in one contract fills that contract's `._error` queue and cannot hold up another contract, and the consumer on a queue validates against exactly one schema.

Every application gets its own copy of each event. Workers that share an application name compete for that one queue.

## Names

For the contract `orders.order-submitted` consumed by the application `billing`:

| Object | Name | Notes |
| --- | --- | --- |
| Exchange | `message.orders.order-submitted` | durable fanout; shared by all versions of the contract |
| Consumer queue | `billing.orders.order-submitted` | durable; bound to the exchange |
| Invalid queue | `billing.orders.order-submitted._invalid` | messages that broke the contract |
| Error queue | `billing.orders.order-submitted._error` | messages whose handler kept failing |
| Retry wait queue | `billing.orders.order-submitted._retry.<delay-ms>` | always quorum; one per distinct retry delay |

A command to the endpoint `billing` uses `billing.orders.cancel-order._command`. It is not bound to an exchange; the sender publishes to the default exchange with the queue name as the routing key. Its `_invalid`, `_error` and `_retry` queues are named from it by the same rules.

Request and response adds one exclusive, non-durable reply queue per process, named `<application>._reply.<32 hex>`. It disappears with the connection. The registry can also announce new contracts on a durable fanout exchange named `polytransit.contracts`.

## When each one is created

You do not create these by hand. The SDK declares them, and declaring a queue that already exists with the same settings changes nothing.

| Who | When | What it declares |
| --- | --- | --- |
| A publisher of events | at start for the contracts it declares it publishes, otherwise on the first publish of a contract | the exchange `message.<contract>` |
| A consumer of events | at start, before any consumer begins | the exchange, the queue `<application>.<contract>` bound to it, `._invalid`, `._error`, and one `._retry.<ms>` queue per distinct retry delay |
| A consumer of commands | at start | the queue `<endpoint>.<contract>._command`, bound to nothing, with its `._invalid`, `._error` and retry queues |
| A requesting process | on its first request | one exclusive reply queue, removed when the connection closes |

Sending a command declares nothing: the receiving application declares its command queue when it starts. Startup is all-or-nothing: every queue is declared before any consumer starts. After a reconnect the SDK declares them again.

## Queue lifecycle

All queues are durable, not exclusive, not auto-delete and have no expiry. The SDK never deletes, purges or alters a queue. Queues outlive the application: remove the ones you no longer need yourself. The reply queues are the one exception.

## Permissions

The RabbitMQ user an application runs as needs configure, write and read rights on the names above. A dedicated operator user for [replaying failures](/operations/replay) needs far less.

## Choosing a queue type

| | `classic` (default) | `quorum` |
| --- | --- | --- |
| Replicated across nodes | No | Yes (survives a minority of node failures) |
| Throughput and latency | Higher throughput, lower latency | Lower throughput, higher latency |
| Single node | Fine | Works, no availability gain |

`classic` declares no queue type, so the broker's default applies. An upgrade never changes an existing deployment. Use `quorum` for the consumer, invalid and error queues when messages must survive node loss and you run at least three nodes. Retry wait queues are always quorum.

::: code-group

```csharp [.NET]
options.UseRabbitMq(r =>
{
    r.QueueType = "quorum";
    r.ContractQueueTypes["orders.order-submitted"] = "quorum";
});
```

```python [Python]
Messaging("billing", amqp_url=url, queue_type="quorum",
          contract_queue_types={"orders.order-submitted": "quorum"})
```

```ts [TypeScript]
new Messaging({ applicationName: "billing", amqpUrl: url, queueType: "quorum",
                contractQueueTypes: { "orders.order-submitted": "quorum" } });
```

```go [Go]
polytransit.Config{ApplicationName: "billing", AMQPURL: url, QueueType: "quorum",
    ContractQueueTypes: map[string]string{"orders.order-submitted": "quorum"}}
```

:::

Only `classic` and `quorum`, exactly in lower case, are accepted. Override keys must be the lower-case contract name. Bad values fail startup before anything is declared. Replication factor and delivery limits are broker settings: set them with RabbitMQ policies, which also apply to existing queues.

In .NET these values can also come from configuration: `Messaging:RabbitMq:QueueType` and `:ContractQueueTypes:<contract>`. Dots and hyphens are awkward in environment variable names, so set per-contract overrides in appsettings or code.

## Changing the type of an existing queue

A queue's type cannot change in place. If the configured type differs from the existing queue, startup fails with a topology conflict error that names the queue. It is not retried and nothing is modified. In .NET, startup throws `MessagingInitializationException` and the topology conflict is its inner exception; Python and TypeScript throw `TopologyConflictError` directly.

Either configure the type the queue already has, or migrate it:

1. Stop the consumers of the queue.
2. Declare a new queue under a temporary name with the target type and copy the messages across (RabbitMQ shovel plugin or a one-off consumer).
3. Delete the old queue, create it again under the real name with the target type, and shovel back.
4. Start the application with the new setting.

Commands and events use different queue names for the same contract, so you can migrate them independently.

::: warning Support
After a reconnect the queues are declared again. If someone recreated a queue with a different type while the service runs, the re-declaration conflicts. Only TypeScript then reports `isReady === false`. In .NET and Python the failure shows only in the library's reconnect logging and readiness can still read true while that queue has no consumer. Alert on the logged error.
:::

## Prefetch and concurrency checks

Startup validates these before any broker connection:

- Prefetch is an integer from 1 to 65535. `0` means unlimited in AMQP and is refused.
- In .NET, `ConsumerConcurrency` is at least 1 and not more than `PrefetchCount`.
- A per-contract override for a contract the application does not consume is not an error, but logs a warning (usually a typo).


## Next

- [RabbitMQ](/transports/rabbitmq)
- [Inspecting and replaying failures](/operations/replay)
- [Retries and error queues](/guide/error-handling)

## Going deeper

- [Protocol, section 4](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/protocol.md)
- [Queue topology policies (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Topology)
