# Queue topology policies

Decision record: [ADR 005](adr/005-queue-policies.md). Names and properties of every object: [protocol section 4](protocol.md).

## Choosing a queue type

| | `classic` (default) | `quorum` |
| --- | --- | --- |
| Replicated across nodes | No | Yes (Raft; survives a minority of node failures) |
| Throughput / latency | Higher / lower | Lower / higher (every write is replicated and fsynced) |
| Behaviour on a single node | Fine | Works, but gives no availability gain |
| Declared argument | none | `x-queue-type=quorum` |

Use `quorum` for the consumer, invalid and error queues when messages must survive the loss of a broker node and you run at least three nodes. Keep
`classic` for single-node brokers, development and very high-throughput, loss-tolerant workloads. Retry wait queues are always quorum
([ADR 001](adr/001-delayed-retry-topology.md)). Measure before choosing: [PT-402](ROADMAP.md) adds a benchmark harness for this trade-off.

Replication factor, leader placement and delivery limits are broker settings; set them with RabbitMQ policies (they also apply to queues that already
exist), for example `rabbitmqctl set_policy pt-quorum "^orders-service\." '{"quorum-initial-group-size":3}' --apply-to queues`.

## Configuring it

| SDK | Default | Per contract |
| --- | --- | --- |
| .NET | `UseRabbitMq(r => r.QueueType = "quorum")` | `r.ContractQueueTypes["orders.order-submitted"] = "quorum"` |
| Python | `Messaging(..., queue_type="quorum")` | `contract_queue_types={"orders.order-submitted": "quorum"}` |
| TypeScript | `new Messaging({ ..., queueType: "quorum" })` | `contractQueueTypes: { "orders.order-submitted": "quorum" }` |

Only `classic` and `quorum` (exact, lower case) are accepted.

## Validation

Checked at construction (Python, TypeScript) or before the first queue is declared (.NET); a bad value fails startup and nothing is declared:

* **Prefetch**: an integer from 1 to 65535. 0 means "unlimited" in AMQP and is refused.
* **.NET `ConsumerConcurrency`**: at least 1 and not more than `PrefetchCount`.
* **Queue type** and every per-contract override: `classic` or `quorum`.

**Upgrade note.** Earlier versions accepted a prefetch of 0 (unlimited), values above 65535 (silently wrapped or rejected by the broker) and, in .NET, a
`ConsumerConcurrency` above `PrefetchCount`. These now fail at startup with a clear message. Set `PrefetchCount` at least as high as `ConsumerConcurrency`.
An override for a contract the application does not consume is not an error, but logs a warning (it usually means a typo).

## Queue lifecycle

All queues are durable, not exclusive and not auto-delete, and carry no expiry. **The SDK never deletes, purges or alters a queue.** Queues outlive the
application; remove ones you no longer need yourself. (The per-process reply queues of request/response are the one exception: they are exclusive
and die with the connection, [ADR 003](adr/003-request-response.md).)

## Changing the type of an existing queue

A queue's type cannot be changed in place. If the configured policy differs from what already exists, startup fails with
`TopologyConflictException` (.NET) / `TopologyConflictError` (Python, TypeScript), which names the queue and is **not retried**. Nothing is modified.
Either configure the type the queue already has, or migrate it:

1. Stop the consumers of the queue (or accept that new messages keep arriving to the old queue until you switch).
2. Declare the new queue under a temporary name with the target type and copy messages across (the RabbitMQ shovel plugin, or a one-off consumer).
3. Delete the old queue, create the queue under the real name with the target type, and shovel back.
4. Start the application with the new policy.

Commands and events use different queue names for the same contract, so they can be migrated independently.

## Testing against replicated brokers

Policy behaviour (declared arguments, conflict errors, no mutation) is tested against a single RabbitMQ node, which accepts quorum queues. Behaviour under
node loss is the broker's and is not simulated here; to rehearse it, run the Compose stack with a three-node cluster and stop a node while publishing.
