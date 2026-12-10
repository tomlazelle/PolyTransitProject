# ADR 005: Queue-type policies

Status: accepted (PT-401)

## Context

Every queue the SDKs declare (consumer, invalid, error) has been a classic durable queue, and only the retry wait queues are quorum queues
([ADR 001](001-delayed-retry-topology.md)). Operators running a RabbitMQ cluster want replicated consumer queues; operators running a single node, or an
existing deployment, must not be surprised. A queue's type cannot be changed by redeclaring it: the broker answers `406 PRECONDITION_FAILED` and closes the channel.

## Decision

* One setting, **queue type**, with two named policies: `classic` (default) and `quorum`. A per-contract override map takes precedence over the default.
  Exact lower-case names; anything else fails startup.
* The policy applies to the **consumer, invalid and error queues** (events and commands). Retry wait queues are always quorum and unaffected.
* `classic` declares **no `x-queue-type`**, byte-for-byte what earlier versions declared, so upgrading never changes an existing queue and the broker's
  own default type still applies. `quorum` declares `x-queue-type=quorum`.
* **Never mutate, never delete.** The SDK does not delete, purge, re-create or alter an existing queue. A mismatch is surfaced as a dedicated, non-retried
  startup error (`TopologyConflictException` / `TopologyConflictError`) naming the queue, the requested policy and the manual migration path.
* **Validation before any declaration:** prefetch is an integer 1-65535 (0 means unlimited in AMQP and is refused); .NET concurrency is at least 1 and
  not above prefetch (extra workers would never receive a message); queue types are validated; conformance vectors in `conformance/topology/queue-policy.json`.

## Not in scope

Stream queues, per-queue `x-delivery-limit`, replication factor and leader placement. These are broker-side concerns better set with RabbitMQ policies
(`rabbitmqctl set_policy`), which apply to existing queues without redeclaration. See [topology.md](https://github.com/tomlazelle/PolyTransitProject/wiki/Topology).

## Consequences

Switching a deployed queue to quorum is a deliberate migration, not a config flip. The error text says so. The policy is protocol-visible only as queue
arguments, so SDKs of different languages interoperate on one broker as long as they agree on the type of each queue name.
