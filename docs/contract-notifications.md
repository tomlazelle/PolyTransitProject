# Contract-change notifications

When a contract version is published, the registry announces it on the broker, so running services can learn about it without
polling the registry or restarting. A notification is a **hint**: it tells a service *which* contract to look at, and the service
then asks the registry (the authority) for it. Runtime message validation stays local; nothing is fetched per message.

This is the signalling half of contract refresh. What a service does with a hint (fetch, verify, add the validator atomically) is
[contract-refresh.md](contract-refresh.md).

## The notification

Published to the durable **fanout** exchange **`polytransit.contracts`** (the control exchange), with an empty routing key.
Messages are transient (not persisted) and unconfirmed. Body, `application/json`:

```json
{ "eventId": "3f1c8d62-8b0e-4a53-9d0a-1c6d7e2b9f44", "type": "contract.published",
  "name": "orders.order-submitted", "version": "1.1",
  "hash": "sha256:9c1f…(64 hex digits)", "publishedAt": "2026-12-10T10:00:00.000Z" }
```

| Field | Meaning |
| --- | --- |
| `eventId` | UUID, unique per announcement. Receivers use it to drop duplicates |
| `type` | `contract.published`. A receiver **ignores** any other value (future event types) |
| `name`, `version` | The contract identity, as in `name:version` |
| `hash` | The registry's content hash of that version (`sha256:` + 64 lowercase hex digits). A receiver compares it with what it loads |
| `publishedAt` | RFC 3339 date-time the registry published it. An explicit offset (`Z` or `+hh:mm`) is required; a time without one is invalid |

It carries **references only**. It never contains the schema, so there is nothing to trust or to verify in the message itself: a
receiver always fetches the authoritative contract from the registry and checks its hash. Unknown extra fields are ignored; a
receiver never uses an embedded schema even if one were present. Conformance vectors:
[`conformance/notifications/`](../conformance/notifications).

## Delivery guarantees (there are few)

* **Every running instance gets its own copy.** Each instance declares its own exclusive, auto-delete queue
  (`<application>.contract-events.<random>`) bound to the exchange, so two replicas of the same application both receive every
  notification (nothing is shared or competes).
* **Best effort.** A notification may be **duplicated** (receivers drop repeats by `eventId`, remembering the last 1024), **delayed**,
  **reordered** (no ordering is promised: handle `2.0` before `1.0` if that is how they arrive; the hash identifies the content) or
  **lost** (a service that was down, reconnecting or not yet started never sees it).
* **Therefore reconcile.** Notifications can never be the only way a service learns of a contract. After every broker reconnect the
  SDK calls your resync handler so you can compare with the registry; a periodic reconciliation (PT-203) covers any other gap.
* **Publishing never blocks registration.** The registry announces after a successful publication, within a few seconds' budget, and a
  broker that is down never fails or delays the registration beyond that budget. A dry run, an idempotent repeat and a rejected
  registration announce nothing.

## Registry setup

Opt in by giving the registry a broker URL (absent means no announcements):

```
Notifications__AmqpUrl=amqp://user:password@rabbitmq:5672/
```

The connection is opened on first use and reconnects automatically. Keep the URL (it contains a password) in your secret store; the
registry never logs it. The broker account needs `configure`/`write` on `polytransit.contracts` only.

## Subscribing in the SDKs

Opt in per application; the handler receives the event, and the optional resync handler runs after each reconnect.

```csharp
options.UseRabbitMq();
options.UseContractNotifications(
    handler: (e, ct) => { /* e.Name, e.Version, e.Hash: fetch from the registry */ return Task.CompletedTask; },
    onResync: ct => Task.CompletedTask);            // reconcile with the registry after a reconnect
```

```python
m.on_contract_published(handler, on_resync)          # async callables; call before start()
```

```ts
m.onContractPublished(async (e) => { /* e.name, e.version, e.hash */ }, async () => { /* resync */ });   // before start()
```

A handler that throws is logged and does not affect the listener. Malformed bodies are logged and dropped.
