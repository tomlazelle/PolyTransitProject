# ADR 002: Point-to-point commands to a named endpoint

Status: accepted (PT-301). Protocol impact: additive; protocol version stays `1`.

## Context

`publish` is publish/subscribe: every application that consumes a contract gets its own copy, and the sender neither knows nor
cares who. A **command** is the opposite: "do this", addressed to one logical service, processed by exactly one of that
service's workers, and an error if nobody could ever receive it. We need that without changing the envelope, the contract
rules or the retry / error-queue behaviour, and with routing values that mean the same in every SDK.

## Options

1. **A direct exchange per endpoint.** Needs an exchange the sender must be allowed to declare and the receiver to create;
   routing to a missing endpoint is silently dropped unless every send is `mandatory`, same as option 2 but with more objects.
2. **The default exchange, routing key = the endpoint's command queue (chosen).** The queue is the address. Nothing for the
   sender to declare or know beyond the name; a `mandatory` publish is *returned* by the broker when the queue does not exist,
   which is exactly "endpoint missing". Workers of one endpoint consume the same queue, so they compete.
3. **Reuse the event fan-out exchange with a routing header.** Every subscriber would receive every command and have to ignore
   it; "independent subscribers" and "one worker processes it" would both be false. Rejected.
4. **Share the event queue `<application>.<contract>` for commands.** A queue bound to the event exchange also receives events
   of that contract, and a stale binding survives a change of mind. Rejected: commands get their own queue.

## Decision

### Addressing

* A **logical endpoint** is the receiving application's name (`Messaging:ApplicationName`, `application_name`,
  `applicationName`): the same string already used in event queue names and the envelope `source`.
* An endpoint name matches `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`. Senders validate it before anything is sent; a receiver
  validates its own application name when it registers a command handler. `conformance/commands/addressing.json` pins this.
* The command queue for contract `C` at endpoint `E` is **`E.C._command`**. Its invalid, error and retry queues follow the
  existing rule applied to that name: `E.C._command._invalid`, `._error`, `._retry.<delay-ms>`.

### Sending

`send` (distinct from `publish`) validates the payload locally against the contract, wraps it in the unchanged canonical
envelope, and publishes **persistent, confirmed and mandatory** to the default exchange `""` with routing key `E.C._command`.
Headers are the event headers plus two:

| Header | Value |
| --- | --- |
| `x-message-kind` | `command` (absent on events) |
| `x-endpoint` | The destination endpoint `E` |

If the broker returns the message (the queue does not exist, because no worker of `E` has ever started and declared it) the
send fails with **endpoint not found**, a subtype of *unroutable*. Mandatory is not optional for commands: unlike an event
with no subscriber, a command to nowhere is a bug the caller must hear about. Every other outcome (not sent, rejected,
outcome unknown) is exactly the one `publish` reports.

A queue that exists keeps the command while every worker is down (it is durable); the sender is not told "no worker is
running", only that the endpoint was never created.

### Receiving

A worker registers a **command handler** for a contract. At start it declares the command queue, its invalid / error / retry
queues, consumes with the same prefetch, retry schedule, idempotency, contract-refresh and tracing behaviour as an event
consumer, and does **not** bind to the event exchange. Any number of workers sharing the application name consume the one
queue, so **each command goes to exactly one of them** (competing consumers). Applications that subscribe to the same
contract as an *event* have their own queues, receive nothing of this, and are unaffected.

One application registers a contract either as an event consumer or as a command handler, not both; the SDK rejects the
second registration at startup.

### What does not change

The envelope, contract validation, the invalid and error queues, replay (`x-original-queue` names the command queue), the
retry ladder, correlation / causation ([observability.md](https://github.com/tomlazelle/PolyTransitProject/wiki/Observability)) and registry behaviour. `source` stays the sender.

## Consequences

* Commands and events have different, documented routing guarantees ([commands.md](../commands.md)).
* The first send to an endpoint that has never started fails; start the receiver once (or deploy it) first. A deployment that
  wants to create the queue earlier can start the receiver with no traffic.
* A receiver that scales to zero keeps its commands queued.
* No Contract Registry change: whether a contract is used as an event or a command is a property of the application, not the
  contract.
