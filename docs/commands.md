# Commands: point-to-point messages to a named endpoint

An **event** is published to everyone who subscribed; a **command** is sent to one logical endpoint and handled by exactly one of
its workers. Both use the same contracts, envelope, validation, retry, error queue and tracing. The decision and the broker
details are in [ADR 002](adr/002-command-routing.md).

| | Event (`publish` / `consumes`) | Command (`send` / `handles`) |
| --- | --- | --- |
| Addressed to | Whoever subscribed to the contract | One endpoint: an application name |
| Who processes it | Every subscribing application, once each | One worker of the endpoint |
| Workers of one application | Compete for that application's copy | Compete for the command |
| Nobody there | Silently dropped (opt in to an error with `fail_on_unroutable`) | **Always an error**: `EndpointNotFound` |
| Exchange / queue | `message.<contract>` fan-out, `<app>.<contract>` | default exchange, `<endpoint>.<contract>._command` |
| Extra headers | none | `x-message-kind: command`, `x-endpoint` |
| Delivery | At-least-once, confirmed | At-least-once, confirmed, mandatory |

## Addressing

The endpoint is the receiving application's name (`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`). Its command queue for contract `C` is
`<endpoint>.C._command`, with `._invalid`, `._error` and `._retry.<ms>` queues derived from that name as for any consumer queue.
Vectors: `conformance/commands/addressing.json`.

## Sending

Validate locally, build the canonical envelope (`source` = the sender), publish persistent, confirmed and mandatory to the default
exchange with routing key `<endpoint>.C._command`. The outcomes are `publish`'s ([delivery-semantics.md](delivery-semantics.md))
plus one: **endpoint not found**, a kind of *unroutable*, when the broker returns the message because that queue does not exist
(no worker of the endpoint has ever started). Correlation and causation are filled in exactly as for events
([observability.md](https://github.com/tomlazelle/PolyTransitProject/wiki/Observability)); the span is named `<contract> send`.

## Receiving

Register a command handler. At start the SDK declares the command queue and its invalid / error / retry queues and consumes from
it; it never binds to the event exchange. Run as many workers as you like with the same application name: each command goes to
one of them. A message type is registered as an event consumer *or* a command handler in one application, not both.

## Per language

| | .NET | Python | TypeScript |
| --- | --- | --- | --- |
| Declare sender | `options.AddCommandSender<T>()` | `m.sends("c:1.0")` | `m.sends("c:1.0")` |
| Send | `ICommandSender.SendAsync(endpoint, command)` | `await m.send("c", "endpoint", payload)` | `await m.send("c", "endpoint", payload)` |
| Handle | `options.AddCommandHandler<T, THandler>()` | `m.handles("c:1.0", handler)` | `m.handles("c:1.0", handler)` |
| Missing endpoint | `EndpointNotFoundException` | `EndpointNotFoundError` | `EndpointNotFoundError` |

## Notes

- **Reserved names.** An endpoint may not start with `amq.` (any case): RabbitMQ reserves that prefix and refuses to declare such a queue.
- **Queue-name ambiguity.** The queue is `<endpoint>.<contract>._command` and both parts may contain dots, so endpoint `a.b` with contract `c.d`
  and endpoint `a` with contract `b.c.d` share a queue. Choose endpoint names that are not dotted prefixes of one another, or avoid dots in them.
- **.NET API change.** `UnroutableMessageException` is no longer `sealed`; `EndpointNotFoundException` derives from it. An existing
  `catch (UnroutableMessageException)` now also catches a missing command endpoint; catch `EndpointNotFoundException` first to tell them apart.
- **.NET transports.** A transport must implement `ICommandTransport` to carry commands; the runtime refuses to start (and `SendAsync` throws) otherwise,
  so a transport that ignores `Endpoint` / `IsCommand` can never turn a command into a fan-out event.
