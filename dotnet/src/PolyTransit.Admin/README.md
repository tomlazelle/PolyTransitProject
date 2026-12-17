# PolyTransit.Admin

The `polytransit-admin` operator tool for PolyTransit on RabbitMQ: inspect and replay the `_error` and `_invalid` queues.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); APIs can still change before 1.0.

## About PolyTransit

[PolyTransit](https://github.com/tomlazelle/PolyTransitProject) is a language-neutral, contract-first messaging SDK for .NET, Python, TypeScript and Go: RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports. Messages are defined by JSON Schema contracts held in a Contract Registry, so a message published from one language is validated and consumed by any other.

## What this package is for

When a handler keeps failing, its message ends in `<queue>._error`; a message that breaks its contract ends in `<queue>._invalid`. After you fix the cause, this tool lists those messages and moves them back to the queue they failed in. It is a .NET tool, so it needs the .NET SDK or runtime on the machine that runs it.

## Requirements

- Runtime: .NET 10 (`net10.0`).
- A RabbitMQ broker whose `_error` and `_invalid` queues you want to inspect or replay, installed as a .NET tool (the .NET SDK or runtime).
- Guide: [Replay and the error queues](https://tomlazelle.github.io/PolyTransitProject/operations/replay).

## Install

```bash
dotnet tool install --global PolyTransit.Admin --prerelease
```

## Quick start

```bash
# the broker URL defaults to $POLYTRANSIT_AMQP_URL
polytransit-admin --amqp-url amqp://guest:guest@localhost:5672/ inspect order-consumer.orders.order-submitted._error --limit 20
polytransit-admin --amqp-url amqp://guest:guest@localhost:5672/ replay order-consumer.orders.order-submitted._error --dry-run
polytransit-admin --amqp-url amqp://guest:guest@localhost:5672/ replay order-consumer.orders.order-submitted._error --id <message-id>
```

## Good to know

- `inspect` prints headers and, with `--show-payload`, the body; `replay` takes `--id` (repeatable) and `--limit`, and `--dry-run` shows what would be replayed without moving anything.
- The queue name must end in `._error` or `._invalid`.

## Documentation

- [Replay and the error queues](https://tomlazelle.github.io/PolyTransitProject/operations/replay)
- [Getting started](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation)
- [Source and issues](https://github.com/tomlazelle/PolyTransitProject)

## License

Apache-2.0. Copyright (c) PolyTransit contributors.
