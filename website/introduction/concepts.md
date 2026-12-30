# Core concepts

After this page you can read any other page in the site: you know what a contract, registry, envelope, application name and settlement are.

## The pieces

```text
 contracts/orders/order-submitted/1.0.json      (JSON Schema, reviewed in a pull request)
              │  registered by CI
              ▼
      Contract Registry  ◀── read once at startup ── every service
                                                          │
   publish("orders.order-submitted", payload)             │
      1. validate payload against the contract            │
      2. wrap in the envelope                             ▼
      3. send, wait for broker confirm      broker ──▶ queue "<app>.orders.order-submitted"
                                                          │
                                           4. validate again, then run your handler
                                              ok ──▶ ack      throws ──▶ retry ──▶ <queue>._error
                                              invalid ──▶ <queue>._invalid
```

## Contract

A contract is a JSON Schema file identified as `name:version`, for example `orders.order-submitted:1.0`. The name is lowercase,
`<domain>.<message-name>`; the version is dotted numeric. A published `(name, version)` is immutable: you change a message by adding a
new version. Files live in `contracts/<domain>/<name>/<version>.json`. See [Defining contracts](/guide/contracts) and
[Versioning](/guide/versioning).

## Registry

The Contract Registry stores the canonical schemas. Services only read it, once, at startup. A service that declares a contract the
registry does not have fails startup naming it. Locally the registry seeds everything in `contracts/`; in a real system CI registers
contracts ([Contract lifecycle](/tooling/contract-lifecycle)). See [Contract registry](/operations/registry).

## Validation

Validation is always local: the SDK validates against its copy of the schema before publishing and before running your handler. Without
a registered contract there is no validation; you can opt out per contract explicitly (see the [quickstart](/getting-started/quickstart#without-a-registered-contract)).
Details in [Validation](/guide/validation).

## Envelope

Every message body is a JSON envelope around your payload. Your handler normally sees only the payload plus a few context fields.

```json
{
  "messageId": "a55d10e8-c722-41e8-970a-4e693640ce3d",
  "messageType": "orders.order-submitted",
  "contractVersion": "1.0",
  "timestamp": "2026-10-02T20:30:00Z",
  "correlationId": null,
  "causationId": null,
  "source": "sample-producer",
  "payload": { "orderId": "f779d3b7-7792-4e25-b93f-90eac0658ef4", "total": 125.50, "submittedAt": "2026-10-02T20:30:00Z" }
}
```

`source` is the publishing application's name, which is what the quickstart handlers print. `messageId` is what consumers deduplicate on.

## Event, command, request/response

| Kind | Sent with | Delivered to | Use it for |
| --- | --- | --- | --- |
| Event | `publish` | every application that consumes the contract (one queue each) | "something happened" |
| Command | `send` to an endpoint | exactly one worker of the named application | "do this" |
| Request/response | `request` to an endpoint | one worker, which replies to the caller | "do this and tell me the result" |

A command to an endpoint that does not exist fails with `EndpointNotFound` and is never silently dropped. See [Publishing events](/guide/publishing),
[Commands](/guide/commands) and [Request and response](/guide/request-response).

## Application name and queues

Every application has an **application name** (for example `order-service`). It names its queues on RabbitMQ:

| Queue | Name |
| --- | --- |
| Event queue | `<application>.<contract-name>` |
| Invalid | `<application>.<contract-name>._invalid` |
| Error | `<application>.<contract-name>._error` |
| Command | `<endpoint>.<contract-name>._command` |

Each consuming application gets its own copy of every event. Two processes that share an application name compete for one queue, which
is how you scale out a consumer. Two different services must not share a name. See [RabbitMQ: queues and topology](/transports/rabbitmq-topology) and [Topology](/operations/topology).

## Settlement

When your handler finishes, the SDK settles the message. A handler returns normally or throws, and the runtime turns that into one of
these outcomes, which each broker adapter maps onto its own operation:

| Outcome | Meaning |
| --- | --- |
| Ack | processed successfully |
| Retry | the handler failed: redeliver after a growing delay |
| Defer | not processed because another worker holds it: redeliver without counting an attempt |
| Invalid | failed the contract or protocol: preserved in the invalid store |
| Fault | attempts exhausted: moved to the error store |
| Discard | dropped |

You normally never choose these directly: throw to retry, and after the maximum attempts the message lands in `<queue>._error`. See
[Retries and error queues](/guide/error-handling).

## Next

- [How it compares](/introduction/comparison)
- [Quickstart](/getting-started/quickstart)
- [Defining contracts](/guide/contracts)

## Going deeper

- [Wire protocol](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/protocol.md)
- [Delivery semantics](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/delivery-semantics.md)
- [Transports and settlement](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/transports.md#settlement)
