# Messaging Protocol, version 1

This document is the wire contract. It is written so that a producer or consumer in **any** language can interoperate
with the .NET reference implementation without reading any .NET code. Nothing here depends on .NET types, assemblies,
namespaces or serializer metadata.

Three separate version dimensions exist and are unrelated:

| Dimension | Example | Where it lives |
| --- | --- | --- |
| Messaging **protocol** version | `1` | `x-messaging-protocol-version` header |
| Payload **contract** version | `orders.order-submitted:1.0` | envelope `messageType` + `contractVersion` |
| Contract content **hash** | `sha256:…` | Contract Registry only; never the semantic version |

## 1. Contract identity

`name:version`, for example `orders.order-submitted:1.0`.

* `name` — lowercase, `<domain>.<message-name>`, at least two dot-separated segments, each `[a-z][a-z0-9-]*`.
* `version` — dotted numeric, at least two parts (`1.0`, `2.3.1`).
* A published `(name, version)` is **immutable**. Any change to a payload contract requires a new version.

## 2. Message = transport headers + JSON envelope

### 2.1 Envelope (message body, UTF-8 JSON)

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

| Field | Required | Type | Notes |
| --- | --- | --- | --- |
| `messageId` | yes | UUID string | Unique per published message |
| `messageType` | yes | string | Contract **name** |
| `contractVersion` | yes | string | Contract **version** |
| `timestamp` | yes | RFC 3339 / ISO-8601 string | Producers write UTC with `Z`; consumers accept any offset |
| `source` | yes | non-empty string | Publishing application name |
| `payload` | yes | JSON value | Validated against the contract's JSON Schema |
| `correlationId`, `causationId` | no | non-empty string or `null` | Business correlation and the `messageId` of the causing message; never a trace id. See [observability.md](https://github.com/tomlazelle/PolyTransitProject/wiki/Observability) |

Consumers **ignore unknown envelope fields** (forward compatibility). The envelope is owned by this protocol; **never**
repeat envelope fields inside a payload schema.

### 2.2 Transport headers (RabbitMQ message headers, string values)

| Header | Required | Meaning |
| --- | --- | --- |
| `x-messaging-protocol-version` | **yes** | `1`. A consumer routes any other value to the invalid queue |
| `x-message-id`, `x-message-type`, `x-contract-version`, `x-source` | producers send | Diagnostics/routing copies of the envelope fields |
| `x-correlation-id`, `x-causation-id` | when set | Copies of the envelope fields |
| `x-message-kind`, `x-endpoint` | commands, requests, responses | `command`, `request` or `response`, and (not on a response) the destination endpoint; see the destination endpoint ([commands.md](commands.md)); absent on events |
| `x-reply-to`, `x-expires-at` | requests only | The caller's reply queue and the instant after which nobody waits ([request-response.md](request-response.md)) |
| `x-in-reply-to`, `x-reply-status` | responses only | The request's `messageId`, and `ok` or `error` |
| `traceparent`, `tracestate` | when a trace is active | W3C Trace Context, written by the producer when tracing is on. Optional, ignored when absent or invalid; it never makes a message invalid ([observability.md](https://github.com/tomlazelle/PolyTransitProject/wiki/Observability)) |

The **envelope is authoritative**; headers are conveniences. A producer must not add library-specific headers
(the reference implementation has a test asserting the exact header set). AMQP properties used: `content-type:
application/json`, `content-encoding: utf-8`, `delivery-mode: 2` (persistent), `message-id` = `messageId`.

## 3. JSON conventions

| Concern | Rule |
| --- | --- |
| Encoding | UTF-8 |
| Property names | `camelCase` |
| UUID | canonical lowercase string (`8-4-4-4-12`); consumers accept any case |
| Date/time | ISO-8601 / RFC 3339; UTC written as `…Z` |
| Decimal | JSON number (never a string) |
| Enum (`System` enums) | camelCase string |
| Enumeration class | its display name string |
| Null | written explicitly as `null` (never omitted) by the .NET serializer; schemas decide what is allowed |
| Type metadata | none. No `$type`, no assembly or namespace names, ever |

## 4. RabbitMQ topology

All names come from one function each in the reference implementation (`RabbitMqTopology`).

| Object | Name | Properties |
| --- | --- | --- |
| Exchange | `message.<contract-name>` | durable, **fanout**; shared by all versions of the contract |
| Consumer queue | `<application>.<contract-name>` | durable; bound to the exchange (routing key empty); `classic` (no `x-queue-type`) or `quorum` per the [queue policy](https://github.com/tomlazelle/PolyTransitProject/wiki/Topology) |
| Invalid queue | `<application>.<contract-name>._invalid` | durable; reached via the default exchange; queue policy as the consumer queue |
| Error queue | `<application>.<contract-name>._error` | durable; reached via the default exchange; queue policy as the consumer queue |
| Command queue | `<endpoint>.<contract-name>._command` | durable; **not** bound to any exchange; reached through the default exchange with the queue name as routing key ([ADR 002](adr/002-command-routing.md)). Its invalid, error and retry queues are named from it by the rules in this table |
| Retry wait queue | `<application>.<contract-name>._retry.<delay-ms>` | durable quorum queue, one per distinct retry delay; `x-dead-letter-strategy=at-least-once`, `x-overflow=reject-publish`, `x-message-ttl=<delay-ms>`, `x-dead-letter-exchange=""`, `x-dead-letter-routing-key=<consumer queue>`; declared by the consumer at start ([ADR 001](adr/001-delayed-retry-topology.md)) |

An existing queue is never deleted or altered; a declaration that conflicts with it (for example a different queue type) fails startup ([ADR 005](adr/005-queue-policies.md), [topology.md](https://github.com/tomlazelle/PolyTransitProject/wiki/Topology)).

Each consuming application owns one queue per contract it consumes, so every application receives its own copy of
each message (publish/subscribe). Two applications never compete for one queue unless they share an application name.

## 5. Producer obligations

1. Serialize the payload with the rules in section 3.
2. Validate those bytes against the contract's JSON Schema **locally**. If invalid, do **not** publish.
3. Wrap in the envelope; set headers (section 2.2); publish persistent to `message.<contract-name>` with an empty
   routing key, with publisher confirms.
4. Report the outcome faithfully. A publish **succeeds only when the broker confirms it**. Failures are distinguished as
   *not sent*, *rejected* (nack), *unroutable* (opt-in, see below) and *outcome unknown* (sent, no confirm: timeout or lost
   connection); an unknown outcome is never reported as success or as "not sent". An SDK that retries automatically must not
   claim exactly-once delivery. The user-facing contract is in [delivery-semantics.md](delivery-semantics.md).
5. Optionally, publish with the AMQP `mandatory` flag and report a returned (unroutable) message as an error. This changes
   nothing on the wire except that flag.

### 5.1 Commands (point-to-point)

A **command** is sent to one logical endpoint instead of published to subscribers ([commands.md](commands.md), [ADR 002](adr/002-command-routing.md)).
The producer obligations 1-4 above apply unchanged. Differences: the message goes **persistent, confirmed and `mandatory`** to the
default exchange `""` with routing key `<endpoint>.<contract-name>._command`; it carries the extra headers `x-message-kind: command` and
`x-endpoint: <endpoint>`; and a message the broker returns (the queue does not exist) is **endpoint not found**, a kind of
*unroutable*, never a success. An endpoint name matches `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$` (`conformance/commands`). A command
consumer follows section 6 on its command queue and does not bind to the event exchange; workers sharing an application name compete
for the queue, so each command is processed by one of them.

### 5.2 Requests and responses

A **request** is a command with `x-message-kind: request`, `x-reply-to: <application>._reply.<32 lower-case hex>` and `x-expires-at`,
and an AMQP `expiration` equal to the caller's timeout. The caller declares one exclusive, non-durable, auto-delete reply queue per
process and registers a pending entry (keyed by the request `messageId`) **before** sending. The responder publishes the **response**
(a message of the response contract, or the reserved `polytransit.error-response` with payload `{code, message}`) to the default exchange
with routing key `x-reply-to`, non-persistent and `mandatory`, with `x-message-kind: response`, `x-in-reply-to: <request messageId>`,
`x-reply-status: ok|error`, `causationId` = the request `messageId`. A responder replies only to an address matching
`^<endpoint>\._reply\.[0-9a-f]{32}\z` that is not `amq.`-prefixed (`conformance/requests/reply-address.json`). Full rules:
[request-response.md](request-response.md), [ADR 003](adr/003-request-response.md).

## 6. Consumer obligations

For each delivery, in order:

1. Require `x-messaging-protocol-version` = `1`.
2. Parse the envelope; require the required fields and types.
3. Require `messageType`/`contractVersion` to equal a contract this consumer **loaded at startup**. Unknown
   contracts or versions are **never** fetched, guessed or deserialized best-effort.
4. Validate `payload` against that contract's schema.
5. Deserialize to the application type, then invoke the handler.

Any failure in steps 1–5 means the message is **invalid**: the handler is not called.

An SDK may let an application opt out of steps 3's registry lookup and 4 for a contract it declares **unvalidated**: the contract is
then not loaded from the registry, any JSON payload passes step 4, and the envelope checks of steps 1–2 still apply. This is a local,
explicit choice and changes nothing on the wire; a consumer that does validate is not affected by how the producer was configured.

### 6.1 Acknowledgement semantics

| Situation | Action |
| --- | --- |
| Handler succeeds | ACK |
| Message invalid (protocol, envelope, unknown contract, schema, deserialization) | Publish a copy to the invalid queue (confirmed), **then** ACK the original. If the copy cannot be published, requeue the original (never lose it) |
| Handler throws, attempts remain | Publish a confirmed, **mandatory** copy to the retry wait queue for the schedule's delay (`<queue>._retry.<delay-ms>`) with `x-retry-count` incremented and `x-retry-reason`, `x-retry-timestamp`, `x-original-queue` set, broker `x-death*` headers removed, **then** ACK the original. The wait queue dead-letters the message back to the consumer queue after the delay. Default 5 attempts in total; delay = min(max, initial × factor^(n−1)), default 1 s × 2, cap 60 s, binary jitter; an initial delay of 0 sends the copy straight back to the consumer queue. If the copy cannot be confirmed, requeue the original after a short pause (ADR 001) |
| Handler throws, attempts exhausted | Publish a confirmed copy to the **error queue**, **then** ACK the original (section 6.3) |
| Handler throws, discard policy | NACK without requeue (drop) |

Invalid messages are never requeued to the main queue, so a poison message cannot loop.

Attempt counting travels with the message, not in the consumer's memory: a consumer reads `x-retry-count` (absent or
unparseable means `0`), so any consumer instance, in any language, continues the same count.

Retries do not preserve ordering: a retried message re-enters the queue behind messages that arrived while it waited.

### 6.2 Invalid-queue message format

The body and all original headers are preserved byte-for-byte. Added headers:

| Header | Value |
| --- | --- |
| `x-invalid-reason` | Human-readable reason |
| `x-invalid-errors` | JSON array of `{ "path": "$.orderId", "message": "…" }` |
| `x-invalid-timestamp` | ISO-8601 failure time |
| `x-invalid-consumer` | Consuming application name |
| `x-original-queue` | The consumer queue it came from |

### 6.3 Error-queue message format

A message whose handler kept throwing (a *consumer* fault, not a contract fault) is preserved the same way: body and all
original headers untouched, plus:

| Header | Value |
| --- | --- |
| `x-retry-count` | Retries performed (attempts − 1) |
| `x-error-reason` | Human-readable reason, naming the consumer and attempt |
| `x-error-timestamp` | ISO-8601 failure time |
| `x-error-consumer` | Consuming application name |
| `x-retry-reason`, `x-retry-timestamp` | Reason and time of the last retry (absent if the first attempt was also the last) |
| `x-original-queue` | The consumer queue it came from |

### 6.4 Replay metadata (operator tools)

Replaying a message from `_error` or `_invalid` ([operations.md](https://github.com/tomlazelle/PolyTransitProject/wiki/Operations)) republishes it, confirmed, to the queue named by
`x-original-queue` (the source queue name without its `._error` / `._invalid` suffix if the header is absent) **before** removing
the original. The message id and all other headers are kept; `x-error-*`, `x-invalid-*`, `x-retry-*` and `x-death*` are removed
(the retry counter resets, so the message gets its full attempts); these are added:

| Header | Value |
| --- | --- |
| `x-replay-count` | Number of times the message was replayed (previous + 1) |
| `x-replayed-at` | ISO-8601 replay time |
| `x-replayed-from` | The error or invalid queue it was replayed from |

### 6.5 Idempotency (optional, no wire change)

A consumer may suppress duplicate execution by remembering the envelope `messageId` per consumer queue before running the
handler ([idempotency.md](idempotency.md)). Nothing is added to the wire. A claim is released when the handler fails, so retry,
`_error` and replay behave exactly as above; a message id that was processed successfully is acknowledged without running the handler, and a message another worker still holds is parked in a retry wait queue again with its `x-retry-count` unchanged (no attempt is spent).

## 7. Operational behaviour

These are protocol-level expectations so that SDKs behave the same way, not implementation details.

* **Connection loss.** Reconnect automatically and restore topology and consumers. While the connection is down, a
  producer **fails publishes immediately** (it does not buffer silently), and a publish that was in flight when the
  connection died fails promptly rather than waiting out the confirm timeout. Anything not acknowledged is redelivered
  by the broker after recovery (at-least-once). Readiness reports *not ready* while disconnected.
* **Startup.** Fetch contracts and connect; if a dependency is merely unreachable, an SDK may retry within a configured
  window (exponential backoff with jitter), but a missing contract or an invalid schema fails immediately. The default is
  to fail fast.
* **Shutdown.** Stop taking new deliveries, let in-flight handlers finish (bounded by a timeout), then close. Handlers
  still running at the timeout are cancelled; their messages are unacknowledged and so are redelivered.

## 8. Contract Registry HTTP API

| Method & path | Purpose | Responses |
| --- | --- | --- |
| `GET /contracts/{name}/{version}` | Fetch one contract | `200`, `404`, `400` |
| `GET /contracts` | List all contracts | `200` |
| `POST /contracts` (`?dryRun=true` stores nothing: `200 {dryRun, outcome: created\|alreadyRegistered, hash}` instead of `201`) | Register a contract | `201` created (body includes `hash`, `Location` header); `200` identical content already registered (idempotent); `409` same `(name, version)` with different content (immutable), or (when compatibility is enforced) an incompatible new version, with `code: incompatible-contract` and a structured `compatibility` report; `400` validation problem (`errors.contract` lists every reason); `401` no or invalid token; `403` token lacks `contracts:publish` or the namespace. A dry run answers every case exactly as publication does, except that it returns `200` instead of `201` and stores nothing |
| `POST /contracts/{name}/compatibility` | Non-mutating compatibility check of a candidate schema ([docs/compatibility.md](compatibility.md)) | `200` report; `404` nothing to compare with; `400` |
| `GET /contracts/{name}/{version}/example` | A verified sample payload built from the schema ([Contract Catalog (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Catalog)) | `200`, `404`, `400` |
| `GET /contracts/{name}/changes` | Every version with the changes and compatibility output from the previous one | `200`, `404` |
| `GET /health` | Liveness | `200` |

Contract body:

```json
{ "name": "orders.order-submitted", "version": "1.0", "schemaType": "json-schema",
  "schemaVersion": "2020-12", "schema": { }, "hash": "sha256:…" }
```

**Authentication.** A registry may require `Authorization: Bearer <JWT>`; an SDK sends a configured token with each request.
`401` means the token is missing, malformed, expired or not valid for the registry; `403` means it lacks the scope
(`contracts:read`, `contracts:publish`, `contracts:manage`) or the contract's namespace (the name before the first dot). Neither is
retried at startup, and no message or log carries the token. See [registry-security.md](registry-security.md).

Clients fetch the contracts they declare **once at startup**, compile validators, and cache them. The registry is never
called per message. Only `json-schema` / `2020-12` is supported in protocol v1.

### Hash

`hash = "sha256:" + hex(SHA-256(UTF-8(canonical)))`, where `canonical` is the schema with object keys sorted by ordinal
(UTF-16 code-unit) order, no insignificant whitespace, arrays in original order, and number text preserved as written
(`1.0` and `1` differ). Strings are written literally (only quotes, backslashes and control characters are escaped).
This is close to, but **not identical to**, RFC 8785; treat the hash as an opaque content identity, not something to
recompute for validation.


### 8.1 Contract notifications

After a successful registration the registry may announce it on the broker's control exchange `polytransit.contracts` (durable fanout):
a JSON body `{eventId, type: "contract.published", name, version, hash, publishedAt}` that references the contract and never
carries the schema. Every running instance listens on its own exclusive queue. Notifications are best effort (duplicated, delayed,
reordered or lost), so a receiver deduplicates by `eventId` and reconciles with the registry. See
[contract-notifications.md](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Notifications) and [`conformance/notifications/`](../conformance/notifications).

### 8.2 Runtime contract refresh

A running SDK may add contracts after startup ([contract-refresh.md](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Refresh)). It fetches `name:version` from the registry,
requires the answer to be for that identity, `json-schema`/`2020-12`, with a valid `hash` (and, when triggered by a notification, the
announced one), compiles the schema, and only then adds it to the loaded set in one step. A version that is already loaded is never
changed: different registry content for it is a conflict and the loaded entry is kept. Concurrent refreshes of one contract share
one fetch. A message for a version that is not loaded is rejected as invalid unless the application explicitly configured it, in
which case it is retried (and ends in the error queue, never lost) until the version loads. Decisions are pinned by
[`conformance/refresh/`](../conformance/refresh).

## 9. Interoperability checklist for a new language

* [ ] Reads/writes the envelope exactly as in section 2.1, ignoring unknown fields.
* [ ] Sends/validates `x-messaging-protocol-version: 1`; sends no library-specific headers.
* [ ] Fetches contracts from the registry at startup; validates JSON Schema 2020-12 **with `format` assertion** (`uuid`, `date-time`).
* [ ] Uses the topology names in section 4.
* [ ] Implements the consumer pipeline and ACK rules of section 6, including `x-retry-count`, the delayed-retry wait queues (retry vectors in `conformance/retry`) and the error queue.
* [ ] Behaves as described in section 7 on connection loss, startup and shutdown.
* [ ] If it refreshes contracts at runtime, follows section 8.2 and passes `conformance/refresh`.
* [ ] Writes and reads `correlationId`/`causationId` and the W3C `traceparent` header as in [observability.md](https://github.com/tomlazelle/PolyTransitProject/wiki/Observability), and passes `conformance/tracing`.
* [ ] If it sends or handles commands, follows section 5.1 and passes `conformance/commands`.
* [ ] If it sends or handles requests, follows section 5.2 and passes `conformance/requests`.
