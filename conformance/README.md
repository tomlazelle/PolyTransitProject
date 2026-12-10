# PolyTransit conformance suite

Language-neutral test vectors for protocol v1 (see [`docs/protocol.md`](../docs/protocol.md)). Every SDK, in any language,
must pass these. They are plain JSON so a runner is a few dozen lines in any language. The .NET runner is
[`ConformanceTests.cs`](../dotnet/tests/PolyTransit.Client.Tests/ConformanceTests.cs).

Contracts come from [`/contracts`](../contracts); the suite does not duplicate schemas.

## `inbound/*.json`: consumer pipeline

One file per case. The consumer under test handles `orders.order-submitted:1.0` only (loaded from
`contracts/orders/order-submitted/1.0.json`) and is given one delivery.

| Field | Meaning |
| --- | --- |
| `headers` | Transport headers (string values) of the delivery |
| `body` or `bodyText` | The message body: `body` is a JSON value sent as-is, `bodyText` is raw text (for malformed bodies) |
| `handler` | `ok` (handler succeeds) or `throws` (handler throws) |
| `maxAttempts` | Total attempts allowed before the error queue (default policy: 5) |
| `expect.disposition` | `ack`, `invalid` (to the invalid queue), `retry` (re-publish with `x-retry-count + 1`) or `fault` (to the error queue) |
| `expect.handlerCalled` | Whether application code ran. It must be `false` for every `invalid` case |
| `expect.errorPath` | Optional: some reported error path contains this text (a JSON path, or a header name for protocol errors) |

`x-retry-count` absent, unparseable or negative counts as `0`; attempt number = count + 1; the failure is a `fault` when
attempt >= `maxAttempts`.

## `payloads/*.json`: contract validation

`{ contract, schema, cases: [{ name, payload, valid }] }`. Validating `payload` against the contract's JSON Schema
(draft 2020-12, with `format` asserted) must give `valid`. This also pins the validator's behaviour for `format`,
`minimum` and `additionalProperties`.

## Adding a case

Add a file and run every SDK's suite. A new case that only one SDK passes is a protocol ambiguity: fix
`docs/protocol.md` first.

## `retry/` – the retry schedule

Each file gives a retry configuration, the expected action for every failed attempt (`retry` into the wait queue
`<queue><queueSuffix>` after `delayMs`, `retry-immediate` back onto the consumer queue, or `error-queue` once attempts are
exhausted), and `tiersMs`: the wait queues a consumer must declare at start. With jitter a retry waits either `delayMs` or half
of it (random < 0.5 picks the full delay); both values must be in `tiersMs`. Rounding is half-up. See
[ADR 001](../docs/adr/001-delayed-retry-topology.md).

## `compatibility/` – contract compatibility

`{ description, cases: [{ name, mode, previous, candidate, expect: { verdict, codes } }] }`. Comparing the two schemas under
`mode` (`backward`, `forward`, `full`) must give `verdict` (`compatible`, `incompatible`, `indeterminate`) and exactly the set
of finding `codes`. Only the Contract Registry decides compatibility; see [docs/compatibility.md](../docs/compatibility.md).

## `registry-auth/` – registry authorization

`decisions.json`: `{ cases: [{ name, token, request: { method, path, contract? }, expect: { status, visible? } }] }`. `token` is
`null` or `{ state, scope?, scp?, namespaces? }` (`state`: `valid`, `expired`, `wrongAudience`, `wrongKey` or `malformed`). A
registry with two seeded contracts (`orders.order-submitted:1.0`, `payments.payment-authorized:1.0`) must answer each request with
`status`; for lists, `visible` is the exact set of contract names returned. Only the registry implements this; see
[docs/registry-security.md](../docs/registry-security.md).

## `notifications/` – contract-change notifications

`parse.json`: `{ cases: [{ name, body | bodyText, expect: { result, event?, reasonContains? } }] }`. Parsing a notification body must
give `result` (`event`, `ignored` for an unknown `type`, or `invalid`); for `event`, `eventId`, `name`, `version` and `hash`
must match; an `invalid` result's reason mentions the offending field. `sequence.json`: `{ capacity, deliveries, delivered }`:
feeding the (already parsed) deliveries through a deduper that remembers the last `capacity` distinct event ids must hand the
handler exactly `delivered`, in order. See [Contract Notifications (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Notifications).

## `refresh/decisions.json` – runtime contract refresh

`{ cases: [{ name, identity, loadedHash, expectedHash?, body, expect: { outcome, reasonContains? } }] }`. `body` is what the registry
answered for `identity`; `loadedHash` is the hash of the entry already loaded (`null`: none); `expectedHash` is the hash a
notification announced. The decision (checked in this order: identity, schema type and version, hash form, notification hash, then
loaded-versus-registry, then compiling) must be `loaded`, `unchanged`, `conflict`, `rejected` or `invalidSchema`; everything but
`loaded` leaves the loaded set as it was. See [Contract Refresh (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Refresh).

## `tracing/` – trace context and correlation

`traceparent.json`: `{ cases: [{ name, header, valid, traceId?, parentId?, sampled? }] }`. Reading the `traceparent` header of a
delivery must give `valid`; a valid header yields a remote parent with that trace id, parent id and sampled flag, an invalid or
absent one is ignored (a new trace starts; the message is **not** rejected). `correlation.json`: `{ cases: [{ name, inbound,
explicit, expect }] }`: the `correlationId`/`causationId` a publish gets from the message being handled (`inbound`, or `null`) and
the caller's explicit values; empty strings mean "not set". See [Observability (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Observability).

## `requests/reply-address.json` – reply addresses

`{ reply_queue: [{ application, id, queue }], accept: [{ name, address, accept }] }`. The reply queue of a process is exactly `queue`
(`<application>._reply.<id>`, `id` = 32 lower-case hex characters); a responder may publish a reply to `address` only when `accept` is
true (anything that is not a well-formed, non-`amq.` reply queue must be refused). See [docs/request-response.md](../docs/request-response.md).

## `requests/failure-message.json` – failure message length

`{ cases: [{ name, length, unit, valid }] }`. The text is `unit` repeated `length` times; a failure message is valid when it has at most
1024 Unicode **code points** (so 1024 emoji pass although they are 2048 UTF-16 units). A caller that receives a longer one reports an invalid response.

## `commands/addressing.json` – command endpoints

`{ cases: [{ name, endpoint, contract, valid, queue? }] }`. A sender must refuse an `endpoint` that does not match
`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$` (a trailing newline does not match) and must refuse it before anything is sent; for a valid one the
command queue for `contract` is exactly `queue` (`<endpoint>.<contract>._command`). See [docs/commands.md](../docs/commands.md).

## `topology/queue-policy.json` – queue-type policy and prefetch

`{ queueTypes: [{ name, queueType, valid, arguments? }], prefetch: [{ name, value, valid }] }`. A valid `queueType` (`classic` or `quorum`, exact
lower case) declares the consumer, invalid and error queues with exactly `arguments` as x-arguments (classic declares none, so an upgrade never changes an
existing queue, and the broker's own default type applies); an invalid one must fail startup. A `prefetch` must be an integer 1-65535. See [Topology (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Topology).

## `codegen/` – generated models

Contracts, golden generator output per language, round-trip payloads and the schemas that must be refused. See
[Code Generation (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Code-Generation#conformance). The .NET generator test owns the golden files; every SDK suite loads them.
