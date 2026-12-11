# Scheduling conformance

Language-neutral scenarios for the scheduling gateway's HTTP/JSON API v1 ([`dotnet/src/PolyTransit.SchedulingGateway/openapi.v1.json`](../../dotnet/src/PolyTransit.SchedulingGateway/openapi.v1.json),
[ADR 012](../../docs/adr/012-scheduling-gateway.md)). The .NET gateway runs every scenario against each backend (native PostgreSQL, Hangfire, Quartz)
in [`SchedulingGatewayTests.cs`](../../dotnet/tests/PolyTransit.IntegrationTests/SchedulingGatewayTests.cs). The Python, TypeScript and Go scheduling
clients must pass the same files: either against a running gateway, or by replaying each step's `request`/`expect` pair against a mock HTTP server and
checking that the client sends that request and parses that response. Plain JSON, so a runner is a few dozen lines in any language.

The scenarios assume a gateway that serves `orders.order-submitted:1.0` and `orders.order-cancelled:1.0` (contracts from [`/contracts`](../../contracts)) and
a caller allowed to use all of them (scopes `schedules:manage`, namespace `orders` or `*`).

## Scenario file

```json
{ "description": "...", "vars": { "due1": "now+3600s", "order": "uuid" }, "steps": [ { "name": "...", "request": {...}, "expect": {...}, "capture": {...} } ] }
```

| Field | Meaning |
| --- | --- |
| `vars` | Values created once per run. `now+Ns` / `now-Ns` is the current UTC instant moved by N seconds, rendered like every instant on the wire (`yyyy-MM-ddTHH:mm:ss.fffZ`, millisecond precision). `uuid` is a fresh UUID. Used as `{{name}}` in any string of a step |
| `steps[].request` | `method`, `path`, optional `body` (a JSON value sent as `application/json`) or `rawBody` (a string sent as-is, for malformed bodies) |
| `steps[].expect.status` | The HTTP status |
| `steps[].expect.body` | A **partial** match: every listed field must match; extra fields in the response are allowed unless the matcher is `$absent` |
| `steps[].capture` | `{ "var": "field" }`: store a top-level field of the response body as `{{var}}` for later steps |

Scenarios are independent and may run in any order or in parallel. Steps within a scenario run in order.

## Matchers (string values in `expect.body`)

| Matcher | Matches |
| --- | --- |
| `$any` | any non-null value |
| `$null` | JSON `null` (or a missing field) |
| `$absent` | the field must not be present at all (used to prove the payload is never returned) |
| `$uuid` | a UUID string |
| `$id` | a schedule id: 1-128 characters of `A-Za-z0-9._:-` |
| `$instant` | an RFC 3339 instant in UTC ending in `Z` |
| `$nonEmpty` | a non-empty array |
| `{{var}}` inside a string | replaced by the variable first, then compared for equality |
| anything else | equality (numbers compare by value) |

## Scenarios

| File | Pins |
| --- | --- |
| `capabilities` | version and capability discovery |
| `create-event-and-get` | 202 accepted but `delivery: not-confirmed`; status shape; no payload in status |
| `create-command` | a command names one endpoint |
| `cancel` | cancel is idempotent (`cancelled`, then `alreadyCancelled`); a cancelled schedule cannot be rescheduled (409 `cancelled`) |
| `reschedule` | moves the due time only; the message id is unchanged |
| `idempotency` | same key and content: 200 `alreadyExists` with the same id; different content: 409 `idempotency_conflict` |
| `validation-errors` | every 400/404/422 case with its stable `code` |

Behaviour that needs a broker (delivery, the cancel-versus-dispatch race returning 409 `too_late`) is covered by the .NET integration tests; a client only needs
to map `too_late` to its `TooLate` outcome. Authorization (401/403) is covered by [`auth.json`](auth.json).

## Adding a case

Add a file and run every client's suite. A case that only one client passes is an API ambiguity: fix the OpenAPI document and ADR 012 first.
