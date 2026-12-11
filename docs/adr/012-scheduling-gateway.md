# ADR 012: Scheduling gateway (HTTP/JSON)

Status: accepted (PT-614, epic #65). Builds on [ADR 008](008-scheduling-abstraction.md); fronts the providers of [ADR 009](009-native-postgres-scheduler.md),
[010](010-hangfire-scheduling-provider.md) and [011](011-quartz-scheduling-provider.md).

## Context

Hangfire and Quartz exist only in .NET. Python, TypeScript and Go services still need to schedule canonical PolyTransit messages through them (and through
the native scheduler) without hosting a .NET runtime. They need a stable, authenticated, machine-readable API with the same guarantees as ADR 008.

## Decision

1. **A thin .NET service, `PolyTransit.SchedulingGateway`.** It validates, authorizes and prepares a request, then delegates to the configured
   provider through `IRawMessageScheduler`. It implements no scheduler, stores nothing itself, and has no scheduling logic beyond mapping outcomes to HTTP.
2. **Backend by configuration, no default.** `Gateway:Backend` is `postgres` (native), `hangfire` or `quartz`; `Gateway:ConnectionString` is the PostgreSQL
   database the engine uses. By default the gateway is a **control plane only**: dispatching is done by the engine's own workers (Scheduler.Worker, a
   Hangfire server, Quartz nodes). `Gateway:Dispatch=true` runs the engine in the gateway process too, for small deployments and tests.
3. **API v1** ([`openapi.v1.json`](../../dotnet/src/PolyTransit.SchedulingGateway/openapi.v1.json), also served at `GET /v1/openapi.json`):

   | Operation | Request | Success |
   | --- | --- | --- |
   | Capabilities | `GET /v1/capabilities` | 200 `{apiVersion, provider, events, commands, cancel, reschedule, idempotentCreate, durable, ownerChecks, contracts, maxBodyBytes}` |
   | Create | `POST /v1/schedules` `{kind, contract, contractVersion, endpoint?, dueAtUtc, payload, idempotencyKey?, correlationId?, causationId?}` | **202** `{id, outcome: created, status, dueAtUtc, messageId, delivery: "not-confirmed"}`; **200** with `outcome: alreadyExists` for an idempotent replay |
   | Status | `GET /v1/schedules/{id}` | 200 schedule (never the payload) |
   | Cancel | `POST /v1/schedules/{id}/cancel` | 200 `cancelled` or `alreadyCancelled` |
   | Reschedule | `POST /v1/schedules/{id}/reschedule` `{dueAtUtc}` | 200 `rescheduled` |

   The version is in the path; additive changes (new optional fields, new error codes) stay in v1, and clients ignore unknown fields.
4. **Formalized semantics, identical to ADR 008:** schedule id = `^[A-Za-z0-9._:-]{1,128}$`, opaque, minted by the provider (`sch_` + 32 hex); idempotency key = 1-200
   characters without control characters, scoped to the owner, same content returns the existing schedule, different content is `409 idempotency_conflict`;
   instants are RFC 3339 **in UTC** (`Z` or `+00:00`; a local offset or no offset is `400`), returned as `yyyy-MM-ddTHH:mm:ss.fffZ`; statuses `scheduled`,
   `dispatching`, `dispatched`, `cancelled`, `failed`; the persistent representation is the provider's frozen envelope bytes (ADR 008), identical whatever the client language.
5. **Same pipeline as a .NET service.** The payload is validated against the contract the gateway loaded from the registry, and the envelope, headers and
   message id are built by the same code (`MessagePublisher.PrepareDynamic`) as for a typed publisher. The gateway serves only the contracts listed in
   `Gateway:Contracts` (`name:version`), loaded at startup with `AddDynamicContract`; anything else is `422 contract_not_served`, so it is not an open relay for
   the registry. Runtime identity needs **registry read permission only** (the gateway's own registry token); callers never need registry access.
6. **Authentication and authorization are secure by default**, reusing the registry's approach ([registry-security.md](../registry-security.md)): `Auth:Mode` has no
   default and the gateway will not start without it; `Disabled` is refused in Production; JWT needs an audience and an authority or a symmetric key. Scopes
   `schedules:create|read|cancel|reschedule` (or `schedules:manage`), a `namespaces` claim (or `*`) limiting which contract namespaces the caller may use, and an
   **owner**: the `tenant` claim, else `sub` (stored as `tenant:<value>` / `sub:<value>` so the two can never collide). Every provider call carries the owner, so a caller sees and changes only its own schedules whatever its scopes. A
   schedule that is not visible to the caller (unknown id, other owner, namespace no longer allowed) is `404`, never `403`, so ids do not leak existence.
   Only `/health`, `/health/ready` and `/v1/openapi.json` are anonymous.
7. **Accepted is not delivered.** `202` means the schedule is durable in the provider. The create response says `delivery: "not-confirmed"` explicitly. A schedule
   becomes `dispatched` only when the broker confirmed the publish; consumption is never reported. Delivery is at-least-once with the same `messageId`.
8. **Race behaviour is the provider's, surfaced as HTTP.** Cancel or reschedule that arrives after dispatch began is `409 too_late` and changes nothing; reschedule
   of a cancelled schedule is `409 cancelled`; cancelling twice is `200 alreadyCancelled`. A cancel answered `200 cancelled` guarantees the message will not be published.
9. **Errors** are `{code, message, errors?}` with stable codes: `invalid_request` (400), `unauthorized` (401, no body from the bearer middleware), `forbidden` (403),
   `not_found` (404), `idempotency_conflict`, `too_late`, `cancelled` (409), `contract_not_served`, `contract_invalid` (422), `unsupported` (501), `scheduler_unavailable`
   (503). A backend failure is `503` with nothing changed; details are logged, never returned.
10. **Redaction.** The payload is never returned (not in status, not in errors) and never logged. Validation errors carry the JSON path and the validator's message
    (which names the rule, not the value). `lastError` in a status is a fixed marker, never the provider's exception text (it can name broker hosts); the detail is in the gateway's logs. Request bodies are limited (`Gateway:MaxBodyBytes`, default 1 MiB, `413` over it), must not repeat a property name, and the payload is canonicalized (keys sorted, no whitespace) before validation, so a retry that only re-serialized it is the same request for idempotency.
11. **Independence.** Publishing and consuming do not use the gateway. If it is down, only scheduling calls fail (connection errors or `503`); nothing publishes
    or consumes differently, and a schedule already stored is dispatched by the engine's workers regardless.
12. **Conformance.** `conformance/scheduling/` holds JSON scenarios (`scenarios/*.json`) and the authorization table (`auth.json`) that the .NET suite replays against
    all three backends and that the Python, TypeScript and Go clients must also pass.

## Consequences

* One more deployable, stateless; scale it horizontally behind a load balancer. Its availability only affects scheduling.
* Non-.NET clients are thin HTTP wrappers (PT-615 onward); the portable behaviour is pinned by the OpenAPI document and the conformance files, not by any SDK.
* The message `source` for gateway-scheduled messages is the gateway's application name, not the calling service. The caller identity is the schedule's owner.
* Recurring and cron schedules, other transports and exactly-once delivery stay out of scope.
