# Scheduling gateway

An authenticated HTTP/JSON service that lets services in any language schedule canonical PolyTransit events and commands through the .NET scheduling providers
(native PostgreSQL scheduler, Hangfire or Quartz.NET). Design and decisions: [ADR 012](adr/012-scheduling-gateway.md). The API is described by
[`openapi.v1.json`](../dotnet/src/PolyTransit.SchedulingGateway/openapi.v1.json) (also served at `GET /v1/openapi.json`).

## Deploy

One stateless container or process per replica; it needs the broker, the registry (read access) and the PostgreSQL database of the engine.

```
Gateway__Backend=quartz                      # postgres | hangfire | quartz  (required, no default)
Gateway__ConnectionString=Host=...           # the PostgreSQL database the engine uses
Gateway__Contracts__0=orders.order-submitted:1.0
Gateway__Contracts__1=orders.order-cancelled:1.0
Auth__Mode=Jwt
Auth__Jwt__Audience=polytransit-scheduling
Auth__Jwt__Authority=https://login.example.com/     # or Auth__Jwt__SymmetricKey + Auth__Jwt__Issuer
Messaging__ApplicationName=scheduling-gateway
Messaging__ContractRegistry__BaseUrl=https://registry.internal/
Messaging__ContractRegistry__Token=<a token with contracts:read>
Messaging__RabbitMq__Host=...
```

* **Workers.** The gateway only stores and manages schedules. Run the engine's dispatchers separately, exactly as for .NET services: `Scheduler.Worker`
  ([ADR 009](adr/009-native-postgres-scheduler.md)), a Hangfire server ([ADR 010](adr/010-hangfire-scheduling-provider.md)) or Quartz nodes
  ([ADR 011](adr/011-quartz-scheduling-provider.md)), against the same database. `Gateway__Dispatch=true` runs the engine inside the gateway as well (small deployments).
* **Hangfire and Quartz tables.** Quartz's schema is created by the gateway (`ProvisionSchema`) or from [`scheduling-quartz-postgres.sql`](scheduling-quartz-postgres.sql); the
  native tables are created at startup; Hangfire prepares its own.
* **Try it:** `docker compose --profile gateway up -d --build --wait` (default backend Quartz; `POLYTRANSIT_GATEWAY_BACKEND=postgres|hangfire`), then
  `curl -XPOST localhost:5052/v1/schedules -H 'content-type: application/json' -d '{"kind":"event","contract":"orders.order-cancelled","contractVersion":"1.0","dueAtUtc":"2030-01-01T00:00:00Z","payload":{"orderId":"...","reason":"x","cancelledAt":"2030-01-01T00:00:00Z"}}'`.
  The compose file runs with `Auth__Mode=Disabled` (Development only).

## Identities

| Who | Needs |
| --- | --- |
| The gateway | Registry **read** permission (`contracts:read`) for the contracts in `Gateway:Contracts`; the broker; the engine's database |
| A calling service | A JWT for the gateway's audience: scopes `schedules:create`, `schedules:read`, `schedules:cancel`, `schedules:reschedule` (or `schedules:manage`), a `namespaces` claim naming the contract namespaces it may use (`orders` for `orders.*`; `*` for all), and an owner: the `tenant` claim, else `sub`. No registry access |

A caller sees and changes only schedules it owns. Idempotency keys are scoped to the owner. Missing or invalid token: `401`; missing scope, namespace or owner: `403`.

## Delivery limits (read this)

* **`202` is not delivery.** It means the schedule is durable in the engine. The create response carries `delivery: "not-confirmed"`. `dispatched` means the broker confirmed the
  publish, not that a consumer processed it.
* **At-least-once.** After a crash the same `messageId` can be published again; consumers use the inbox / idempotency ([idempotency.md](idempotency.md)).
* **Never early, possibly late.** Timing is the engine's: native sub-second; Hangfire bounded by its polling interval; Quartz by the node's idle wait.
* **Races.** Cancel or reschedule during dispatch is `409 too_late` and changes nothing; `200 cancelled` guarantees nothing will be published.
* **Gateway down.** Scheduling calls fail (connection error or `503`); publishing and consuming are unaffected, and stored schedules are still dispatched by the workers.
* **Contracts.** Only the configured contracts and versions are accepted; the payload is validated before anything is stored. The payload is never returned or logged.
