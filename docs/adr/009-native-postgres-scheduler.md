# ADR 009: Native PostgreSQL scheduler

Status: accepted (PT-611, epic #65). Builds on [ADR 008](008-scheduling-abstraction.md).

## Context

ADR 008 fixed the scheduling API, the state machine and the dispatch handoff. This ADR adds the first production engine: a durable scheduler
that needs only PostgreSQL and the broker, with no Hangfire or Quartz. It must not use one broker queue per arbitrary delay (queue count and TTL
head-of-line blocking), must survive restarts and broker outages, and must keep ordinary publish/consume applications free of a scheduler.

## Decision

1. **One table, `polytransit_schedules`** ([schema](../scheduling-postgres.sql)), created on first use unless `createSchema: false`. It stores
   the frozen envelope bytes, headers, contract identity, message id, due time, owner, idempotency key and fingerprint, state, attempts, lease.
2. **The database clock decides.** Due times, retry times and leases are compared with `now()` in SQL. Hosts need no synchronized clocks and a
   message is never dispatched before the database says it is due. A stored due time is rounded **up** to the microsecond, never earlier.
3. **Claiming** is one atomic `UPDATE ... FROM (SELECT ... FOR UPDATE SKIP LOCKED)` that moves `scheduled` rows to `dispatching`, sets a lease and
   a claim token, and counts an attempt. Any number of workers run; no row is claimed twice while its lease holds.
4. **The claim is the cancel/reschedule cutoff.** Cancel and reschedule are single atomic `UPDATE ... WHERE state = 'scheduled'`; the claim is
   the same kind of statement on the same row, so exactly one wins. Afterwards the answer is deterministic: `Dispatching`, `Dispatched` and
   `Failed` give `TooLate`; `Cancelled` gives `AlreadyCancelled` or `Cancelled`; unknown or foreign ids give `NotFound`.
5. **Dispatch** goes through `IScheduledMessageDispatcher` (ADR 008): the transport publishes the stored bytes and returns after the broker's
   publisher confirm; only then is the row marked `dispatched`. Recording a result requires the claim token, so a worker whose lease expired
   cannot overwrite the result of the worker that took over.
6. **At-least-once.** A crash after the confirm and before the mark leaves the row `dispatching`; when its lease expires another worker
   claims it and dispatches the **same message id** again. Consumers de-duplicate with the inbox. This is tested by simulating exactly that crash.
7. **Retry and failure.** A failed or timed-out dispatch returns the row to `scheduled` with exponential backoff (`next_attempt_at`) and keeps
   `last_error`. A dispatch gets at most half the lease, so a hung broker cannot outlive its claim. After `MaxAttempts` claims the row is `failed`
   and kept for diagnosis; it is never silently dropped. Rows whose lease keeps expiring (a crash loop) also end `failed`, not dispatched forever.
   Shutdown mid-dispatch releases the claim and keeps the attempt counted (the outcome is unknown).
8. **Idempotent creation** is a unique index on `(owner_key, idempotency_key)` with `INSERT ... ON CONFLICT DO NOTHING`; the existing row's
   fingerprint decides between `AlreadyExists` and `ScheduleConflictException`. Concurrent creates with one key store exactly one row.
9. **Owner checks**: every read, cancel and reschedule filters on `owner_key`, so another owner's id is `NotFound`.
10. **Separation of roles.** `AddPostgresScheduling(connectionString, runWorker: false)` registers only `IMessageScheduler` and the store: a service
    that schedules needs the database, not a worker. The worker (`PostgresSchedulerWorker`) runs in any process with messaging configured, one or
    many. Publish and consume never depend on it, and scheduling fails clearly (database unavailable) without affecting publish.
11. **Event routes.** A dispatch-only process never declared the event types it carries, so the dispatcher asks the transport for the route first
    (`IEventRouteTransport`, implemented by RabbitMQ; idempotent exchange declaration). Command endpoints are never created: a command to an
    endpoint nobody has started fails like any send (`EndpointNotFoundException`) and is retried until it exists or attempts run out.
12. **Retention.** `dispatched` and `cancelled` rows are kept for `Retention` (default 7 days) so status stays queryable, then purged by the worker.
    `failed` rows are never purged automatically.

## Capabilities

`native-postgres`: events, commands, cancel, reschedule, idempotent create, durable, owner checks. Nothing is unsupported.

## Not decided here

The HTTP/JSON shape other languages see (field names, enum casing) is fixed by the PT-614 gateway contract; the .NET serialization of these types is not a cross-language contract.
Wake-up latency is the poll interval (default 1 s); `LISTEN/NOTIFY` can cut it later without changing the contract. Authentication of remote
callers, the HTTP gateway and the other languages are PT-614 onwards. Requeueing a `failed` schedule is an operator action not yet provided.

## Consequences

* New package `PolyTransit.Scheduling.Postgres`; `IEventRouteTransport` added to the abstractions (RabbitMQ transport implements it).
* Cutoff, race and recovery behaviour is covered by tests against real PostgreSQL; delivery, outage and multi-worker behaviour by tests against
  real RabbitMQ as well.
