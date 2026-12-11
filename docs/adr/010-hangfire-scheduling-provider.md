# ADR 010: Hangfire scheduling provider

Status: accepted (PT-612, epic #65). Builds on [ADR 008](008-scheduling-abstraction.md); compare [ADR 009](009-native-postgres-scheduler.md).

## Context

Teams that already run Hangfire want PolyTransit schedules to use their existing Hangfire storage and workers, with no additional scheduler.
The provider must keep ADR 008's guarantees (validated and frozen message, deterministic outcomes, explicit capabilities, at-least-once) on
top of an engine whose job arguments are serialized method calls and whose storages differ.

## Decision

1. **Separate package `PolyTransit.Scheduling.Hangfire`**, depending only on `Hangfire.Core`. The application owns its Hangfire storage and
   server (`AddHangfire`, `AddHangfireServer`); `AddHangfireScheduling()` adds the provider. PolyTransit deploys nothing.
2. **One stable job, one argument.** Every schedule is a Hangfire job `HangfireDispatchJob.RunAsync(scheduleId)`. The frozen message (envelope
   bytes, headers, contract, endpoint, owner) is **never a job argument**; it lives in PolyTransit's own record.
3. **The record is a Hangfire hash** (`polytransit:schedule:<id>`), written through `IStorageConnection.SetRangeInHash`, which every Hangfire
   storage implements. It is written before the job is created, so a job that fires at once finds it. Idempotency keys are a second hash
   (`polytransit:idem:<sha256(owner, key)>`) guarded by Hangfire's distributed lock, so concurrent creates with one key store one schedule.
4. **Dispatch** is the ADR 008 handoff: the job loads the record and calls `IScheduledMessageDispatcher` (broker confirm), then marks the record
   `dispatched`. It does not use Hangfire's job argument serialization for the payload and does not touch the transport directly.
5. **At-least-once.** If Hangfire re-runs the job after a crash, the same message id is published again. A re-run after a recorded success, or
   of a cancelled schedule, does nothing. Recording `dispatched` is best effort with a few retries and never fails the job after the message is
   out: storages with serializable transactions (Hangfire.PostgreSql) abort writes under concurrency, and failing the job there would republish.
   Status still reads `Dispatched` from Hangfire's own job state.
6. **Cancel and reschedule use Hangfire's atomic `ChangeState(expectedState)`**: delete or re-schedule only while the job is `Scheduled` (or
   `Enqueued` and not yet picked up). A worker that already took the job (`Processing`, `Succeeded`, `Failed`) wins: `TooLate`, nothing changed.
   A Hangfire retry waiting for its next attempt is `Scheduled` again, so it can still be cancelled. A cancelled job that a worker had already
   fetched is skipped by Hangfire (its state is `Deleted`) and, as a second guard, by the job itself.
7. **Status** comes from PolyTransit's terminal states first, then the Hangfire job state: Scheduled/Enqueued/Awaiting -> `Scheduled`,
   Processing -> `Dispatching`, Succeeded -> `Dispatched`, Failed -> `Failed` (with Hangfire's exception message), Deleted -> `Cancelled`,
   job missing -> `Failed`. Attempts come from Hangfire's `RetryCount`.
8. **Never early.** Hangfire indexes scheduled jobs by a whole-second timestamp it **truncates**, which can start a job up to a second before
   its due time. The provider rounds the Hangfire time **up** to the next whole second, and the job additionally waits out any remaining gap
   (up to 5 s) or fails for retry if it is further off. Lateness is bounded by Hangfire's `SchedulePollingInterval` (default 15 s) plus up
   to a second; set it lower for tighter timing.
9. **Retries** are Hangfire's: `[AutomaticRetry]` with 10 attempts and delays from 1 s to 1 h, then the job is `Failed` and kept.
10. **Capabilities** `hangfire`: events, commands, cancel, reschedule, idempotent create, owner checks; `Durable` unless the storage is
    Hangfire's in-memory storage (detected by type name).
11. **Transaction boundaries belong to the storage.** PolyTransit does not enlist in the application's transactions; a schedule is durable when
    `ScheduleEventAsync` returns. A crash between writing the record and creating the job leaves an unreferenced record (harmless); with an
    idempotency key a retry completes it.

## Storage requirements

Any Hangfire storage that supports hashes and distributed locks (SQL Server, PostgreSQL, Redis, Mongo, InMemory for tests). The server
process also needs `AddMessaging` (it publishes). Hash expiry (`Retention`, default 7 days) is applied where the storage supports it; otherwise
finished records stay (a few KB each). Cancellation of an operator-deleted job reads as `Cancelled`.

## Consequences

* New package; no change to ADR 008's API. Hangfire is LGPL-3.0 and referenced as a package, which is compatible with Apache-2.0.
* Timing accuracy is Hangfire's, not PolyTransit's: choose the native provider (ADR 009) when sub-second dispatch matters.
