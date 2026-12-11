# ADR 011: Quartz.NET scheduling provider

Status: accepted (PT-613, epic #65). Builds on [ADR 008](008-scheduling-abstraction.md); compare [ADR 009](009-native-postgres-scheduler.md) and [ADR 010](010-hangfire-scheduling-provider.md).

## Context

Teams that already run Quartz.NET want PolyTransit schedules to use their existing Quartz job store and scheduler nodes. The provider must keep ADR 008's
guarantees (validated and frozen message, deterministic outcomes, explicit capabilities, at-least-once) on an engine whose jobs are serialized types with
a data map, and whose single atomic primitive is a trigger row.

## Decision

1. **Separate package `PolyTransit.Scheduling.Quartz`**, depending on `Quartz`. The application owns its Quartz configuration (`AddQuartz`,
   `AddQuartzHostedService`, job store, clustering); `AddQuartzScheduling()` adds the provider. PolyTransit deploys nothing. The provider uses the
   **default (unnamed) `ISchedulerFactory`**.
2. **One durable job and one one-shot trigger per schedule.** The job is `polytransit/<scheduleId>` (type `QuartzDispatchJob`, durable,
   `RequestRecovery`), the trigger starts at the due instant (UTC) with misfire instruction *fire now*. A new trigger key is generated for every
   (re)schedule and retry, so a stale firing can only ever claim the trigger it was fired for.
3. **Durable data contract (version 1).** The frozen message is stored in the job's data map as **flat string entries**, never as a serialized .NET
   object or job-type argument: `pt.v`, `pt.state`, `pt.kind`, `pt.contract`, `pt.contractVersion`, `pt.endpoint`, `pt.due`, `pt.messageId`,
   `pt.headers` (JSON object), `pt.bodyb64` (the exact envelope bytes), `pt.owner`, `pt.created`, `pt.dispatchedAt`, `pt.finishedAt`, `pt.attempts`,
   `pt.lastError`, `pt.idemJob`. Times are ISO-8601 UTC. Any Quartz serializer and job store can hold it; configure `StoreJobDataAsStrings`.
   Adding fields is compatible; a change to existing ones bumps `pt.v`.
4. **The trigger row is the compare-and-swap.** Removing or replacing a trigger is atomic in Quartz's own transaction, so exactly one party wins:
   * the dispatching job **claims** by `UnscheduleJob(its own trigger)`; `false` means a cancel or reschedule got there first and it does nothing;
   * **cancel** is `UnscheduleJob(current trigger)`: `true` writes state `cancelled`; `false` or no trigger is `TooLate`/`AlreadyCancelled`;
   * **reschedule** is `RescheduleJob(old, new)`: a `null` result (old trigger gone) is `TooLate`/`Cancelled`.
   The cancellation race therefore has exactly two outcomes: cancelled and never dispatched, or dispatched exactly once and cancel is `TooLate`.
5. **Dispatch** is the ADR 008 handoff: after claiming, the job calls `IScheduledMessageDispatcher` (broker confirm) and records `dispatched`.
6. **Retry is a new trigger, not a Quartz exception.** On a failure the job records the attempt and error, then stores a new trigger at
   `now + backoff` (1 s doubling to 5 min by default, `MaxAttempts` 10); after the last attempt the state is `failed` and the error is kept. A
   waiting retry is a normal pending trigger, so it can still be cancelled or rescheduled. (Quartz has no built-in retry; refiring on exception is
   not used because it would bypass the claim.)
7. **No stranded schedule.** After a claim the only trigger is gone, so every exit path restores one: a shutdown or a storage error before the
   dispatch re-stores a trigger (due now), a failed dispatch stores the retry trigger, and if even that fails the job asks Quartz to run it again
   (`refireImmediately`). If the broker confirm succeeded and only the bookkeeping failed, the job does not republish.
8. **At-least-once and recovery.** `RequestRecovery` makes a surviving clustered node re-run a job whose node died mid-dispatch. That execution has
   no trigger to claim, so it dispatches again with the same message id unless the schedule already finished. A re-run after a recorded success does
   nothing. A duplicate trigger stored by someone else dispatches once (the second firing sees `dispatched`).
9. **Status** comes from trigger presence first: a pending trigger is `Scheduled` (and its start time is the due time); otherwise the recorded state
   (`cancelled`, `dispatched`, `failed`), and a `scheduled` record with no trigger is `Dispatching` (a claim in flight). Attempts and last error are
   in the data map.
10. **Idempotency.** An idempotency key is a second durable job (`polytransit.idem/<sha256(owner, key)>`) added with `replace: false`; Quartz refusing
   a job that exists is the uniqueness check, so concurrent creates with one key store one schedule. The marker stores the schedule id and the
   content fingerprint (different content: `ScheduleConflictException`). A marker whose schedule is gone is taken over.
11. **Retention.** Dispatched, cancelled and failed schedules (and their markers) are deleted by `QuartzCleanupService` after `Retention` (default
    7 days), which frees the idempotency key. Disable per process with `CleanupInterval = 0`.
12. **Never early.** Quartz fires at or after the trigger time; the job still waits out a small gap (clock difference between node and database) and
    puts a schedule back if it started more than 5 s early.
13. **Capabilities** `quartz`: events, commands, cancel, reschedule, idempotent create, owner checks; `Durable` unless
    `QuartzSchedulingOptions.StoreIsDurable = false` (RAMJobStore).

## Operating it

* **Job store.** Use a persistent ADO job store. PostgreSQL schema: [`docs/scheduling-quartz-postgres.sql`](../scheduling-quartz-postgres.sql) (Quartz's
  own script without the drops), or `ProvisionSchema()` on the store builder. A database driver package (`Npgsql`) must be referenced by the
  application; Quartz loads it by name. RAMJobStore works for tests but loses schedules on restart.
* **Clustering.** `UseClustering()` on every node with the same instance name and job store; each schedule fires on one node. Clock skew between
  nodes and the database is tolerated by the early guard. A node that dies is detected by Quartz's check-in and its in-flight job recovered.
* **Latency.** A process that only schedules (no `AddQuartzHostedService`) cannot wake an idle scheduler node in another process. A node notices
  new triggers within `IdleWaitTime` (Quartz default 30 s); set it to 1 s or so on the scheduler nodes for tighter timing.
* **Misfires.** A trigger whose time passed while no scheduler ran, beyond `MisfireThreshold` (default 60 s), is fired as soon as a scheduler is
  back (*fire now*); nothing is dropped. Within the threshold Quartz fires it normally.
* **Retry vs reschedule.** A *retry* is the provider's automatic re-dispatch after a failure (new trigger, counted attempts). A *reschedule* is
  the caller moving the due time (`IMessageScheduler.RescheduleAsync`). Both replace the trigger the same way, so both lose to a dispatcher that
  already claimed it.
* **Processes.** The scheduler node needs `AddMessaging` as well as `AddQuartzScheduling` (it publishes). A producer that only schedules needs
  Quartz on the same store but no hosted service.

## Consequences

* New package; no change to ADR 008's API. Quartz.NET is Apache-2.0.
* A process crash in the instant between removing a trigger (cancel or reschedule winning) and writing its job data leaves state not updated: a cancelled
  schedule then reads `Dispatching` (it never fires), and a rescheduled one keeps its old recorded due time for the early guard (the pending trigger
  still decides when it fires). Normal storage errors are retried; only a crash in that window is affected.
* Quartz triggers are the source of truth for timing, so a trigger deleted by hand reads as `Dispatching` and is not dispatched; operators should not
  edit the `polytransit` groups.
* Each schedule is two Quartz rows (job and trigger) plus a marker when a key is used; at very high volume prefer the native provider (ADR 009).
