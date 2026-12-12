# ADR 013: Configurable storage for scheduled message bodies

Status: accepted (PT-650, epic #65). Builds on [ADR 008](008-scheduling-abstraction.md); applies to the providers of [ADR 009](009-native-postgres-scheduler.md),
[010](010-hangfire-scheduling-provider.md) and [011](011-quartz-scheduling-provider.md) and to the gateway of [ADR 012](012-scheduling-gateway.md).

## Context

Every provider stores the whole canonical envelope inline: a `text` column (native), a base64 hash field (Hangfire), base64 job data (Quartz). That is simple and
transactional, but a large body bloats the engine's tables, its job-data limits differ per engine, and there was no body-size limit apart from the gateway's request limit.

## Decision

1. **A body store sits in front of the providers, not inside them.** `IScheduledBodyStore` (`WriteAsync`, `ReadAsync`, `DeleteAsync`, keyed by schedule id) is used by
   `MessageScheduler` at submission and by `ScheduledMessageDispatcher` at dispatch. Providers, their schemas and the gateway API are unchanged; a provider just
   stores whatever `ScheduleSubmission.Body` it is given.
2. **Inline by default.** With no store registered every body stays inline and behaviour is as before. With a store, an envelope larger than
   `SchedulingOptions.InlineMaxBytes` (default 256 KiB) is written to the store and the provider keeps a small reference document
   `{"polytransit.bodyRef":1,"store","key","size","sha256"}`. The property name never starts a canonical envelope, so a reference is recognised from its first bytes.
3. **Separate maximum.** `SchedulingOptions.MaxBodyBytes` (default: no limit, so existing behaviour is kept) applies with or without a store; a larger message fails with
   `ScheduleBodyTooLargeException` (gateway: `413 body_too_large`) before anything is written. The gateway keeps its own per-request limit `Gateway:MaxBodyBytes` (1 MiB), which is raised separately.
4. **Write the body, then the schedule.** A schedule never references a body that was not written. If creation proves not to have happened (idempotent replay returning
   an existing schedule, `ScheduleConflictException`, unsupported capability) the new body is deleted. If creation fails in an unknown way it may have been applied, so the
   body is kept; unreferenced bodies are an orphan-cleanup concern.
5. **Dispatch reads by reference and verifies.** The size and SHA-256 recorded in the reference are checked; a missing, mismatched or unconfigured body throws
   `ScheduledBodyUnavailableException`, so the provider's normal retry and then `failed` handling applies. A corrupted body is never published. Bodies are not deleted on
   dispatch: a crash after the broker confirm redelivers (at-least-once) and needs the body again.
6. **Every process that dispatches needs the same store**, as well as every process that schedules (scheduler worker, Hangfire server, Quartz node, gateway).
7. **Stores.** This step ships `server-storage` (`PolyTransit.Scheduling.BodyStore.FileSystem`: a directory or mounted volume, temp-file + flush + atomic rename,
   keys escaped so none can leave the directory). Azure Blob and AWS S3 (below), health checks and metrics (step 5, below) complete PT-650.

## Cleanup (step 2)

8. **Keys carry the owner.** A body is stored under `base64url(owner) + "." + scheduleId` (`ScheduledBodyKey`), because the provider API is owner-scoped and a sweeper that
   lists a store knows only keys. `IScheduledBodyStore.ListAsync` returns keys with their write time.
9. **Cancel deletes at once** (best effort). **The sweeper** (`ScheduledBodySweeper`, opt-in) removes a body when its schedule is dispatched or cancelled, or unknown to the
   engine, and only if the body is older than `MinAge`; it never touches keys it cannot parse, nor bodies of scheduled, dispatching or failed schedules. Dispatch itself
   never deletes, so an at-least-once redelivery can still read the body.

## Azure Blob (step 3)

10. **`azure-blob`** (`PolyTransit.Scheduling.BodyStore.Azure`): one block blob per body in a container, named by the key. Blob upload is atomic and overwriting is safe, deleting a missing blob
    is a no-op, and a missing container reads as empty (and is created on first write unless disabled). Authentication is `DefaultAzureCredential` on `ServiceUri` or a connection string.
    All stores share one contract test suite (`BodyStoreContractTests`: round trip, replace, 6 MiB and empty bodies, delete, list, concurrent writes), run against Azurite.

## AWS S3 (step 4)

11. **`aws-s3`** (`PolyTransit.Scheduling.BodyStore.Aws`): one object per body, optional key prefix, standard AWS credential chain, `ServiceUrl`/`ForcePathStyle` for S3-compatible servers. The same
    contract test suite runs against a real S3-compatible server (Scality CloudServer in a container). With a custom endpoint the SDK's default checksum trailers are limited to "when required", because
    many compatible servers reject them.

## Health, metrics and deployment (step 5)

12. **Readiness includes the store.** `ScheduledBodyStoreHealthCheck` writes, reads back and deletes a probe body; the gateway adds it whenever a store is configured, so an unwritable volume
    takes the gateway out of rotation instead of failing schedules one by one. Failure details are logged by the health system, not returned in the description.
13. **Metrics for every store** come from one decorator applied by `AddScheduledBodyStore` (meter `PolyTransit.Scheduling`), so stores cannot forget them. Keys and contents are never tags.
14. **Directory deployment** (Windows, Linux, Docker, Kubernetes) is documented in the guide, with a `bodystore` compose profile that is exercised in CI-less local runs.

## Consequences

- Large bodies no longer sit in the engine's tables; the engine row is small and bounded.
- A body store is one more dependency of dispatch: if it is down, dispatch retries; the schedule is not lost.
- Existing deployments are unaffected unless they set `MaxBodyBytes` or register a store.
