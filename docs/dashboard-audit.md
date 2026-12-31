# Operations dashboard: the audit store

`dotnet/src/PolyTransit.Dashboard.Audit` records who did what to which failed message, with the outcome, in PostgreSQL (US-009). The dashboard host (`docs/dashboard-api.md`) uses it. It is an application library, not a published package.

## What is recorded

One row per sensitive action: **payload reveal**, **replay dry run**, **replay execution**, **repair/repost**, **contract publish**, a **denied** attempt at any of them, and the **retention job's own run**. Each row has:

- the actor (stable subject id, display name) and the dashboard roles held at that moment;
- the action, environment, provider, destination and message ids, and a correlation id;
- when it started and when it finished, and the result: `dry-run`, `accepted`, `unknown`, `rejected`, `denied` or `failed`;
- one outcome per message id (a short reason from the facade, never message content).

A timeout whose outcome is not known is `unknown`, never `rejected`.

**Payloads are never stored**, with one exception: a repair's diff. It is encrypted by the application (AES-256-GCM) before it reaches the database, bound to its record and key id, and shown only to the `audit-reader` role when asked for. Content hashes of the original and repaired message are stored as they are. Payloads never appear in logs either.

## Intent first

An endpoint that changes something calls `IAuditTrail.BeginAsync` **before** the first provider call, and completes the returned action with the outcome:

```csharp
var action = await audit.BeginAsync(http, AuditActions.ReplayExecute, environment, "rabbitmq", destination, ids);   // not recorded: not run
// ... the provider call ...
await action.CompleteAsync(new AuditCompletion(AuditResults.Accepted, outcomes));
```

If the intent cannot be recorded, `BeginAsync` throws `AuditUnavailableException` and the host answers **503** ("The audit store is unavailable, so this action was not run."), without the database's words. If the process stops after the intent and before the outcome, the record stays and reads as **incomplete** (`status: "incomplete"`); it is never silently dropped. A record completes once. Endpoints are marked `.RequireAudited(action)`, so a refusal (403) at them is recorded as `denied`; if even that record cannot be written, the answer is still 403.

## Append-only

- No endpoint, method or interface updates or deletes a record. The only HTTP endpoints are two `GET`s for the `audit-reader` role (below). A test lists the routes and the public methods to keep it so.
- The database says the same. `docs/dashboard-audit-postgres.sql` creates the schema `dashboard_audit` and two group roles:
  - `dashboard_audit_writer`: `INSERT`, `SELECT`, and `UPDATE` of the outcome columns only. No `DELETE`, no `TRUNCATE`, no change to who, what or when.
  - `dashboard_audit_retention`: `SELECT` and `DELETE`. Nothing else.
  - A trigger refuses any change to a completed record, even by the table owner.
- The dashboard connects as a member of the first, the retention job as a member of the second, and they are **different logins** (the host refuses to start if both settings are equal). The host never creates tables: apply the script as a migration, with a role that may create schemas and roles. It can be applied again safely.

## Settings

| Setting | Meaning |
| --- | --- |
| `Dashboard:Audit:ConnectionString` | **Required.** The dashboard's login (a member of `dashboard_audit_writer`) |
| `Dashboard:Audit:RetentionConnectionString` | **Required.** The retention job's login (a member of `dashboard_audit_retention`); must differ from the one above |
| `Dashboard:Audit:RetentionDays` | **Required, no default** (1 to 36500). How long a record is kept, counted from when the action started. The period is your organization's decision, so the host does not start without it |
| `Dashboard:Audit:RetentionRunInterval` | Default `01:00:00`. How often the job runs; the first run follows start-up by about 30 seconds |
| `Dashboard:Audit:Keys:<id>` | **Required.** A 32-byte key, base64 encoded (for example `openssl rand -base64 32`). Keep old keys listed so old repair diffs stay readable |
| `Dashboard:Audit:CurrentKeyId` | **Required.** The key id used for new diffs; it must be one of `Keys` |

Use `DASHBOARD_SECRETS_DIR` or environment variables for the connection strings and keys. The key id is stored with each diff, so a key can be changed by adding a new one and moving `CurrentKeyId`. This release has no job that re-encrypts old diffs. A diff whose key is no longer configured shows as unavailable ("the key that encrypted this diff is not configured"), as does one that was altered.

## Retention

The job deletes records whose action started before now minus `RetentionDays`, and records its own run (`retention-purge`, actor `system:audit-retention`, with the number removed). It records the intent first, so a run that cannot be recorded deletes nothing, and a failed purge is recorded as `failed` with the exception type only. Retention applies to incomplete records too. Run one dashboard instance (sessions are single-instance as well): every instance runs its own job, and several would each write a run record.

## Reading the log

For the `audit-reader` role only (403 for anyone else; the role does not imply that failed messages may be read, and an audit reader sees every environment):

- `GET /api/audit`: newest first. Filters `actor` (subject), `action`, `environment`, `from`, `to` (ISO 8601, on the start time; `from` is inclusive and `to` exclusive, so give `to` as the first instant you do not want, and a date with no time means midnight UTC) and `messageId` (exact). `limit` is 1 to 200 (default 50). Page with `nextCursor`. A bad filter is a 400, never part of a query.
- `GET /api/audit/{id}`: one record. Add `?includeRepairDiff=true` to decrypt a repair diff; lists never contain one. Reading a diff is itself recorded as a `payload-reveal` action by the audit reader, before it is decrypted; if that cannot be recorded the diff is not shown (503).

## Limits

- No viewer in the UI beyond these endpoints, and no shipping to an external SIEM.
- Key rotation is manual (above); there is no re-encryption job.
- Application-level encryption protects the diff from someone who reads the database. It does not protect against someone who holds both the database and the keys.

Tests: `dotnet/tests/PolyTransit.Dashboard.Audit.Tests` (a real PostgreSQL through Testcontainers: intent and outcome, restart, paging, role grants, encryption, retention) and `dotnet/tests/PolyTransit.Dashboard.Api.Tests/AuditTests.cs` (what the host records, refuses and shows).
