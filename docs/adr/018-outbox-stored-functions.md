# ADR 018: PostgreSQL outbox operations as versioned stored functions

Status: accepted for slice 1 (PT-954, #195): the functions and the Python store. The .NET store, TypeScript and Go move onto them in later slices. Builds on [ADR 014](014-outbox-storage-providers.md) and the shared table of PT-920 ([docs/outbox-python.md](../outbox-python.md)).

## Context

Python and .NET share one `polytransit_outbox` table, separated by the owner scope. The claim, ordering, fencing and retry rules were written twice (C# and Python SQL), and the PT-920 cross-SDK tests found drift:
the `contract` column holds the name only in .NET, the ordering-key claim rule has to be copied exactly, and the two SDKs charged a broker outage differently. TypeScript and Go would add two more copies.

## Decision

**One implementation, in the database.** Nine functions in the schema that holds the table, installed by the migration [docs/outbox-postgres-functions.sql](../outbox-postgres-functions.sql) (idempotent, after `outbox-postgres.sql`; `create_schema()` in Python applies both). The table, its columns, indexes and the owner scope are unchanged, so an SDK that still writes direct SQL keeps working on the same rows.

| Function | Arguments | Result |
| --- | --- | --- |
| `polytransit_outbox_enqueue_v1` | owner, message id, contract name, endpoint, ordering key, headers jsonb, body | `'enqueued'`, `'duplicate'` (identical retry) or `'conflict'` (id taken by other content or another owner). A result, not an error, so the caller's transaction stays usable. |
| `polytransit_outbox_reap_v1` | owner, max attempts | rows poisoned because they used every attempt without a recorded result (a crashed dispatcher, or `max_attempts` lowered) |
| `polytransit_outbox_claim_v1` | owner, batch size, lease, claim token, max attempts, reap (default true) | the claimed rows in `seq` order (`seq, message_id, contract, endpoint, ordering_key, headers, body, attempts, claim_token`); reaps first unless `reap = false`, which a caller passes only after calling `reap` itself in the same transaction to learn the count |
| `polytransit_outbox_complete_v1` | owner, message id, claim token | `true` if marked sent, `false` if the claim expired or was replaced |
| `polytransit_outbox_fail_v1` | owner, message id, token, permanent, not sent, max attempts, initial delay, max delay, factor, error | `'pending'` (retry), `'failed'` (poison) or `NULL` (claim lost) |
| `polytransit_outbox_release_v1` | owner, message id, token, count attempt | `true` if released, `false` if the claim was lost; `count attempt = false` also gives back the attempt `claim` charged |
| `polytransit_outbox_purge_v1` | owner, retention | rows deleted (sent rows older than the retention) |
| `polytransit_outbox_failed_v1` | owner, limit | the owner's poison rows |
| `polytransit_outbox_counts_v1` | owner | `(state, total)` per state |

**Semantics (the .NET claim rule, fixed here for every SDK).**
- *Claim:* due, unleased `pending` rows of the owner under `FOR UPDATE SKIP LOCKED`, `ORDER BY seq`; a keyed row waits while an earlier row of its key and owner is not `sent` (a `failed` row blocks its key); each claim increments `attempts` and sets `lease_until = now() + lease` and the caller's token. `now()` is the database clock, so hosts need no synchronized clocks.
- *Fencing:* `complete` and `fail` match on owner, message id, token, `state = 'pending'` **and** `lease_until > now()`. An expired lease cannot record a result even if nobody re-claimed the row (the stricter Python rule; the direct-SQL .NET store does not check the lease, which stays until it moves onto the functions). `release` needs the token but not a live lease.
- *Ordering on write:* `enqueue` takes the .NET advisory lock for the key (`hashtextextended(key, 1)`, or `owner || chr(1) || key` for a non-empty owner), so writers of one key serialize until commit and commit order equals `seq` order. Old direct-SQL writers use the same lock key and interleave correctly with new ones.
- *Transactions:* `enqueue` runs in the caller's transaction (it is a plain function call), so the row commits or rolls back with the business rows. Calling it outside a transaction commits on its own; the SDKs refuse that before calling.

**Failure accounting (decided by the owner, 2026-12-13).** A not-sent outcome (nothing left the process: the broker was unreachable) does **not** count against `max_attempts`: `fail_v1(..., not_sent => true)` returns the attempt `claim` charged and delays the retry by a quarter of the row's age, between the initial delay (at least one second) and the maximum delay. Every other failure counts and backs off as `initial * factor^(attempts - 1)`. `permanent` poisons at once and wins over `not_sent` (the earlier Python store treated both flags together as an ordinary counted failure; no dispatcher ever sets both). So an outage never poisons committed messages. This is Python's rule from PT-920; the direct-SQL .NET store still charges an outage against `MaxAttempts`, and moving it onto the functions changes that, which is a later slice with its own approval. Error text is truncated to 4000 characters.

**Versioning.** A function is identified by its name including `_v1`, its argument list and its result columns, and none of these changes. Adding behavior that old callers cannot ask for means a `_v2` function next to it; the old function keeps its meaning until every deployment stopped calling it, then a later migration may drop it. The migration is `CREATE OR REPLACE` for bodies that fix a defect without changing the contract. Results are read by column name, so an SDK ignores columns it does not know. An SDK release states the function versions it needs; a missing function raises an actionable error naming the migration (`OutboxSchemaError` in Python).

**Permissions.** Each function is `SECURITY DEFINER`, owned by the role that owns the table, with its `search_path` pinned to **the schema that holds the table** (the migration finds it by name with `to_regclass`, quotes it, and fails if the table is not visible), then `pg_catalog` and `pg_temp`. The functions are created in that schema, next to the table, so a caller reaches them by the same unqualified names it would use for the table. `EXECUTE` is revoked from `PUBLIC`. A **writer** role needs only `EXECUTE` on `polytransit_outbox_enqueue_v1`; no table, sequence or schema-wide privilege. A **worker** role needs only `EXECUTE` on `reap`, `claim`, `complete`, `fail`, `release`, `purge`, `failed` and `counts`. Both are tested against real roles. The owner scope stays an argument and is **not authenticated**: a role that can call a function can use any scope (write rows another service's worker will publish, or learn from `duplicate`/`conflict` that a message id exists), exactly as a role with table privileges could before. Granting `EXECUTE` removes table access, not cross-scope access; scope separation keeps well-behaved applications apart and is not a security boundary (see CLAUDE.md and [outbox-python.md](../outbox-python.md)).

**Migration path.** Apply `outbox-postgres.sql` (or an existing table), then `outbox-postgres-functions.sql`; a database holding rows and applications that still write or claim with direct SQL needs nothing else, because the table is unchanged and the lock key, claim rule and fencing token column are shared. Roll forward one SDK at a time.

**Not in this slice.** `requeue_failed` and `discard_failed` (the .NET poison tools) as functions, the .NET store moving onto the functions, TypeScript and Go. SQL Server, MongoDB and RavenDB are out of scope: they have no functions and are unchanged.

## Trade-offs

- **Needs a migration and DDL rights** once per database (and again for a `_v2`), where the table-only design needed only the table. Python's `create_schema()` and the SQL script cover both.
- **Logic lives in the database**: harder to step through and to unit test than application code, and PostgreSQL only. The conformance tests exercise the functions through the SDK, so the behavior is still pinned by tests.
- **`SECURITY DEFINER`** runs as the owner: a defect in a function is an escalation path, so the functions fix their `search_path`, take no dynamic SQL and grant nothing to `PUBLIC`.
- **One rule for everyone** removes the drift seen in PT-920; it also means a fix to the claim rule reaches every SDK at once, which is the point and the risk.
