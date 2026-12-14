/**
 * Transactional PostgreSQL outbox for TypeScript (docs/outbox-typescript.md, PT-921).
 *
 * The caller's business rows and the message to publish commit in **one PostgreSQL transaction**; a separate dispatcher publishes committed
 * messages afterwards and retries until the broker confirms. The guarantee is **at-least-once**, never exactly-once: a crash after the broker
 * confirmed but before the result was recorded publishes the same message (same `messageId`) again, which the consumer inbox deduplicates.
 *
 * Three parts, deliberately separate:
 *  - `PostgresOutboxWriter` joins the transaction *you* opened on a `pg` client. It never opens or commits one.
 *  - `PostgresOutboxStore` is the dispatcher's side: claim, record a result, retry, poison, retain. Claims carry a token and a lease on the
 *    database clock, so a holder whose lease was taken over cannot change the row.
 *  - `OutboxDispatcher` publishes claimed rows through any `MessageTransport`.
 *
 * Storage is the **same table and the same versioned stored functions as the .NET and Python outboxes** (`polytransit_outbox`,
 * docs/outbox-postgres.sql and docs/outbox-postgres-functions.sql): rows are separated by the scope (`owner`), which must be non-empty here, and
 * a TypeScript worker claims with the .NET rule, so it also honours the ordering keys .NET writers set. This file carries no SQL against the
 * table itself, only calls to the functions. Nothing here creates tables implicitly; call `createSchema()` or apply the two SQL files.
 */
import { randomUUID } from "node:crypto";
import { ContractIdentity } from "./contracts.js";
import { H } from "./envelope.js";
import { PolyTransitError, StartupError, TransportUnavailableError } from "./errors.js";
import type { Messaging } from "./client.js";
import {
  TransportCapabilities, UnsupportedTransportCapabilityError, classifyPublishOutcome, hasCapability, isEventRouteTransport, requireCapability,
  type MessageTransport, type OutboundTransportMessage,
} from "./transport.js";
import { FUNCTIONS, SCHEMA } from "./outbox-sql.js";

export { SCHEMA, FUNCTIONS };
export const TABLE = "polytransit_outbox";
const MAX_SCOPE_LENGTH = 200;
const FUNCTIONS_REVISION = Number(/^-- revision: (\d+)$/m.exec(FUNCTIONS)![1]);
const SCHEMA_LOCK = "SELECT pg_advisory_xact_lock(hashtextextended('polytransit_outbox_schema', 0));";
const ENQUEUE_SIGNATURE = "polytransit_outbox_enqueue_v1(text, uuid, text, text, text, jsonb, text)";

// -- errors -----------------------------------------------------------------------------------------------------------------
/** Base class of outbox failures. */
export class OutboxError extends PolyTransitError {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}
/** Enqueue was called on a client with no active transaction. The row would commit on its own, which is exactly the dual write the outbox exists to prevent, so nothing is written. */
export class OutboxTransactionRequiredError extends OutboxError {}
/** A different message with the same message id is already in the outbox (or in another scope). Messages are immutable once enqueued. */
export class OutboxMessageConflictError extends OutboxError {}
/** The contract is declared without registry validation (`validate: false`) or not declared. The worker republishes the stored bytes without re-validating them, and several publishers can share one scope, so the enqueue-time check is the only gate: it is mandatory. */
export class OutboxContractNotValidatedError extends OutboxError {}
/** The outbox table or its functions do not exist (or are older than this SDK needs). Schema creation is explicit: see `PostgresOutboxStore.createSchema()`. */
export class OutboxSchemaError extends OutboxError {}

function validateScope(scope: unknown): string {
  if (typeof scope !== "string" || !scope.trim())
    throw new Error("The outbox scope is required and cannot be empty: it isolates this application's messages from every other application sharing the database.");
  if (scope.length > MAX_SCOPE_LENGTH) throw new Error(`The outbox scope is longer than ${MAX_SCOPE_LENGTH} characters.`);
  return scope;
}

// -- the part of `pg` we use ----------------------------------------------------------------------------------------------------
/** What a `pg` `Client` or `PoolClient` provides: run a query on the connection that holds your transaction. */
export interface PgClientLike {
  query(text: string, values?: unknown[]): Promise<{ rows: any[]; rowCount?: number | null }>;
}
/** What a `pg` `Pool` provides. */
export interface PgPoolLike extends PgClientLike {
  connect(): Promise<PgClientLike & { release(error?: Error | boolean): void }>;
  end?(): Promise<void>;
  /** A `pg` `Pool` you pass in must have an `'error'` listener (idle connections that drop are emitted there); the store adds one only to a pool it creates. */
  on?(event: "error", listener: (error: Error) => void): unknown;
}

const code = (ex: unknown): string | undefined => (ex as { code?: string } | null)?.code;

/** Translate "the functions or table are missing" into an actionable error; anything else is rethrown untouched. */
function asSchemaError(ex: unknown): unknown {
  if (code(ex) === "42883")
    return new OutboxSchemaError("The outbox functions are not installed (or are an older version than this SDK needs). Apply docs/outbox-postgres-functions.sql as a migration, or call PostgresOutboxStore.createSchema().", { cause: ex });
  if (code(ex) === "42P01")
    return new OutboxSchemaError(`The outbox table '${TABLE}' does not exist. Call PostgresOutboxStore.createSchema() once, or apply docs/outbox-postgres.sql and docs/outbox-postgres-functions.sql as migrations.`, { cause: ex });
  return ex;
}

async function guarded<T>(work: () => Promise<T>): Promise<T> {
  try {
    return await work();
  } catch (ex) {
    throw asSchemaError(ex);
  }
}

// -- records ----------------------------------------------------------------------------------------------------------------
/** A claimed row. `claimToken` fences it: only the holder of the current token can record a result. */
export interface OutboxRecord {
  /** The table's `seq` (a bigint, so a string). */
  seq: string;
  messageId: string;
  contract: string;
  endpoint: string | null;
  headers: Record<string, string>;
  body: Buffer;
  attempts: number;
  claimToken: string;
}

/** The stored wire message, unchanged: bytes, headers and message id are exactly what was enqueued. */
export function recordToMessage(record: OutboxRecord): OutboundTransportMessage {
  // The .NET store keeps only the contract *name* in the contract column; the version travels in x-contract-version.
  const version = record.headers[H.contractVersion];
  const identity = version !== undefined ? new ContractIdentity(record.contract, version) : ContractIdentity.parse(record.contract);
  return { contract: identity, body: record.body, headers: { ...record.headers }, ...(record.endpoint !== null ? { endpoint: record.endpoint } : {}) };
}

/** A poison row, for diagnostics (no automatic replay: fix the cause, then `requeueFailed` it, see docs/outbox-typescript.md). */
export interface FailedMessage {
  messageId: string;
  contract: string;
  endpoint: string | null;
  attempts: number;
  lastError: string | null;
}

/** What recording a failure did: scheduled for another attempt, poisoned, or the claim was no longer ours. */
export type FailOutcome = "retry" | "poison" | "lost";

export interface OutboxOptions {
  /** Rows claimed per round. Default 50. */
  batchSize?: number;
  /** How long a claim lasts; well above the broker confirm timeout, or a slow publish can be published twice. Default 60 000. */
  leaseMs?: number;
  /** Claims per row, a crashed attempt included; then poison. Default 10. */
  maxAttempts?: number;
  /** Delay before attempt 2; multiplied by the factor each attempt, capped. Default 1000. */
  retryInitialDelayMs?: number;
  retryMaxDelayMs?: number;
  retryBackoffFactor?: number;
  /** Idle wait between rounds. Default 1000. */
  pollIntervalMs?: number;
  /** Sent rows older than this are deleted. Default 7 days. */
  retentionMs?: number;
  purgeIntervalMs?: number;
  /** How long `stop()` lets the running round finish before giving up on it. Default 30 000. */
  shutdownTimeoutMs?: number;
  /** How long `start()` keeps retrying a transport that is not reachable yet (0: fail at once). Default 30 000. */
  startupRetryTimeoutMs?: number;
}

/** The options with every default applied and validated. */
export type ResolvedOutboxOptions = Required<OutboxOptions>;

export function resolveOutboxOptions(o: OutboxOptions = {}): ResolvedOutboxOptions {
  const r: ResolvedOutboxOptions = {
    batchSize: o.batchSize ?? 50, leaseMs: o.leaseMs ?? 60_000, maxAttempts: o.maxAttempts ?? 10,
    retryInitialDelayMs: o.retryInitialDelayMs ?? 1_000, retryMaxDelayMs: o.retryMaxDelayMs ?? 300_000, retryBackoffFactor: o.retryBackoffFactor ?? 2,
    pollIntervalMs: o.pollIntervalMs ?? 1_000, retentionMs: o.retentionMs ?? 7 * 86_400_000, purgeIntervalMs: o.purgeIntervalMs ?? 3_600_000,
    shutdownTimeoutMs: o.shutdownTimeoutMs ?? 30_000, startupRetryTimeoutMs: o.startupRetryTimeoutMs ?? 30_000,
  };
  const int = (n: number) => Number.isInteger(n);
  if (!int(r.batchSize) || r.batchSize < 1) throw new Error("batchSize must be an integer of at least 1");
  if (!int(r.maxAttempts) || r.maxAttempts < 1) throw new Error("maxAttempts must be an integer of at least 1");
  if (!(r.leaseMs > 0)) throw new Error("leaseMs must be positive");
  if (!(r.retryInitialDelayMs >= 0) || !(r.retryMaxDelayMs >= r.retryInitialDelayMs)) throw new Error("retry delays must satisfy 0 <= retryInitialDelayMs <= retryMaxDelayMs");
  if (!(r.retryBackoffFactor >= 1)) throw new Error("retryBackoffFactor must be at least 1");
  if (!(r.pollIntervalMs >= 0) || !(r.shutdownTimeoutMs >= 0) || !(r.startupRetryTimeoutMs >= 0)) throw new Error("pollIntervalMs, shutdownTimeoutMs and startupRetryTimeoutMs cannot be negative");
  if (!(r.retentionMs >= 0) || !(r.purgeIntervalMs > 0)) throw new Error("retentionMs cannot be negative and purgeIntervalMs must be positive");
  return r;
}

// -- writer -----------------------------------------------------------------------------------------------------------------
const ENQUEUE = "SELECT polytransit_outbox_enqueue_v1($1, $2::uuid, $3, $4, $5, $6::jsonb, $7) AS result";
const PROBE = "SAVEPOINT polytransit_outbox_probe";
const PROBE_ROLLBACK = "ROLLBACK TO SAVEPOINT polytransit_outbox_probe";
const PROBE_RELEASE = "RELEASE SAVEPOINT polytransit_outbox_probe";

/**
 * Writes messages into the caller's own PostgreSQL transaction (a `pg` `Client` or `PoolClient` after `BEGIN`).
 *
 * Pass `messaging` to use `enqueueEvent` and `enqueueCommand`, which validate and build the message exactly like `publish` and `send`.
 * Without it, `enqueue` stores a message you prepared yourself. There is deliberately no HTTP enqueue: a remote write to another database
 * would break atomicity.
 */
export class PostgresOutboxWriter {
  readonly scope: string;

  constructor(scope: string, private readonly messaging?: Messaging) {
    this.scope = validateScope(scope);
  }

  /**
   * Store `message` in the transaction open on `client`. Resolves `true` if a row was written and `false` if the identical message was already
   * enqueued (a retry of the same unit of work). A *different* message with the same id rejects with `OutboxMessageConflictError`. Without an
   * active transaction nothing is written and it rejects with `OutboxTransactionRequiredError`.
   */
  async enqueue(client: PgClientLike, message: OutboundTransportMessage): Promise<boolean> {
    if (!client || typeof client.query !== "function" || "idleCount" in client)
      throw new TypeError("enqueue needs the pg client that holds your transaction, not a pool: const client = await pool.connect(); await client.query('BEGIN'); ...");
    if (message.ttlMs !== undefined || message.persistent === false)
      throw new Error("An outbox message is stored and published as a persistent message with no expiry; ttlMs and persistent: false cannot be stored. Use publish() for a message that expires.");
    const messageId = message.headers[H.messageId];
    if (!messageId || !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(messageId))
      throw new Error(`The message id '${String(messageId)}' is not a UUID, which the outbox table stores.`);
    const headers = JSON.stringify(message.headers);
    if (Object.entries(message.headers).some(([k, v]) => k.includes("\u0000") || v.includes("\u0000"))) throw new Error("A header contains a NUL character, which PostgreSQL cannot store in jsonb; remove it from the header.");
    const body = message.body.toString("utf8");
    if (body.includes("\u0000")) throw new Error("The body contains a NUL character, which PostgreSQL cannot store in text.");

    // SAVEPOINT is only legal inside a transaction block (SQLSTATE 25P01 otherwise): the one reliable way to see that the caller's transaction is open.
    try {
      await client.query(PROBE);
    } catch (ex) {
      if (code(ex) === "25P01")
        throw new OutboxTransactionRequiredError("Enqueue needs an active transaction on this client: await client.query('BEGIN') first and write your business rows in it. The message was not stored.", { cause: ex });
      throw ex;
    }
    let result: string | undefined;
    try {
      result = await guarded(async () => (await client.query(ENQUEUE, [this.scope, messageId, message.contract.name, message.endpoint ?? null, null, headers, body])).rows[0]?.result);
    } catch (ex) {
      await client.query(PROBE_ROLLBACK).catch(() => undefined);   // keep the caller's transaction usable (it decides whether to roll back)
      throw ex;
    }
    await client.query(PROBE_RELEASE);
    if (result === "enqueued") return true;
    if (result === "duplicate") return false;
    throw new OutboxMessageConflictError(
      `Message id ${messageId} is already in the outbox with different content or in another scope. Message ids are unique across the whole table and a message is immutable once enqueued; use a new message id for a new message.`);
  }

  /**
   * Validate `payload` and store the event `publish` would send. Resolves its message id. Needs `messaging` with the contract declared by
   * `publishes` and loaded (`await messaging.loadContracts()` or `start()`).
   */
  async enqueueEvent(client: PgClientLike, contractName: string, payload: unknown, opts: { correlationId?: string; causationId?: string } = {}): Promise<string> {
    const message = this.validatedMessaging(contractName, false).prepareEvent(contractName, payload, opts);
    await this.enqueue(client, message);
    return message.headers[H.messageId]!;
  }

  /** The command counterpart of `enqueueEvent` (the contract is declared with `sends`). */
  async enqueueCommand(client: PgClientLike, contractName: string, endpoint: string, payload: unknown, opts: { correlationId?: string; causationId?: string } = {}): Promise<string> {
    const message = this.validatedMessaging(contractName, true).prepareCommand(contractName, endpoint, payload, opts);
    await this.enqueue(client, message);
    return message.headers[H.messageId]!;
  }

  private validatedMessaging(contractName: string, command: boolean): Messaging {
    if (!this.messaging) throw new Error("enqueueEvent and enqueueCommand need new PostgresOutboxWriter(scope, messaging); or prepare the message yourself and call enqueue().");
    if (!this.messaging.isValidated(contractName, command)) {
      const declare = command ? "sends" : "publishes";
      throw new OutboxContractNotValidatedError(
        `${contractName} is not declared with registry validation, so it cannot be enqueued in the outbox. Declare it with ${declare}('${contractName}:<version>') (validate defaults to true) and register the contract; a message that skipped validation could otherwise reach every consumer through the shared outbox. Nothing was written.`);
    }
    return this.messaging;
  }
}

// -- store ------------------------------------------------------------------------------------------------------------------
const REAP = "SELECT polytransit_outbox_reap_v1($1, $2) AS n";
const CLAIM = "SELECT seq::text AS seq, message_id::text AS message_id, contract, endpoint, headers::text AS headers, body, attempts, claim_token " +
  "FROM polytransit_outbox_claim_v1($1, $2, ($3::float8 * interval '1 millisecond'), $4, $5, false)";
const COMPLETE = "SELECT polytransit_outbox_complete_v1($1, $2::uuid, $3) AS ok";
const FAIL = "SELECT polytransit_outbox_fail_v1($1, $2::uuid, $3, $4, $5, $6, $7::float8, $8::float8, $9::float8, $10) AS state";
const RELEASE = "SELECT polytransit_outbox_release_v1($1, $2::uuid, $3, $4) AS ok";
const PURGE = "SELECT polytransit_outbox_purge_v1($1, ($2::float8 * interval '1 millisecond')) AS n";
const FAILED = "SELECT message_id::text AS message_id, contract, endpoint, attempts, last_error FROM polytransit_outbox_failed_v1($1, $2)";
const COUNTS = "SELECT state, total::text AS total FROM polytransit_outbox_counts_v1($1)";
const REQUEUE = "SELECT polytransit_outbox_requeue_failed_v1($1, $2::uuid) AS ok";
const DISCARD = "SELECT polytransit_outbox_discard_failed_v1($1, $2::uuid) AS ok";

export interface ClaimResult {
  records: OutboxRecord[];
  /** Rows this call poisoned for using every attempt without a recorded result. */
  abandoned: number;
}

/**
 * The dispatcher's view of the outbox table for one scope. Needs the `pg` package.
 *
 * Give it a connection string (it owns the pool) or an existing `pg` `Pool`. It never creates the table on its own.
 */
export class PostgresOutboxStore {
  readonly scope: string;
  /** Rows poisoned at claim time for using every attempt without a result; a crash loop's only signal. */
  abandoned = 0;
  private pool: PgPoolLike | undefined;
  private opening: Promise<PgPoolLike> | undefined;

  constructor(scope: string, private readonly source: string | PgPoolLike, private readonly log: { error(m: string): void } = console) {
    this.scope = validateScope(scope);
    if (typeof source !== "string") this.pool = source;
  }

  private getPool(): Promise<PgPoolLike> {
    if (this.pool) return Promise.resolve(this.pool);
    this.opening ??= (async () => {
      const pg = await import("pg" as string).catch(() => {
        throw new Error("The PostgreSQL outbox needs the 'pg' package: npm install pg");
      });
      const pool = new pg.default.Pool({ connectionString: this.source as string, max: 5 });
      // An idle connection that drops (a database restart or failover) is emitted as 'error'; unhandled, it would kill the process instead of the loop retrying.
      pool.on("error", (e: Error) => this.log.error(`Outbox '${this.scope}': an idle database connection failed: ${e.message}`));
      return (this.pool = pool as PgPoolLike);
    })();
    // A transient failure must not poison the store: the next call tries again.
    this.opening.catch(() => { this.opening = undefined; });
    return this.opening;
  }

  /** Closes the pool this store created (a pool you passed in is yours to close). */
  async close(): Promise<void> {
    if (typeof this.source === "string" && this.pool) {
      const pool = this.pool;
      this.pool = undefined;
      this.opening = undefined;
      await pool.end?.();
    }
  }

  /**
   * Create the outbox table and indexes if missing (idempotent, serialized by an advisory lock). In production prefer applying
   * `docs/outbox-postgres.sql` and `docs/outbox-postgres-functions.sql` as migrations, so the application role needs no DDL rights. The
   * functions are installed only when missing or older than this build's revision.
   */
  async createSchema(): Promise<void> {
    const pool = await this.getPool();
    // The .NET advisory lock serializes concurrent creators (replicas, or a .NET and a TypeScript process starting together); the table script itself takes none.
    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      try {
        await client.query(`${SCHEMA_LOCK}\n${SCHEMA}`);
        await client.query("COMMIT");
      } catch (ex) {
        await client.query("ROLLBACK").catch(() => undefined);
        throw ex;
      }
    } finally {
      client.release();
    }
    const comment = (await pool.query(`SELECT obj_description(to_regprocedure('${ENQUEUE_SIGNATURE}'), 'pg_proc') AS comment`)).rows[0]?.comment as string | null;
    const installed = /revision (\d+)/.exec(comment ?? "");
    if (!installed || Number(installed[1]) < FUNCTIONS_REVISION) await pool.query(FUNCTIONS);   // never overwrite functions a newer build installed
  }

  /**
   * Claim up to `batchSize` due rows under `leaseMs`; every claim counts as an attempt. Rows that already used `maxAttempts` without a recorded
   * result (a dispatcher crashed holding them) become poison instead of being claimed again.
   */
  async claim(batchSize: number, leaseMs: number, maxAttempts: number): Promise<OutboxRecord[]> {
    return (await this.claimCounted(batchSize, leaseMs, maxAttempts)).records;
  }

  /** `claim`, also returning how many rows this call poisoned. */
  async claimCounted(batchSize: number, leaseMs: number, maxAttempts: number): Promise<ClaimResult> {
    const pool = await this.getPool();
    const token = randomUUID().replaceAll("-", "");
    const client = await pool.connect();
    let rows: any[], abandoned: number;
    try {
      await client.query("BEGIN");
      try {
        abandoned = Number((await guarded(() => client.query(REAP, [this.scope, maxAttempts]))).rows[0].n);
        rows = (await guarded(() => client.query(CLAIM, [this.scope, batchSize, leaseMs, token, maxAttempts]))).rows;
        await client.query("COMMIT");
      } catch (ex) {
        await client.query("ROLLBACK").catch(() => undefined);
        throw ex;
      }
    } finally {
      client.release();
    }
    if (abandoned) {
      this.abandoned += abandoned;
      this.log.error(`Outbox '${this.scope}': ${abandoned} message(s) used all ${maxAttempts} attempts without a recorded result (a dispatcher crashed or was cancelled while holding them) and are now poison; see listFailed()`);
    }
    const records = rows.map((r): OutboxRecord => ({
      seq: r.seq, messageId: r.message_id, contract: r.contract, endpoint: r.endpoint, headers: JSON.parse(r.headers), body: Buffer.from(r.body, "utf8"),
      attempts: r.attempts, claimToken: r.claim_token,
    }));
    records.sort((a, b) => (BigInt(a.seq) < BigInt(b.seq) ? -1 : 1));
    return { records, abandoned };
  }

  /** Mark the row sent. `false` when the claim expired or was replaced (the row is untouched and will be published again). */
  async complete(record: OutboxRecord): Promise<boolean> {
    const pool = await this.getPool();
    return (await guarded(() => pool.query(COMPLETE, [this.scope, record.messageId, record.claimToken]))).rows[0].ok === true;
  }

  /**
   * Record a failed attempt: retry after the backoff delay, or poison when attempts are exhausted or `permanent`. `notSent`: nothing left this
   * process (the broker was unreachable), so the attempt is not charged against `maxAttempts` and the delay grows with the row's age.
   */
  async fail(record: OutboxRecord, error: string, options: ResolvedOutboxOptions, flags: { permanent?: boolean; notSent?: boolean } = {}): Promise<FailOutcome> {
    const pool = await this.getPool();
    const state = (await guarded(() => pool.query(FAIL, [
      this.scope, record.messageId, record.claimToken, flags.permanent ?? false, flags.notSent ?? false, options.maxAttempts,
      options.retryInitialDelayMs / 1000, options.retryMaxDelayMs / 1000, options.retryBackoffFactor, error,
    ]))).rows[0].state as string | null;
    return state === null ? "lost" : state === "failed" ? "poison" : "retry";
  }

  /**
   * Give claimed rows back at once. `countAttempt: false` for rows that were never handed to the transport; `true` for one whose publish was
   * in flight (its outcome is unknown, so the attempt stands).
   */
  async release(records: OutboxRecord[], countAttempt: boolean): Promise<void> {
    if (!records.length) return;
    const pool = await this.getPool();
    for (const r of records) await guarded(() => pool.query(RELEASE, [this.scope, r.messageId, r.claimToken, countAttempt]));
  }

  /** Delete this scope's rows sent more than `retentionMs` ago. Resolves how many. */
  async purgeSent(retentionMs: number): Promise<number> {
    const pool = await this.getPool();
    return Number((await guarded(() => pool.query(PURGE, [this.scope, retentionMs]))).rows[0].n);
  }

  /** This scope's poison rows, oldest failure first. */
  async listFailed(limit = 100): Promise<FailedMessage[]> {
    const pool = await this.getPool();
    const rows = (await guarded(() => pool.query(FAILED, [this.scope, limit]))).rows;
    return rows.map((r) => ({ messageId: r.message_id, contract: r.contract, endpoint: r.endpoint, attempts: r.attempts, lastError: r.last_error }));
  }

  /** Rows per state for this scope (`pending`, `sent`, `failed`): the backlog and poison gauges. */
  async counts(): Promise<{ pending: number; sent: number; failed: number }> {
    const pool = await this.getPool();
    const counts = { pending: 0, sent: 0, failed: 0 };
    for (const r of (await guarded(() => pool.query(COUNTS, [this.scope]))).rows) (counts as Record<string, number>)[r.state] = Number(r.total);
    return counts;
  }

  /** Return one poison row to pending with its attempts reset (after fixing the cause). `false` when there is no such failed row. */
  async requeueFailed(messageId: string): Promise<boolean> {
    const pool = await this.getPool();
    return (await guarded(() => pool.query(REQUEUE, [this.scope, messageId]))).rows[0].ok === true;
  }

  /** Delete one poison row, which also unblocks its ordering key. `false` when there is no such failed row. */
  async discardFailed(messageId: string): Promise<boolean> {
    const pool = await this.getPool();
    return (await guarded(() => pool.query(DISCARD, [this.scope, messageId]))).rows[0].ok === true;
  }
}

// -- dispatcher -------------------------------------------------------------------------------------------------------------
export interface DispatchResult {
  claimed: number;
  sent: number;
  retried: number;
  poisoned: number;
  /** Results that could not be recorded because the claim had expired or been replaced. */
  lost: number;
  /** Rows handed back unattempted (shutdown, or the batch outlasted half the lease). */
  released: number;
}

export interface DispatcherStats {
  sent: number;
  retried: number;
  poisoned: number;
  lost: number;
  roundErrors: number;
  lastError?: string;
}

const sleep = (ms: number, signal?: AbortSignal) => new Promise<void>((resolve) => {
  const t = setTimeout(done, ms);
  function done() { clearTimeout(t); signal?.removeEventListener("abort", done); resolve(); }
  signal?.addEventListener("abort", done, { once: true });
});

/**
 * Publishes committed outbox rows through `transport` and records the result.
 *
 * Run any number of dispatchers per scope: rows are claimed with `FOR UPDATE SKIP LOCKED` under a lease, so no row is dispatched by two at
 * once. `start()` runs the loop in the background; `runOnce()` is one round (tests, or your own scheduler).
 */
export class OutboxDispatcher {
  readonly stats: DispatcherStats = { sent: 0, retried: 0, poisoned: 0, lost: 0, roundErrors: 0 };
  private readonly options: ResolvedOutboxOptions;
  private readonly routes = new Set<string>();
  private loop: Promise<void> | undefined;
  private stopping = new AbortController();
  private startedTransport = false;
  private starting: Promise<void> | undefined;

  constructor(
    private readonly store: PostgresOutboxStore, private readonly transport: MessageTransport, options: OutboxOptions = {},
    private readonly log: { warn(m: string): void; error(m: string): void; info(m: string): void } = console,
  ) {
    this.options = resolveOutboxOptions(options);
  }

  // -- lifecycle --------------------------------------------------------------------------------------------
  /** Start the transport if it is not ready, then dispatch in the background until `stop()`. */
  start(): Promise<void> {
    this.starting ??= this.startOnce().finally(() => { this.starting = undefined; });
    return this.starting;
  }

  private async startOnce(): Promise<void> {
    if (this.loop) return;
    if (!this.transport.isReady) {
      await this.startTransport();
      this.startedTransport = true;
    }
    this.stopping = new AbortController();
    this.loop = this.run(this.stopping.signal);
  }

  /** Start the transport, retrying a transient failure (the broker is not up yet) within `startupRetryTimeoutMs`, like `Messaging.start`. */
  private async startTransport(): Promise<void> {
    const deadline = Date.now() + this.options.startupRetryTimeoutMs;
    let delay = 500;
    for (;;) {
      try {
        await this.transport.start();
        return;
      } catch (ex) {
        await this.transport.stop().catch(() => undefined);   // a half-started transport must not leak its connection; its failure must not hide the start failure
        if (!(ex instanceof StartupError) || !ex.transient || Date.now() >= deadline) throw ex;
        const wait = Math.min(delay, 10_000) * (0.5 + Math.random());
        this.log.warn(`Outbox '${this.store.scope}': the transport is not available yet (${ex.message}); retrying in ${(wait / 1000).toFixed(1)}s`);
        await sleep(wait);
        delay *= 2;
      }
    }
  }

  /** Let the running round finish (bounded by `shutdownTimeoutMs`), release what was not attempted, and stop. */
  async stop(): Promise<void> {
    await this.starting?.catch(() => undefined);   // a stop during a start waits for it, so the loop it launches is the one stopped
    const loop = this.loop;
    this.loop = undefined;
    try {
      if (loop) {
        this.stopping.abort();
        let timer: NodeJS.Timeout | undefined;
        const timedOut = new Promise<"timeout">((resolve) => { timer = setTimeout(() => resolve("timeout"), this.options.shutdownTimeoutMs); });
        if ((await Promise.race([loop.then(() => "done" as const), timedOut])) === "timeout")
          this.log.warn(`Outbox '${this.store.scope}': the running round did not finish within ${this.options.shutdownTimeoutMs} ms; its claims expire with their lease and are published again`);
        clearTimeout(timer);
      }
    } finally {
      if (this.startedTransport) {
        this.startedTransport = false;
        await this.transport.stop();
      }
    }
  }

  private async run(signal: AbortSignal): Promise<void> {
    const o = this.options;
    let nextPurge = Date.now();
    while (!signal.aborted) {
      let idle = true;
      try {
        idle = (await this.runOnce()).claimed === 0;
      } catch (ex) {
        this.stats.roundErrors++;
        this.stats.lastError = `${(ex as Error)?.name ?? "Error"}: ${(ex as Error)?.message ?? String(ex)}`;
        this.log.error(`Outbox '${this.store.scope}': dispatch round failed: ${this.stats.lastError}`);
      }
      if (Date.now() >= nextPurge) {   // its own failure (for example a role without the function) is not a failed dispatch round
        nextPurge = Date.now() + o.purgeIntervalMs;
        try {
          const purged = await this.store.purgeSent(o.retentionMs);
          if (purged) this.log.info(`Outbox '${this.store.scope}': purged ${purged} sent row(s)`);
        } catch (ex) {
          this.log.error(`Outbox '${this.store.scope}': purging sent rows failed (will retry in ${o.purgeIntervalMs} ms): ${(ex as Error).message}`);
        }
      }
      if (idle) await sleep(Math.max(o.pollIntervalMs, 50), signal);
    }
  }

  // -- one round --------------------------------------------------------------------------------------------
  /** Claim a batch, publish each row with its stored message id, record every result. */
  async runOnce(): Promise<DispatchResult> {
    const o = this.options, signal = this.stopping.signal;   // this round's signal: a later start() cannot revive a stopped loop
    const result: DispatchResult = { claimed: 0, sent: 0, retried: 0, poisoned: 0, lost: 0, released: 0 };
    const { records, abandoned } = await this.store.claimCounted(o.batchSize, o.leaseMs, o.maxAttempts);
    result.poisoned += abandoned;
    this.stats.poisoned += abandoned;
    result.claimed = records.length;
    if (!records.length) return result;
    const deadline = Date.now() + o.leaseMs / 2;   // past this, rows still queued could expire before their turn
    let index = 0, attempted = false;   // `attempted`: the row at `index` was handed to the transport (its result, not the row, is what failed)
    try {
      for (; index < records.length; index++) {
        attempted = false;
        if (signal.aborted || Date.now() >= deadline) {
          await this.store.release(records.slice(index), false);
          result.released = records.length - index;
          break;
        }
        attempted = true;
        await this.dispatch(records[index]!, result);
      }
    } catch (ex) {
      // The database failed: hand the rest back at once instead of holding it for the lease. A row whose result was lost stays leased and is
      // published again after its lease (at-least-once); a row that was never attempted is released too.
      await this.store.release(records.slice(attempted ? index + 1 : index), false).catch((e: unknown) =>
        this.log.warn(`Outbox '${this.store.scope}': could not release the rest of a failed batch (${(e as Error).message}); its rows are reclaimed when the lease expires`));
      throw ex;
    }
    return result;
  }

  private async dispatch(record: OutboxRecord, result: DispatchResult): Promise<void> {
    try {
      const message = recordToMessage(record);
      const needed = message.endpoint !== undefined ? TransportCapabilities.Commands : TransportCapabilities.Events;
      if (!hasCapability(this.transport, needed)) requireCapability(this.transport, needed, "The outbox row cannot be dispatched through this transport.");
      const routeKey = message.contract.toString();
      if (message.endpoint === undefined && !this.routes.has(routeKey) && isEventRouteTransport(this.transport)) {
        await this.transport.ensureEventRoute(message.contract);
        this.routes.add(routeKey);
      }
      await this.transport.publish(message);
    } catch (ex) {
      if (ex instanceof UnsupportedTransportCapabilityError) {
        // Never degraded and never worth retrying: a command is not published as an event. Poison it with an explicit reason.
        this.log.error(`Outbox '${this.store.scope}': message ${record.messageId} (${record.contract}) cannot be dispatched: ${ex.message}`);
        await this.recordFailure(record, `unsupported: ${ex.message}`, result, { permanent: true });
        return;
      }
      let label: string;
      try {
        label = classifyPublishOutcome(ex);
      } catch {   // not a publish outcome: a bug or an unexpected provider error
        label = (ex as Error)?.name ?? "Error";
      }
      this.log.warn(`Outbox '${this.store.scope}': publishing message ${record.messageId} (${record.contract}) failed on attempt ${record.attempts} (${label}): ${(ex as Error)?.message ?? String(ex)}`);
      await this.recordFailure(record, `${label}: ${(ex as Error)?.message ?? String(ex)}`, result, { notSent: label === "not-sent" && ex instanceof TransportUnavailableError });   // a missing destination is a configuration problem: charged, unlike an unreachable broker
      return;
    }
    if (await this.store.complete(record)) {
      result.sent++;
      this.stats.sent++;
    } else this.lost(record, result);
  }

  private async recordFailure(record: OutboxRecord, error: string, result: DispatchResult, flags: { permanent?: boolean; notSent?: boolean }): Promise<void> {
    const outcome = await this.store.fail(record, error, this.options, flags);
    if (outcome === "lost") this.lost(record, result);
    else if (outcome === "poison") {
      result.poisoned++;
      this.stats.poisoned++;
      this.log.error(`Outbox '${this.store.scope}': message ${record.messageId} (${record.contract}) is poison after ${record.attempts} attempt(s): ${error}`);
    } else {
      result.retried++;
      this.stats.retried++;
    }
  }

  private lost(record: OutboxRecord, result: DispatchResult): void {
    result.lost++;
    this.stats.lost++;
    this.log.warn(`Outbox '${this.store.scope}': the claim on message ${record.messageId} expired or was replaced before its result was recorded; it will be published again (at-least-once)`);
  }
}
