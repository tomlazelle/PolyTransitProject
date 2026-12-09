import { randomUUID } from "node:crypto";

/** Opt-in consumer idempotency (docs/idempotency.md): remember processed message ids per consumer. */

export type BeginResult = "started" | "duplicate" | "in-progress";

/** Outcome of `tryBegin`. `token` identifies the claim when `result` is "started". */
export interface Claim {
  result: BeginResult;
  token?: string;
}

/**
 * Keyed by `(consumer, messageId)`. `tryBegin` must be atomic: of many concurrent callers for one key exactly one gets "started".
 * "started" means run the handler, then `complete` or `abandon`; "duplicate" means acknowledge without running it;
 * "in-progress" means another worker holds an unexpired lease.
 */
export interface InboxStore {
  tryBegin(consumer: string, messageId: string, leaseMs: number): Promise<Claim>;
  complete(consumer: string, messageId: string): Promise<void>;
  /** Releases this claim only: if the lease expired and another worker took over, that worker's claim is left alone. */
  abandon(consumer: string, messageId: string, token: string): Promise<void>;
  /** Deletes processed records older than `retentionMs` for these consumers only (a store may be shared across applications). */
  purge(retentionMs: number, consumers: readonly string[]): Promise<number>;
}

export interface InboxOptions {
  /** How long one worker may hold a message before another may take it over. Longer than your slowest handler. Default 5 minutes. */
  leaseMs?: number;
  /** How long processed records are kept; a later duplicate runs the handler again. Default 7 days. */
  retentionMs?: number;
  /** How often expired records are purged. Default 1 hour. */
  purgeIntervalMs?: number;
}

/** Development and test store: lives in this process only. */
export class InMemoryInboxStore implements InboxStore {
  private readonly entries = new Map<string, { done: boolean; at: number; token?: string; consumer: string }>();
  constructor(private readonly now: () => number = Date.now) {}

  async tryBegin(consumer: string, messageId: string, leaseMs: number): Promise<Claim> {
    const key = `${consumer}\u0000${messageId}`;
    const t = this.now();
    const e = this.entries.get(key);
    if (e?.done) return { result: "duplicate" };
    if (e && e.at > t) return { result: "in-progress" };
    const token = randomUUID();
    this.entries.set(key, { done: false, at: t + leaseMs, token, consumer });   // no await between check and set: atomic on one event loop
    return { result: "started", token };
  }

  async complete(consumer: string, messageId: string): Promise<void> {
    this.entries.set(`${consumer}\u0000${messageId}`, { done: true, at: this.now(), consumer });
  }

  async abandon(consumer: string, messageId: string, token: string): Promise<void> {
    const key = `${consumer}\u0000${messageId}`;
    const e = this.entries.get(key);
    if (e && !e.done && e.token === token) this.entries.delete(key);
  }

  async purge(retentionMs: number, consumers: readonly string[]): Promise<number> {
    const cutoff = this.now() - retentionMs;
    let n = 0;
    for (const [k, e] of this.entries) if (e.done && e.at < cutoff && consumers.includes(e.consumer)) { this.entries.delete(k); n++; }
    return n;
  }
}

export const INBOX_SCHEMA = `
CREATE TABLE IF NOT EXISTS polytransit_inbox (
    consumer     text        NOT NULL,
    message_id   text        NOT NULL,
    state        text        NOT NULL CHECK (state IN ('processing', 'done')),
    lease_until  timestamptz NOT NULL,
    completed_at timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now(),
    claim_token  text,
    PRIMARY KEY (consumer, message_id)
);
ALTER TABLE polytransit_inbox ADD COLUMN IF NOT EXISTS claim_token text;
CREATE INDEX IF NOT EXISTS polytransit_inbox_done_idx ON polytransit_inbox (completed_at) WHERE state = 'done';
`;

const COMPLETE = `
INSERT INTO polytransit_inbox (consumer, message_id, state, lease_until, completed_at)
VALUES ($1, $2, 'done', now(), now())
ON CONFLICT (consumer, message_id) DO UPDATE SET state = 'done', completed_at = now()
`;

/** The slice of node-postgres' Pool / Client this store uses. */
export interface PgQueryable {
  query(text: string, values?: unknown[]): Promise<{ rows: any[]; rowCount: number | null }>;
}

/**
 * Durable inbox in PostgreSQL (schema: docs/inbox-postgres.sql, shared with the .NET and Python SDKs). Needs the `pg` package.
 * The database clock decides lease expiry. To make your business write and the "processed" mark atomic, pass your own
 * transaction client to `complete(consumer, id, client)`.
 */
export class PostgresInboxStore implements InboxStore {
  private pool: (PgQueryable & { end?: () => Promise<void> }) | undefined;
  private ready: Promise<void> | undefined;

  constructor(private readonly source: string | PgQueryable, private readonly createSchema = true) {
    if (typeof source !== "string") this.pool = source;
  }

  private init(): Promise<void> {
    if (this.ready) return this.ready;
    const attempt = (async () => {
      if (!this.pool) {
        const pg = await import("pg" as string).catch(() => {
          throw new Error("PostgresInboxStore needs the 'pg' package: npm install pg");
        });
        this.pool = new pg.default.Pool({ connectionString: this.source as string });
      }
      if (this.createSchema) await this.pool!.query(INBOX_SCHEMA);
    })();
    this.ready = attempt;
    // A transient failure (the database is not up yet) must not poison the store: the next call tries again.
    attempt.catch(() => { if (this.ready === attempt) this.ready = undefined; });
    return attempt;
  }

  async tryBegin(consumer: string, messageId: string, leaseMs: number): Promise<Claim> {
    await this.init();
    const token = randomUUID();
    const claim = await this.pool!.query(
      `INSERT INTO polytransit_inbox (consumer, message_id, state, lease_until, claim_token)
       VALUES ($1, $2, 'processing', now() + ($3 * interval '1 millisecond'), $4)
       ON CONFLICT (consumer, message_id) DO UPDATE
          SET state = 'processing', lease_until = EXCLUDED.lease_until, claim_token = EXCLUDED.claim_token
        WHERE polytransit_inbox.state = 'processing' AND polytransit_inbox.lease_until < now()
       RETURNING 1`,
      [consumer, messageId, leaseMs, token],
    );
    if (claim.rows.length > 0) return { result: "started", token };
    const look = await this.pool!.query("SELECT state FROM polytransit_inbox WHERE consumer = $1 AND message_id = $2", [consumer, messageId]);
    return { result: look.rows[0]?.state === "done" ? "duplicate" : "in-progress" };
  }

  async complete(consumer: string, messageId: string, client?: PgQueryable): Promise<void> {
    await this.init();
    await (client ?? this.pool!).query(COMPLETE, [consumer, messageId]);
  }

  async abandon(consumer: string, messageId: string, token: string): Promise<void> {
    await this.init();
    await this.pool!.query(
      "DELETE FROM polytransit_inbox WHERE consumer = $1 AND message_id = $2 AND state = 'processing' AND claim_token = $3", [consumer, messageId, token]);
  }

  async purge(retentionMs: number, consumers: readonly string[]): Promise<number> {
    await this.init();
    const r = await this.pool!.query(
      "DELETE FROM polytransit_inbox WHERE state = 'done' AND completed_at < now() - ($1 * interval '1 millisecond') AND consumer = ANY($2::text[])",
      [retentionMs, [...consumers]]);
    return r.rowCount ?? 0;
  }

  /** Closes the pool this store created (not one you passed in). */
  async close(): Promise<void> {
    if (typeof this.source === "string") await this.pool?.end?.();
  }

  get queryable(): PgQueryable | undefined {
    return this.pool;
  }
}

/** Shared by the consumers of one application: owns the store, the settings and the purge schedule. */
export class InboxGuard {
  readonly leaseMs: number;
  readonly retentionMs: number;
  private readonly purgeIntervalMs: number;
  private nextPurge = 0;
  private readonly consumers = new Set<string>();

  constructor(readonly store: InboxStore, options: InboxOptions = {}, private readonly now: () => number = Date.now) {
    this.leaseMs = options.leaseMs ?? 5 * 60_000;
    this.retentionMs = options.retentionMs ?? 7 * 86_400_000;
    this.purgeIntervalMs = options.purgeIntervalMs ?? 3_600_000;
  }

  /** Registers a consumer whose records this application is responsible for purging. */
  register(consumer: string): void {
    this.consumers.add(consumer);
  }

  /** Runs a purge if one is due. Never throws: housekeeping must not fail a message. */
  async purgeIfDue(): Promise<void> {
    const t = this.now();
    if (t < this.nextPurge) return;
    this.nextPurge = t + this.purgeIntervalMs;
    try { await this.store.purge(this.retentionMs, [...this.consumers]); } catch { /* try again at the next interval */ }
  }
}
