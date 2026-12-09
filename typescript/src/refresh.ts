/**
 * Runtime contract refresh (docs/contract-refresh.md).
 *
 * A refresh fetches one contract from the registry, checks it, compiles a replacement validator and only then adds it to the
 * loaded set. Anything that goes wrong leaves the loaded set exactly as it was, and a loaded version is never modified: a
 * registry that answers with different content for it is reported as a conflict.
 */
import { SchemaValidator, type Contract, type ContractIdentity } from "./contracts.js";
import type { RegistryContract } from "./registry.js";

export type RefreshOutcome =
  | "loaded"        // a new entry was added
  | "unchanged"     // the registry agrees with what is loaded
  | "conflict"      // a loaded (immutable) version has different content in the registry: kept as it was
  | "rejected"      // wrong identity, schema type or hash
  | "invalidSchema" // the schema does not compile
  | "notFound"      // the registry has no such contract (yet)
  | "unavailable";  // the registry could not be asked, or refused to answer

export interface RefreshResult {
  identity: ContractIdentity;
  outcome: RefreshOutcome;
  reason?: string;
  hash?: string;
}

/** Thrown by a fetch function when the registry answered with something unusable (an error with `rejected === true` counts too). */
export class ContractRejected extends Error {
  readonly rejected = true;
}

/** Thrown by a fetch function when the registry has no such contract (an error with `notFound === true` counts too). */
export class ContractNotFound extends Error {
  readonly notFound = true;
}

export type Fetch = (identity: ContractIdentity) => Promise<RegistryContract>;

const HASH = /^sha256:[0-9a-f]{64}$/;

export interface Decision {
  outcome: RefreshOutcome;
  reason?: string;
  validator?: SchemaValidator;
}

/** Pure decision for one fetched contract (conformance/refresh). The compiled validator is returned when loaded. */
export function decide(identity: ContractIdentity, loadedHash: string | null | undefined, body: Partial<RegistryContract>, expectedHash?: string | null): Decision {
  if (body.name !== identity.name) return { outcome: "rejected", reason: `The registry answered with name '${body.name}' for ${identity}.` };
  if (body.version !== identity.version) return { outcome: "rejected", reason: `The registry answered with version '${body.version}' for ${identity}.` };
  if (body.schemaType !== "json-schema" || body.schemaVersion !== "2020-12")
    return { outcome: "rejected", reason: `${identity} uses an unsupported schema ${body.schemaType}/${body.schemaVersion}.` };
  const got = body.hash;
  if (typeof got !== "string" || !HASH.test(got)) return { outcome: "rejected", reason: `The registry returned no valid hash for ${identity}.` };
  if (expectedHash && got !== expectedHash)
    return { outcome: "rejected", reason: `The hash for ${identity} differs from the one in the notification (notification ${expectedHash}, registry ${got}).` };
  if (loadedHash) {
    if (got === loadedHash) return { outcome: "unchanged" };
    return {
      outcome: "conflict",
      reason: `${identity} is immutable but the registry now has different content (loaded ${loadedHash}, registry ${got}); keeping what is loaded.`,
    };
  }
  try {
    return { outcome: "loaded", validator: new SchemaValidator(body.schema as object) };
  } catch (ex) {
    return { outcome: "invalidSchema", reason: `${identity} has a schema that does not compile: ${(ex as Error).message}` };
  }
}

type Log = (level: "info" | "warn" | "error", msg: string) => void;

/** The loaded contracts. Readers see a whole snapshot; a refresh replaces it in one step, so nothing half-built is ever visible. */
export class ContractStore {
  private map: ReadonlyMap<string, Contract> = new Map();
  private readonly inflight = new Map<string, Promise<RefreshResult>>();
  readonly stats: Record<string, number> = {};

  constructor(private readonly log: Log = () => {}) {}

  get items(): ReadonlyMap<string, Contract> {
    return this.map;
  }

  get(identity: ContractIdentity): Contract | undefined {
    return this.map.get(identity.toString());
  }

  has(identity: ContractIdentity): boolean {
    return this.map.has(identity.toString());
  }

  add(contract: Contract): void {
    this.map = new Map(this.map).set(contract.identity.toString(), contract);
  }

  isRefreshing(identity: ContractIdentity): boolean {
    return this.inflight.has(identity.toString());
  }

  /** Fetch, check and add `identity`. Concurrent calls for one identity share a single fetch. */
  refresh(identity: ContractIdentity, fetch: Fetch, expectedHash?: string): Promise<RefreshResult> {
    const key = identity.toString();
    let shared = this.inflight.get(key);
    if (!shared) {
      shared = this.run(identity, fetch, expectedHash).finally(() => this.inflight.delete(key));
      this.inflight.set(key, shared);
    }
    // The fetch is shared, but each caller keeps its own check: a notification that announced hash X must not get a success for a
    // registry answer with hash Y just because a reconcile fetched it first.
    return shared.then((r) =>
      expectedHash && (r.outcome === "loaded" || r.outcome === "unchanged") && r.hash && r.hash !== expectedHash
        ? this.done({
            identity, outcome: "rejected", hash: r.hash,
            reason: `The hash for ${identity} differs from the one in the notification (notification ${expectedHash}, registry ${r.hash}).`,
          })
        : r);
  }

  /** Resolves when no fetch is running. */
  async idle(): Promise<void> {
    await Promise.allSettled([...this.inflight.values()]);
  }

  private async run(identity: ContractIdentity, fetch: Fetch, expectedHash?: string): Promise<RefreshResult> {
    let body: RegistryContract;
    try {
      body = await fetch(identity);
    } catch (ex) {
      const e = ex as { notFound?: boolean; rejected?: boolean };
      return this.done({ identity, outcome: e?.notFound === true ? "notFound" : e?.rejected === true ? "rejected" : "unavailable", reason: (ex as Error).message });
    }
    const current = this.get(identity);
    const d = decide(identity, current?.hash, body, expectedHash);
    if (d.outcome === "loaded" && d.validator) this.add({ identity, hash: body.hash, validator: d.validator }); // the single publishing step
    return this.done({ identity, outcome: d.outcome, reason: d.reason, hash: typeof body.hash === "string" ? body.hash : undefined });
  }

  private done(r: RefreshResult): RefreshResult {
    this.stats[r.outcome] = (this.stats[r.outcome] ?? 0) + 1;
    const text = `Contract refresh of ${r.identity}: ${r.outcome}${r.reason ? ` (${r.reason})` : ""}`;
    this.log(r.outcome === "loaded" || r.outcome === "unchanged" ? "info" : r.outcome === "notFound" || r.outcome === "unavailable" ? "warn" : "error", text);
    return r;
  }
}
