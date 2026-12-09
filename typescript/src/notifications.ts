// Contract-change notifications from the registry (docs/contract-notifications.md).
//
// A notification is a reference only ("name:version with this hash was published"), never schema bytes. It is best effort: it can be
// duplicated (dropped here), delayed, reordered or lost, so treat it as a hint to fetch the authoritative contract from the registry.
import { ContractIdentity } from "./contracts.js";

export const NOTIFICATION_EXCHANGE = "polytransit.contracts";
const EVENT_TYPE = "contract.published";

export interface ContractPublished {
  eventId: string;
  name: string;
  version: string;
  hash: string;
  publishedAt: string;
}

export type ParseResult =
  | { result: "event"; event: ContractPublished }
  | { result: "ignored" }
  | { result: "invalid"; error: string };

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const HASH = /^sha256:[0-9a-f]{64}$/;
// RFC 3339 date-time: an explicit offset (Z or +hh:mm) is required, so the instant never depends on the reader's time zone.
const DATE_TIME = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?([Zz]|[+-]\d\d:\d\d)$/;

/** Unknown extra fields are ignored; an unknown `type` is `ignored` (forward compatibility), not an error. */
export function parseNotification(body: Buffer | string): ParseResult {
  let doc: unknown;
  try {
    doc = JSON.parse(typeof body === "string" ? body : body.toString("utf8"));
  } catch (ex) {
    return { result: "invalid", error: `The body is not valid JSON: ${(ex as Error).message}` };
  }
  if (doc === null || typeof doc !== "object" || Array.isArray(doc)) return { result: "invalid", error: "The body must be a JSON object." };
  const o = doc as Record<string, unknown>;
  const text = (k: string): string | undefined => (typeof o[k] === "string" ? (o[k] as string) : undefined);

  const type = text("type");
  if (type === undefined) return { result: "invalid", error: "type is required." };
  if (type !== EVENT_TYPE) return { result: "ignored" };
  const eventId = text("eventId");
  if (eventId === undefined || !UUID.test(eventId)) return { result: "invalid", error: "eventId must be a UUID string." };
  const name = text("name");
  const version = text("version");
  try {
    new ContractIdentity(name ?? "", "1.0");
  } catch {
    return { result: "invalid", error: "name must be a valid contract name." };
  }
  try {
    new ContractIdentity("a.b", version ?? "");
  } catch {
    return { result: "invalid", error: "version must be dotted numeric, such as 1.0." };
  }
  const hash = text("hash");
  if (hash === undefined || !HASH.test(hash)) return { result: "invalid", error: "hash must be sha256: followed by 64 lowercase hex digits." };
  const publishedAt = text("publishedAt");
  if (publishedAt === undefined || !DATE_TIME.test(publishedAt) || Number.isNaN(Date.parse(publishedAt)))
    return { result: "invalid", error: "publishedAt must be an RFC 3339 date-time." };
  return { result: "event", event: { eventId, name: name!, version: version!, hash, publishedAt } };
}

/** Remembers the most recent distinct event ids. A repeat does not refresh its position. */
export class NotificationDeduper {
  private readonly seen = new Set<string>(); // insertion order = age
  constructor(private readonly capacity = 1024) {}

  tryAdd(eventId: string): boolean {
    if (this.seen.has(eventId)) return false;
    this.seen.add(eventId);
    while (this.seen.size > this.capacity) this.seen.delete(this.seen.values().next().value as string);
    return true;
  }
}

export type NotificationHandler = (event: ContractPublished) => Promise<void> | void;
export type ResyncHandler = () => Promise<void> | void;
