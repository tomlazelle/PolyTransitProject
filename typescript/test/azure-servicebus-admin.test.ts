// PT-984: failed-message management on Azure Service Bus from TypeScript (docs/azure-service-bus-typescript.md, docs/failed-messages-design.md).
// The first group needs no broker: a fake client drives the paths a healthy emulator cannot (a refused permission, a copy the broker rejects midway, a lock lost after the copy was accepted).
// The second runs against the Service Bus emulator (POLYTRANSIT_ASB_CONNECTION_STRING, docker-compose.servicebus.yml): real dead letters from a failing consumer, inspected, counted and replayed.
// Topics conf.az30.. are used here (azure-servicebus.test.ts uses the first ones, the reliability file 20..29); each emulator topic is used once, so start a fresh emulator per run.
import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";
import { ContractIdentity, TransportCapabilities, TransportResourceMissingError, UnsupportedTransportCapabilityError, type InboundResult, type InboundTransportMessage, type OutboundTransportMessage } from "../src/index.js";
import { RetrySchedule } from "../src/retry.js";
import { AzureFailedMessageAdmin, AzureServiceBusTransport } from "../src/azure-servicebus.js";
import { buildCopy, describe as describeMessage, pairsFromDescription } from "../src/azure-servicebus-admin.js";

const EMULATOR = process.env.POLYTRANSIT_ASB_CONNECTION_STRING;
const emulator = EMULATOR ? describe : describe.skip;
const APP = "azapp1";
const NOT_REAL = "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=s;UseDevelopmentEmulator=true;";

let topicCounter = 30;
const nextTopic = () => {
  const n = topicCounter++;
  if (n >= 40) throw new Error("the emulator configuration has 40 topics; add more to conformance/servicebus/emulator-config.json");
  return `conf.az${String(n).padStart(2, "0")}`;
};
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(predicate: () => boolean | Promise<boolean>, timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await predicate())) {
    if (Date.now() > deadline) throw new Error("timed out waiting");
    await wait(100);
  }
}

// -- no broker needed --------------------------------------------------------------------------------------------------
const described = (reason: string, pairs: Record<string, string>) => reason + Object.entries(pairs).map(([k, v]) => `; ${k}=${v}`).join("");

function parked(mid = "m-1", extra: { reason?: string; description?: string; props?: Record<string, string>; seq?: number; delivery?: number } = {}): any {
  return {
    applicationProperties: { "x-message-id": mid, "x-message-type": "orders.placed", "x-contract-version": "1.0", "x-source": "shop", "x-correlation-id": "corr", "x-causation-id": "cause", traceparent: "00-abc-def-01", ...extra.props },
    deadLetterReason: extra.reason ?? "fault", deadLetterErrorDescription: extra.description, deliveryCount: extra.delivery ?? 0, messageId: "broker-" + mid, sequenceNumber: extra.seq ?? 1,
    body: Buffer.from('{"secret":1}'), contentType: "application/json", correlationId: "corr",
  };
}

describe("describing a dead-lettered message", () => {
  it("declares inspect, count and replay and nothing that removes", () => {
    const t = new AzureServiceBusTransport("billing", { connectionString: NOT_REAL, useManagementApi: false });
    for (const c of [TransportCapabilities.FailedMessageInspect, TransportCapabilities.FailedMessageCount, TransportCapabilities.FailedMessageReplay]) expect(t.capabilities & c).toBe(c);
    expect(Object.keys(TransportCapabilities).filter((k) => /purge/i.test(k))).toEqual([]);   // purge is reserved, not even a flag
  });

  it("reads a fault written by the Python adapter from its description", () => {
    const description = described("gave up", { "x-error-timestamp": "2026-12-18T10:00:00.000Z", "x-error-consumer": "azapp1" });
    const r = describeMessage(parked("m-1", { description, props: { "x-retry-count": "4" } }), "orders.placed/Subscriptions/azapp1", "orders.placed/Subscriptions/azapp1/$deadletterqueue", "deadLetter", false);
    expect([r.messageId, r.contract, r.contractVersion, r.sourceApplication]).toEqual(["m-1", "orders.placed", "1.0", "shop"]);
    expect(r.failureStage).toBe("consumer-processing");
    expect(r.consumerApplication).toBe("azapp1");
    expect(r.lastFailedAt).toBe("2026-12-18T10:00:00.000Z");
    expect(r.firstFailedAt).toBeNull();
    expect(r.attempts).toBe(5);                       // x-retry-count + 1
    expect([r.nativeReason, r.nativeDescription]).toEqual(["fault", description]);
    expect(r.payload).toBeNull();
    expect(r.sizeBytes).toBe(12);
    expect([r.correlationId, r.causationId, r.traceparent]).toEqual(["corr", "cause", "00-abc-def-01"]);
    expect(r.provider).toBe("azure-service-bus");
  });

  it("shows only the failing paths of an invalid message unless the payload was asked for", () => {
    const errors = JSON.stringify([{ path: "$.text", message: "'secret-value' must be shorter" }]);
    const description = described("bad shape", { "x-invalid-errors": errors, "x-invalid-timestamp": "2026-12-18T10:00:00Z", "x-invalid-consumer": "azapp1" });
    const hidden = describeMessage(parked("m-1", { reason: "invalid", description }), "e", "n", "deadLetter", false);
    expect(hidden.failureStage).toBe("validation");
    expect(hidden.consumerApplication).toBe("azapp1");
    expect(hidden.diagnostics).toBe('[{"path":"$.text"}]');
    expect(hidden.lastFailedAt).toBe("2026-12-18T10:00:00.000Z");
    const shown = describeMessage(parked("m-1", { reason: "invalid", description }), "e", "n", "deadLetter", true);
    expect(shown.diagnostics).toContain("secret-value");
    expect(shown.payload).toBe('{"secret":1}');
  });

  it("reads a diagnostic written as a property the same way", () => {
    const r = describeMessage(parked("m-1", { description: "gave up", props: { "x-error-consumer": "billing", "x-error-timestamp": "2026-12-18T10:00:00Z" } }), "e", "n", "deadLetter", false);
    expect([r.consumerApplication, r.lastFailedAt]).toEqual(["billing", "2026-12-18T10:00:00.000Z"]);
  });

  it("says what a broker dead-letter and a transfer dead-letter know and nothing more", () => {
    const broker = describeMessage(parked("m-1", { reason: "MaxDeliveryCountExceeded", description: "too many", delivery: 10, props: { "x-retry-count": "2" } }), "e", "n", "deadLetter", false);
    expect([broker.failureStage, broker.consumerApplication, broker.lastFailedAt, broker.attempts]).toEqual([null, null, null, 10]);
    const transfer = describeMessage(parked("m-1", { reason: "x" }), "e", "n", "transferDeadLetter", false);
    expect([transfer.failureStage, transfer.attempts]).toEqual(["forwarding", null]);
    expect(describeMessage(parked("m-1", { props: { "x-error-timestamp": "yesterday" } }), "e", "n", "deadLetter", false).lastFailedAt).toBeNull();   // not a time: absent, not guessed
  });

  it("never invents diagnostics from a truncated description", () => {
    const cut = described("bad shape", { "x-invalid-errors": JSON.stringify([{ path: "$.a", message: "x".repeat(5000) }]).slice(0, 80), "x-invalid-timestamp": "t" });
    expect(describeMessage(parked("m-1", { reason: "invalid", description: cut }), "e", "n", "deadLetter", false).diagnostics).toBeNull();
    expect(pairsFromDescription(undefined)).toEqual({});
  });

  it("treats a header a foreign writer garbled as unknown", () => {
    const r = describeMessage(parked("m-1", { props: { "x-replay-count": "²", "x-retry-count": "x" } }), "e", "n", "deadLetter", false);
    expect([r.replayCount, r.attempts]).toEqual([0, null]);
    expect(buildCopy(parked("m-1", { props: { "x-replay-count": "²" } }), null, "q").applicationProperties!["x-replay-count"]).toBe("1");
  });

  it("builds a replacement that keeps identity, drops failure state and targets the failing application", () => {
    const original = parked("m-1", {
      description: "gave up",
      props: { "x-error-consumer": "azapp1", "x-error-timestamp": "t", "x-retry-count": "3", "x-retry-reason": "r", "x-retry-timestamp": "t", "x-invalid-errors": "[]", "x-target-application": "someone-else", "x-replay-count": "2", DeadLetterReason: "fault" },
    });
    const copy = buildCopy(original, "azapp1", "orders.placed/Subscriptions/azapp1");
    const props = copy.applicationProperties as Record<string, string>;
    expect([props["x-message-id"], props["x-correlation-id"], props["x-causation-id"], props.traceparent]).toEqual(["m-1", "corr", "cause", "00-abc-def-01"]);
    expect(Object.keys(props).filter((k) => /^(x-error-|x-invalid-|x-retry-|DeadLetter)/.test(k))).toEqual([]);
    expect([props["x-target-application"], props["x-replay-count"]]).toEqual(["azapp1", "3"]);
    expect(props["x-replayed-from"]).toBe("orders.placed/Subscriptions/azapp1/$deadletterqueue");
    expect(props["x-replayed-at"]).toMatch(/Z$/);
    expect(copy.messageId).not.toBe("broker-m-1");
    expect(String(copy.messageId)).toHaveLength(32);   // a fresh broker id
    expect((buildCopy(original, null, "q").applicationProperties as Record<string, string>)["x-target-application"]).toBeUndefined();   // commands are not targeted
  });
});

/** A receiver and a sender over a list of parked messages. */
class FakeLink {
  sent: any[] = [];
  completed: any[] = [];
  abandoned: any[] = [];
  private locked = new Set<any>();
  private peeked = 0;
  sendFailsAt: number | null = null;
  sendError: unknown = null;
  completeFails = false;
  openError: unknown = null;
  constructor(readonly messages: any[]) {}
  async peekMessages(n: number) { if (this.openError) throw this.openError; const out = this.messages.slice(this.peeked, this.peeked + n); this.peeked += out.length; return out; }
  async receiveMessages(n: number) {
    if (this.openError) throw this.openError;
    const out = this.messages.filter((m) => !this.locked.has(m) && !this.completed.includes(m) && !this.abandoned.includes(m)).slice(0, n);
    out.forEach((m) => this.locked.add(m));
    return out;
  }
  async sendMessages(m: any) {
    if (this.sendError && (this.sendFailsAt === null || this.sent.length === this.sendFailsAt)) throw this.sendError;
    this.sent.push(m);
  }
  async completeMessage(m: any) { if (this.completeFails) throw Object.assign(new Error("lock lost"), { code: "MessageLockLost" }); this.completed.push(m); }
  async abandonMessage(m: any) { this.abandoned.push(m); }
  async close() {}
}
const serviceBusError = (code: string, message = code) => Object.assign(new Error(message), { name: "ServiceBusError", code });
const FAKE_OPTIONS = { connectionString: NOT_REAL, useManagementApi: false } as const;

function adminOver(link: FakeLink, audit?: (l: string) => void): AzureFailedMessageAdmin {
  const admin = new AzureFailedMessageAdmin(FAKE_OPTIONS, audit);
  (admin as any).openClient = () => ({ createReceiver: () => link, createSender: () => link, close: async () => {} });
  return admin;
}
const three = () => [1, 2, 3].map((i) => parked(`m-${i}`, { seq: i }));

describe("replaying with a fake client", () => {
  it("stops at a copy the broker rejects midway, leaves the original and reports who got through", async () => {
    const lines: string[] = [];
    const link = new FakeLink(three());
    link.sendError = new Error("broker said no");
    link.sendFailsAt = 1;
    const report = await adminOver(link, (l) => lines.push(l)).replayEvents("orders.placed", APP, { limit: 10 });
    expect(report.messageIds).toEqual(["m-1"]);
    expect(report.failure).toContain("m-2 was not accepted");
    expect(report.incomplete).toBe(false);
    expect(link.completed.map((m) => m.sequenceNumber)).toEqual([1]);                        // only the accepted copy's original was settled
    expect(link.abandoned.map((m) => m.sequenceNumber).sort()).toEqual([2, 3]);              // the rejected one and the rest were released, never lost
    expect(lines[0]).toBe("replayed orders.placed/Subscriptions/azapp1 m-1");
    expect(lines[1]).toMatch(/^replay stopped orders.placed\/Subscriptions\/azapp1 m-2/);
  });

  it("reports a lock lost after the copy was accepted as a possible duplicate", async () => {
    const link = new FakeLink(three().slice(0, 1));
    link.completeFails = true;
    const report = await adminOver(link).replayEvents("orders.placed", APP);
    expect(report.messageIds).toEqual(["m-1"]);
    expect(report.failure).toContain("accepted but the original could not be removed");
  });

  it("loses nothing when the audit sink throws", async () => {
    const report = await adminOver(new FakeLink(three().slice(0, 1)), () => { throw new Error("sink down"); }).replayEvents("orders.placed", APP);
    expect(report.messageIds).toEqual(["m-1"]);
    expect(report.failure).toBeNull();
  });

  it("replays exactly the named ids, complete, and stops a limit incomplete", async () => {
    const link = new FakeLink(three());
    const byId = await adminOver(link).replayEvents("orders.placed", APP, { messageIds: ["m-2"] });
    expect(byId.messageIds).toEqual(["m-2"]);
    expect(byId.incomplete).toBe(false);                                                    // naming ids is complete once they were handled
    expect(link.completed.map((m) => m.sequenceNumber)).toEqual([2]);
    const limited = await adminOver(new FakeLink(three())).replayEvents("orders.placed", APP, { limit: 2 });
    expect(limited.messageIds).toEqual(["m-1", "m-2"]);
    expect(limited.incomplete).toBe(true);
  });

  it("reports who got through when a permission is refused midway and releases everything it still holds", async () => {
    const link = new FakeLink(three());
    link.sendError = serviceBusError("UnauthorizedAccess", "401 Unauthorized: no Send claim");
    link.sendFailsAt = 1;
    const lines: string[] = [];
    const report = await adminOver(link, (l) => lines.push(l)).replayEvents("orders.placed", APP, { limit: 10 });
    expect(report.messageIds).toEqual(["m-1"]);
    expect(report.failure).toContain("The replay stopped after 1 message(s)");               // a report, not an exception: m-1 is already gone
    expect(link.completed.map((m) => m.sequenceNumber)).toEqual([1]);
    expect(link.abandoned.map((m) => m.sequenceNumber).sort()).toEqual([2, 3]);               // the refused one and the unlooked-at rest are not left locked
    expect(lines.at(-1)).toMatch(/^replay stopped orders.placed\/Subscriptions\/azapp1:/);
  });

  it("reaches in a dry run as far as a real run would and reports incomplete by the same rule", async () => {
    const many = (n: number) => Array.from({ length: n }, (_, i) => parked(`m-${i + 1}`, { seq: i + 1 }));
    const atBoundary = await adminOver(new FakeLink(many(300))).replayEvents("orders.placed", APP, { limit: 250, dryRun: true });
    expect([atBoundary.messageIds.length, atBoundary.incomplete]).toEqual([250, true]);          // the limit stopped it on a page boundary: more remain
    const far = await adminOver(new FakeLink(many(1200))).replayEvents("orders.placed", APP, { messageIds: ["m-1100"], dryRun: true });
    expect([far.messageIds, far.incomplete]).toEqual([[], true]);                                  // beyond the 1000-message reach of a real run
  });

  it("surfaces a wrong or expired credential as itself, not as a missing role", async () => {
    const link = new FakeLink(three());
    link.openError = serviceBusError("UnauthorizedAccess", "InvalidSignature: the token has an invalid signature");
    const e = await adminOver(link).inspectEvents("orders.placed", APP).then(() => null, (x) => x);
    expect(e).not.toBeInstanceOf(UnsupportedTransportCapabilityError);
    expect(e.message).toContain("InvalidSignature");
  });

  it("says the destination is missing when the copy cannot be sent, not that nothing is parked", async () => {
    const link = new FakeLink(three());
    link.sendError = serviceBusError("MessagingEntityNotFound", "gone");
    const e = await adminOver(link).replayCommands("billing", "orders.charge").then(() => null, (x) => x);
    expect(e).toBeInstanceOf(TransportResourceMissingError);
    expect(e.message).toContain("nowhere to replay to");
    expect(link.abandoned).toHaveLength(3);                                                        // nothing stays locked
  });

  it("peeks in a dry run and changes nothing", async () => {
    const link = new FakeLink(three());
    const report = await adminOver(link).replayEvents("orders.placed", APP, { dryRun: true });
    expect(report.dryRun).toBe(true);
    expect(report.messageIds).toEqual(["m-1", "m-2", "m-3"]);
    expect([link.sent.length, link.completed.length, link.abandoned.length]).toEqual([0, 0, 0]);
  });

  it.each([["inspect", TransportCapabilities.FailedMessageInspect], ["count", TransportCapabilities.FailedMessageCount], ["replay", TransportCapabilities.FailedMessageReplay]] as const)(
    "refuses %s by name before changing anything when the permission is missing", async (operation, capability) => {
      const link = new FakeLink(three());
      link.openError = serviceBusError("UnauthorizedAccess", "401 Unauthorized: no Listen claim");
      const admin = adminOver(link);
      const call = operation === "inspect" ? admin.inspectEvents("orders.placed", APP) : operation === "count" ? admin.countEvents("orders.placed", APP) : admin.replayEvents("orders.placed", APP);
      const error = await call.then(() => null, (e) => e);
      expect(error).toBeInstanceOf(UnsupportedTransportCapabilityError);
      expect(error.capability).toBe(capability);
      expect(link.sent.length + link.completed.length).toBe(0);
    });

  it("names a missing entity", async () => {
    const link = new FakeLink([]);
    link.openError = serviceBusError("MessagingEntityNotFound", "gone");
    for (const call of [adminOver(link).inspectEvents("orders.placed", APP), adminOver(link).replayEvents("orders.placed", APP)]) {
      const error = await call.then(() => null, (e) => e);
      expect(error).toBeInstanceOf(TransportResourceMissingError);
      expect(error.message).toContain("orders.placed/Subscriptions/azapp1");
    }
  });

  it("refuses a source that is not one of the two dead-letter queues rather than reading the other", async () => {
    for (const bad of ["deadletter", "DEAD_LETTER", ""]) {
      await expect(adminOver(new FakeLink(three())).inspectEvents("orders.placed", APP, { source: bad as any })).rejects.toThrow(/source must be/);
      await expect(adminOver(new FakeLink(three())).countEvents("orders.placed", APP, bad as any)).rejects.toThrow(/source must be/);
    }
  });

  it.each([0, 1001])("refuses the limit %s", async (limit) => {
    await expect(adminOver(new FakeLink([])).inspectEvents("orders.placed", APP, { limit })).rejects.toThrow(/between 1 and 1000/);
    await expect(adminOver(new FakeLink([])).replayEvents("orders.placed", APP, { limit })).rejects.toThrow(/between 1 and 1000/);
  });
});

// -- the emulator ------------------------------------------------------------------------------------------------------
function message(topic: string, text: string): OutboundTransportMessage {
  const id = randomUUID();
  const envelope = { messageId: id, messageType: topic, contractVersion: "1.0", timestamp: "2026-01-01T00:00:00.000Z", source: "azproducer", payload: { text } };
  return { contract: ContractIdentity.parse(`${topic}:1.0`), body: Buffer.from(JSON.stringify(envelope)), headers: { "x-message-id": id, "x-message-type": topic, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "azproducer" } };
}

class Script {
  seen: InboundTransportMessage[] = [];
  constructor(private readonly decide: (m: InboundTransportMessage) => InboundResult) {}
  async handle(m: InboundTransportMessage): Promise<InboundResult> { this.seen.push(m); return this.decide(m); }
}

async function transports(topic: string, app: string, handler: Script) {
  const o = { connectionString: EMULATOR!, useManagementApi: false, operationTimeoutMs: 10_000, maxRetries: 1 };
  const consumer = new AzureServiceBusTransport(app, o);
  const producer = new AzureServiceBusTransport("azproducer", o);
  producer.declarePublisher(ContractIdentity.parse(`${topic}:1.0`));
  await consumer.start();
  await producer.start();
  await consumer.startConsuming([{ contract: ContractIdentity.parse(`${topic}:1.0`), handler, command: false }], { retry: new RetrySchedule(5, 0, 0, 1, false), shutdownTimeoutMs: 5000 });
  return { close: async () => { await producer.stop(); await consumer.stop(); } };
}

async function parkFaults(topic: string, n: number): Promise<string[]> {
  const handler = new Script(() => ({ disposition: "fault", reason: "dependency was down", errors: [] }));
  const t = await transports(topic, APP, handler);
  const ids: string[] = [];
  try {
    const producer = new AzureServiceBusTransport("azproducer", { connectionString: EMULATOR!, useManagementApi: false });
    producer.declarePublisher(ContractIdentity.parse(`${topic}:1.0`));
    await producer.start();
    for (let i = 0; i < n; i++) { const m = message(topic, String(i)); ids.push(m.headers["x-message-id"]!); await producer.publish(m); }
    await producer.stop();
    await until(() => handler.seen.length >= n);
    await wait(1000);
  } finally { await t.close(); }
  return ids;
}
const emulatorAdmin = (audit?: (l: string) => void) => new AzureFailedMessageAdmin({ connectionString: EMULATOR!, useManagementApi: false, operationTimeoutMs: 10_000, maxRetries: 1 }, audit);

emulator("failed messages on the Service Bus emulator", () => {
  it("shows the dead letters, counts them and leaves them untouched", async () => {
    const topic = nextTopic();
    const ids = await parkFaults(topic, 3);
    const admin = emulatorAdmin();
    try {
      const records = await admin.inspectEvents(topic, APP);
      expect(records.map((r) => r.messageId).sort()).toEqual([...ids].sort());
      const r = records[0]!;
      expect([r.failureStage, r.consumerApplication, r.nativeReason]).toEqual(["consumer-processing", APP, "fault"]);
      expect(r.lastFailedAt).toBeTruthy();
      expect([r.originalDestination, r.contract]).toEqual([`${topic}/Subscriptions/${APP}`, topic]);
      expect(r.nativeAddress.endsWith("/$deadletterqueue")).toBe(true);
      expect(r.payload).toBeNull();
      expect((await admin.inspectEvents(topic, APP, { showPayload: true }))[0]!.payload).toBeTruthy();
      expect((await admin.inspectEvents(topic, APP)).map((x) => x.messageId)).toEqual(records.map((x) => x.messageId));   // peek: nothing was consumed, order unchanged
      expect(await admin.countEvents(topic, APP)).toEqual({ count: 3, exact: true, method: "peek" });                      // the emulator has no management API
      expect(await admin.inspectEvents(topic, APP, { limit: 2 })).toHaveLength(2);
      await expect(admin.inspectEvents("conf.does-not-exist", APP)).rejects.toBeInstanceOf(TransportResourceMissingError);
    } finally { await admin.close(); }
  }, 120_000);

  it("replays by dry run, by id and from two operators without replaying a message twice", async () => {
    const topic = nextTopic();
    const ids = await parkFaults(topic, 4);
    const audit: string[] = [];
    const admin = emulatorAdmin((l) => audit.push(l)), other = emulatorAdmin();
    try {
      const dry = await admin.replayEvents(topic, APP, { dryRun: true });
      expect(dry.dryRun).toBe(true);
      expect([...dry.messageIds].sort()).toEqual([...ids].sort());
      expect((await admin.countEvents(topic, APP)).count).toBe(4);                                                          // nothing sent, nothing settled

      const one = await admin.replayEvents(topic, APP, { messageIds: [ids[0]!] });
      expect(one.messageIds).toEqual([ids[0]]);
      expect(one.failure).toBeNull();
      expect((await admin.countEvents(topic, APP)).count).toBe(3);
      expect(audit.some((l) => l.startsWith("replayed ") && l.includes(ids[0]!))).toBe(true);

      const both = await Promise.all([admin.replayEvents(topic, APP, { limit: 10 }), other.replayEvents(topic, APP, { limit: 10 })]);
      expect(both.flatMap((r) => r.messageIds).sort()).toEqual(ids.slice(1).sort());                                        // each remaining message exactly once between them
      expect((await admin.countEvents(topic, APP)).count).toBe(0);
    } finally { await admin.close(); await other.close(); }

    // The replays are delivered to the failing application, with identity and the audit trail intact.
    const healthy = new Script(() => ({ disposition: "ack", errors: [] }));
    const t = await transports(topic, APP, healthy);
    try { await until(() => healthy.seen.length >= 4); } finally { await t.close(); }
    expect(healthy.seen.map((m) => m.headers["x-message-id"]).sort()).toEqual([...ids].sort());
    expect(healthy.seen.every((m) => m.headers["x-replay-count"] === "1" && m.headers["x-error-consumer"] === undefined && (m.headers["x-retry-count"] ?? "0") === "0")).toBe(true);
  }, 180_000);

  it("names a missing command queue and creates nothing", async () => {
    const admin = emulatorAdmin();
    try {
      await expect(admin.inspectCommands("nobody", "conf.az00")).rejects.toThrow(/nobody\/conf\.az00\._command/);
      await expect(admin.replayCommands("nobody", "conf.az00")).rejects.toThrow(/nobody\/conf\.az00\._command/);
    } finally { await admin.close(); }
  }, 60_000);
});
