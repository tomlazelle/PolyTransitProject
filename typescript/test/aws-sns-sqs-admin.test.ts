// PT-984: failed-message management on AWS SNS/SQS from TypeScript (docs/aws-sns-sqs-typescript.md, docs/failed-messages-design.md).
// The first group needs no broker: a fake SQS client drives the paths LocalStack cannot (a missing permission, a send that fails midway, a delete that fails after the copy was accepted).
// The second runs against LocalStack (POLYTRANSIT_AWS_ENDPOINT_URL): real parked messages from a failing consumer, inspected, counted and replayed.
import { randomUUID } from "node:crypto";
import { CreateQueueCommand, DeleteQueueCommand, GetQueueAttributesCommand, GetQueueUrlCommand, SendMessageCommand, SQSClient } from "@aws-sdk/client-sqs";
import { describe, expect, it } from "vitest";
import { ContractIdentity, TransportCapabilities, TransportProvisioningMode, TransportResourceMissingError, UnsupportedTransportCapabilityError, type InboundResult, type InboundTransportMessage, type OutboundTransportMessage } from "../src/index.js";
import { RetrySchedule } from "../src/retry.js";
import { AwsFailedMessageAdmin, AwsSnsSqsTransport, HEADERS_ATTRIBUTE, PARKED_DETAIL_ATTRIBUTE, PARKED_REASON_ATTRIBUTE, parkingQueueFor, queueFor, subscriptionDeadLetterQueueFor } from "../src/aws-sns-sqs.js";
import { describe as describeMessage, replayHeaders } from "../src/aws-sns-sqs-admin.js";

const ENDPOINT = process.env.POLYTRANSIT_AWS_ENDPOINT_URL;
const localstack = ENDPOINT ? describe : describe.skip;
const APP = "app-a";
const CREDENTIALS = { accessKeyId: "test", secretAccessKey: "test" };
const unique = () => "conf." + [...randomUUID().replaceAll("-", "").slice(0, 10)].map((c) => String.fromCharCode(97 + Number.parseInt(c, 16))).join("");
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(predicate: () => boolean | Promise<boolean>, timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await predicate())) {
    if (Date.now() > deadline) throw new Error("timed out waiting");
    await wait(100);
  }
}
const attr = (value: string) => ({ DataType: "String", StringValue: value });

// -- no broker needed --------------------------------------------------------------------------------------------------
function parked(mid = "m-1", o: { reason?: string | null; headers?: Record<string, string>; detail?: string; receives?: string; body?: string; sent?: string } = {}): any {
  const headers = { "x-message-id": mid, "x-message-type": "orders.placed", "x-contract-version": "1.0", "x-source": "shop", "x-correlation-id": "corr", "x-causation-id": "cause", traceparent: "00-abc-def-01",
    "x-error-consumer": "app-a", "x-error-timestamp": "2026-12-18T10:00:00Z", "x-retry-count": "4", ...o.headers };
  const MessageAttributes: Record<string, any> = { [HEADERS_ATTRIBUTE]: attr(JSON.stringify(headers)) };
  const reason = o.reason === undefined ? "fault" : o.reason;
  if (reason !== null) { MessageAttributes[PARKED_REASON_ATTRIBUTE] = attr(reason); MessageAttributes[PARKED_DETAIL_ATTRIBUTE] = attr(o.detail ?? "gave up"); }
  return { MessageId: "sqs-" + mid, ReceiptHandle: "rh-" + mid, Body: o.body ?? '{"secret":1}', MessageAttributes, Attributes: { ApproximateReceiveCount: o.receives ?? "1", SentTimestamp: o.sent ?? "1700000000000" } };
}

describe("describing a parked message", () => {
  it("declares inspect, count and replay", () => {
    const t = new AwsSnsSqsTransport("billing", { region: "us-east-1" });
    for (const c of [TransportCapabilities.FailedMessageInspect, TransportCapabilities.FailedMessageCount, TransportCapabilities.FailedMessageReplay]) expect(t.capabilities & c).toBe(c);
  });

  it("describes a fault from its headers and invents nothing", () => {
    const r = describeMessage(parked(), "pt-app-a__orders_pplaced", "app-a", "pt-app-a__orders_pplaced__dlq", false);
    expect([r.messageId, r.contract, r.contractVersion, r.sourceApplication]).toEqual(["m-1", "orders.placed", "1.0", "shop"]);
    expect([r.failureStage, r.consumerApplication]).toEqual(["consumer-processing", "app-a"]);
    expect([r.lastFailedAt, r.firstFailedAt]).toEqual(["2026-12-18T10:00:00.000Z", null]);
    expect(r.attempts).toBeNull();                      // SQS's receive count includes inspections: a diagnostic, never attempts
    expect(r.diagnostics).toContain("sqs-approximate-receive-count=1 (includes inspections)");
    expect([r.nativeReason, r.nativeDescription]).toEqual(["fault", "gave up"]);
    expect([r.payload, r.sizeBytes]).toEqual([null, 12]);
    expect([r.correlationId, r.causationId, r.traceparent]).toEqual(["corr", "cause", "00-abc-def-01"]);
  });

  it("shows only the failing paths of an invalid message unless the payload was asked for", () => {
    const errors = JSON.stringify([{ path: "$.text", message: "'secret-value' must be shorter" }]);
    const m = parked("m-1", { reason: "invalid", headers: { "x-invalid-errors": errors, "x-invalid-consumer": "app-a", "x-invalid-timestamp": "2026-12-18T11:00:00Z" } });
    const hidden = describeMessage(m, "q", "app-a", "q__dlq", false);
    expect([hidden.failureStage, hidden.lastFailedAt]).toEqual(["validation", "2026-12-18T11:00:00.000Z"]);
    expect(hidden.diagnostics).toContain('[{"path":"$.text"}]');
    expect(hidden.diagnostics).not.toContain("secret-value");
    const shown = describeMessage(m, "q", "app-a", "q__dlq", true);
    expect(shown.diagnostics).toContain("secret-value");
    expect(shown.payload).toBe('{"secret":1}');
  });

  it("gives a message SQS moved itself no reason and no time", () => {
    const r = describeMessage(parked("m-1", { reason: null, headers: { "x-error-consumer": "", "x-error-timestamp": "" } }), "q", "app-a", "q__dlq", false);
    expect([r.nativeReason, r.nativeDescription, r.lastFailedAt]).toEqual([null, null, null]);
    expect(r.failureStage).toBe("consumer-processing");   // only a consumer that never finished causes a redrive
    expect(r.consumerApplication).toBeNull();            // nothing says which; the queue's owner is not assumed for an unreasoned message
  });

  it("describes a message that is not PolyTransit by the queue alone", () => {
    const r = describeMessage({ MessageId: "sqs-1", Body: "hello", MessageAttributes: { [PARKED_REASON_ATTRIBUTE]: attr("unrecognized") } } as any, "q", "app-a", "q__dlq", false);
    expect([r.messageId, r.failureStage, r.contract, r.nativeReason]).toEqual(["sqs-1", null, null, "unrecognized"]);
  });

  it("reads headers case-insensitively", () => {
    const m = { MessageId: "s", Body: "", MessageAttributes: { [HEADERS_ATTRIBUTE]: attr(JSON.stringify({ "X-Message-Id": "Mixed", "X-Error-Consumer": "billing" })) } };
    expect(describeMessage(m as any, "q", "app-a", "q__dlq", false).messageId).toBe("Mixed");
  });

  it("describes a subscription dead letter as the publish stage with SNS's own reason", () => {
    const m = { MessageId: "s-1", Body: "{}", MessageAttributes: { ERROR_CODE: attr("AccessDenied"), ERROR_MESSAGE: attr("queue policy") } };
    const r = describeMessage(m as any, "q", "app-a", "q__sdl", false, true);
    expect([r.failureStage, r.nativeReason, r.nativeDescription, r.consumerApplication]).toEqual(["publish-to-subscription", "AccessDenied", "queue policy", "app-a"]);
    expect(subscriptionDeadLetterQueueFor("q")).toBe("q__sdl");
  });

  it("builds a replacement that keeps identity and drops failure and retry state", () => {
    const h = replayHeaders({ "x-message-id": "m-1", "x-correlation-id": "corr", traceparent: "t", "X-Retry-Count": "3", "x-retry-reason": "r", "x-retry-timestamp": "t", "x-error-consumer": "c", "x-invalid-errors": "[]", "x-replay-count": "2" }, "q__dlq");
    expect([h["x-message-id"], h["x-correlation-id"], h.traceparent]).toEqual(["m-1", "corr", "t"]);
    expect(Object.keys(h).filter((k) => /^(x-error-|x-invalid-|x-retry-)/i.test(k))).toEqual([]);
    expect([h["x-replay-count"], h["x-replayed-from"]]).toEqual(["3", "q__dlq"]);
    expect(h["x-replayed-at"]).toMatch(/Z$/);
  });
});

const error = (name: string, status: number) => Object.assign(new Error(name), { name, $metadata: { httpStatusCode: status } });

/** Two queues, `source` and its parking queue; `fail` maps `op:n` (the n-th call, 0-based) or `op` (every call) to the error it raises. */
class FakeSqs {
  sent: any[] = [];
  deleted: any[] = [];
  released: string[] = [];
  renewed: string[] = [];
  private hidden = new Set<string>();
  private calls: Record<string, number> = {};
  constructor(readonly parkedMessages: any[], readonly fail: Record<string, unknown> = {}, readonly missingQueues: string[] = []) {}
  private maybe(op: string): void {
    const n = (this.calls[op] = (this.calls[op] ?? 0) + 1) - 1;
    const e = this.fail[`${op}:${n}`] ?? this.fail[op];
    if (e) throw e;
  }
  async send(cmd: any): Promise<any> {
    const op = cmd.constructor.name.replace(/Command$/, ""), input = cmd.input;
    switch (op) {
      case "GetQueueUrl": this.maybe(op); if (this.missingQueues.includes(input.QueueName)) throw error("AWS.SimpleQueueService.NonExistentQueue", 400); return { QueueUrl: "http://sqs/" + input.QueueName };
      case "ReceiveMessage": {
        this.maybe(op);
        const out = this.parkedMessages.filter((m) => !this.hidden.has(m.ReceiptHandle) && !this.deleted.includes(m)).slice(0, input.MaxNumberOfMessages);
        out.forEach((m) => this.hidden.add(m.ReceiptHandle));
        return { Messages: out };
      }
      case "SendMessage": this.maybe(op); this.sent.push(input); return {};
      case "DeleteMessage": this.maybe(op); this.deleted.push(...this.parkedMessages.filter((m) => m.ReceiptHandle === input.ReceiptHandle)); return {};
      case "ChangeMessageVisibility": return {};
      case "ChangeMessageVisibilityBatch": for (const e of input.Entries) { if (e.VisibilityTimeout === 0) { this.hidden.delete(e.ReceiptHandle); this.released.push(e.ReceiptHandle); } else this.renewed.push(e.ReceiptHandle); } return {};
      case "GetQueueAttributes": this.maybe(op); return { Attributes: { ApproximateNumberOfMessages: "2", ApproximateNumberOfMessagesNotVisible: "1", ApproximateNumberOfMessagesDelayed: "0" } };
      default: throw new Error("unexpected " + op);
    }
  }
  destroy() {}
}
function adminOver(sqs: FakeSqs, audit?: (l: string) => void): AwsFailedMessageAdmin {
  const admin = new AwsFailedMessageAdmin({ region: "us-east-1", namePrefix: "pt-" }, audit);
  (admin as any).sqs = sqs;
  return admin;
}
const three = () => [1, 2, 3].map((i) => parked(`m-${i}`));
const source = queueFor("pt-", APP, "orders.placed");

describe("replaying with a fake SQS", () => {
  it("stops at a copy SQS rejects midway, keeps the parked message and names who got through", async () => {
    const lines: string[] = [];
    const sqs = new FakeSqs(three(), { "SendMessage:1": error("InternalError", 500) });
    const report = await adminOver(sqs, (l) => lines.push(l)).replayEvents("orders.placed", APP, { limit: 10 });
    expect(report.messageIds).toEqual(["m-1"]);
    expect(report.failure).toContain("m-2 was not accepted");
    expect(sqs.deleted.map((m) => m.ReceiptHandle)).toEqual(["rh-m-1"]);               // only the accepted copy's original was deleted
    expect([...sqs.released].sort()).toEqual(["rh-m-2", "rh-m-3"]);                    // the rest went back, never lost
    expect(lines[0]).toBe(`replayed ${source} m-1`);
  });

  it("reports a delete that fails after the copy was accepted as a possible duplicate", async () => {
    const sqs = new FakeSqs(three().slice(0, 1), { "DeleteMessage:0": error("InternalError", 500) });
    const report = await adminOver(sqs).replayEvents("orders.placed", APP);
    expect(report.messageIds).toEqual(["m-1"]);
    expect(report.failure).toContain("accepted but the parked message could not be removed");
    expect(sqs.released).toContain("rh-m-1");
  });

  it("turns a receive that fails after some were replayed into a report, not an exception", async () => {
    const sqs = new FakeSqs(three(), { "ReceiveMessage:1": error("InternalError", 500) });
    const report = await adminOver(sqs).replayEvents("orders.placed", APP, { messageIds: ["m-1", "m-9"] });
    expect(report.messageIds).toEqual(["m-1"]);
    expect(report.failure).toContain("The replay stopped after 1 message(s)");
  });

  it("leaves a message that is not PolyTransit in place and lists it", async () => {
    const odd = { MessageId: "sqs-raw", ReceiptHandle: "rh-raw", Body: "hello", MessageAttributes: { [PARKED_REASON_ATTRIBUTE]: attr("unrecognized") }, Attributes: { SentTimestamp: "1" } };
    const sqs = new FakeSqs([odd, parked("m-1")]);
    const report = await adminOver(sqs).replayEvents("orders.placed", APP);
    expect([report.messageIds, report.unreplayable]).toEqual([["m-1"], ["sqs-raw"]]);
    expect(sqs.deleted.map((m) => m.ReceiptHandle)).toEqual(["rh-m-1"]);
    expect(sqs.released).toContain("rh-raw");
  });

  it("does not replay a message parked after the run began, so a failing consumer cannot loop it", async () => {
    const report = await adminOver(new FakeSqs([parked("m-1"), parked("m-2", { sent: "99999999999999" })])).replayEvents("orders.placed", APP);
    expect(report.messageIds).toEqual(["m-1"]);
  });

  it("receives and releases in a dry run but sends and deletes nothing", async () => {
    const sqs = new FakeSqs(three());
    const report = await adminOver(sqs).replayEvents("orders.placed", APP, { dryRun: true });
    expect([report.dryRun, report.messageIds]).toEqual([true, ["m-1", "m-2", "m-3"]]);
    expect([sqs.sent.length, sqs.deleted.length, sqs.released.length]).toEqual([0, 0, 3]);
  });

  it("replays exactly the named ids and stops a limit incomplete", async () => {
    expect((await adminOver(new FakeSqs(three())).replayEvents("orders.placed", APP, { messageIds: ["m-2"] })).messageIds).toEqual(["m-2"]);
    const limited = await adminOver(new FakeSqs(three())).replayEvents("orders.placed", APP, { limit: 2 });
    expect([limited.messageIds, limited.incomplete]).toEqual([["m-1", "m-2"], true]);
  });

  it("sends to the source queue with the body unchanged and only the headers attribute", async () => {
    const sqs = new FakeSqs(three().slice(0, 1));
    await adminOver(sqs).replayEvents("orders.placed", APP);
    const sent = sqs.sent[0];
    expect(sent.QueueUrl.endsWith(source)).toBe(true);
    expect(sent.QueueUrl.endsWith("__dlq")).toBe(false);
    expect(sent.MessageBody).toBe('{"secret":1}');
    const h = JSON.parse(sent.MessageAttributes[HEADERS_ATTRIBUTE].StringValue);
    expect([h["x-message-id"], h["x-replay-count"], h["x-error-consumer"], h["x-retry-count"]]).toEqual(["m-1", "1", undefined, undefined]);
    expect(Object.keys(sent.MessageAttributes)).toEqual([HEADERS_ATTRIBUTE]);
  });

  it("keeps a custom header's casing through a replay and treats a garbled count as unknown", async () => {
    const m = parked("m-1", { headers: { "X-Tenant": "acme", "x-replay-count": "²" } });
    const sqs = new FakeSqs([m]);
    await adminOver(sqs).replayEvents("orders.placed", APP);
    const h = JSON.parse(sqs.sent[0].MessageAttributes[HEADERS_ATTRIBUTE].StringValue);
    expect([h["X-Tenant"], h["x-tenant"], h["x-replay-count"]]).toEqual(["acme", undefined, "1"]);
    expect(describeMessage(m, "q", "app-a", "q__dlq", false).replayCount).toBe(0);
  });

  it("renews the hold of the whole received batch while a rate limit pauses the run", async () => {
    const sqs = new FakeSqs(three());
    await adminOver(sqs).replayEvents("orders.placed", APP, { minIntervalMs: 1 });
    expect(sqs.renewed).toContain("rh-m-3");                                         // the last message of the batch is renewed before the first is even handled
    expect(sqs.deleted).toHaveLength(3);
  });

  it("loses nothing when the audit sink throws", async () => {
    expect((await adminOver(new FakeSqs(three().slice(0, 1)), () => { throw new Error("down"); }).replayEvents("orders.placed", APP)).messageIds).toEqual(["m-1"]);
  });

  it.each([["inspect", TransportCapabilities.FailedMessageInspect, "sqs:ReceiveMessage", "ReceiveMessage"], ["count", TransportCapabilities.FailedMessageCount, "sqs:GetQueueAttributes", "GetQueueAttributes"],
    ["replay", TransportCapabilities.FailedMessageReplay, "sqs:ReceiveMessage", "ReceiveMessage"]] as const)("refuses %s naming the action before changing anything", async (operation, capability, permission, op) => {
    const sqs = new FakeSqs(three(), { [op]: error("AccessDenied", 403) });
    const admin = adminOver(sqs);
    const call = operation === "inspect" ? admin.inspectEvents("orders.placed", APP) : operation === "count" ? admin.countEvents("orders.placed", APP) : admin.replayEvents("orders.placed", APP);
    const e = await call.then(() => null, (x) => x);
    expect(e).toBeInstanceOf(UnsupportedTransportCapabilityError);
    expect(e.capability).toBe(capability);
    expect(e.message).toContain(permission);
    expect(sqs.sent.length + sqs.deleted.length).toBe(0);
  });

  it("stops a missing send permission before anything is deleted and releases the batch", async () => {
    const sqs = new FakeSqs(three(), { SendMessage: error("AccessDenied", 403) });
    await expect(adminOver(sqs).replayEvents("orders.placed", APP)).rejects.toThrow(/sqs:SendMessage/);
    expect(sqs.deleted.length).toBe(0);
    expect(sqs.released).toHaveLength(3);
  });

  it("does not report bad credentials as a missing permission", async () => {
    const e = await adminOver(new FakeSqs([], { GetQueueUrl: error("InvalidClientTokenId", 403) })).inspectEvents("orders.placed", APP).then(() => null, (x) => x);
    expect(e).not.toBeInstanceOf(UnsupportedTransportCapabilityError);
    expect(e.name).toBe("InvalidClientTokenId");
  });

  it("names missing queues, and says the subscription one was never enabled", async () => {
    const parking = parkingQueueFor(source);
    await expect(adminOver(new FakeSqs([], {}, [parking])).inspectEvents("orders.placed", APP)).rejects.toThrow(parking);
    await expect(adminOver(new FakeSqs([], {}, [source])).replayEvents("orders.placed", APP)).rejects.toThrow(/nowhere to replay to/);
    await expect(adminOver(new FakeSqs([], {}, [subscriptionDeadLetterQueueFor(source)])).inspectSubscriptionFailures("orders.placed", APP)).rejects.toThrow(/SubscriptionDeadLetterQueue was never enabled/);
  });

  it("counts approximately and says so", async () => {
    expect(await adminOver(new FakeSqs([])).countEvents("orders.placed", APP)).toEqual({ count: 3, exact: false, method: "sqs-approximate" });
  });

  it.each([0, 1001])("refuses the limit %s", async (limit) => {
    await expect(adminOver(new FakeSqs([])).inspectEvents("orders.placed", APP, { limit })).rejects.toThrow(/between 1 and 1000/);
    await expect(adminOver(new FakeSqs([])).replayEvents("orders.placed", APP, { limit })).rejects.toThrow(/between 1 and 1000/);
  });
});

// -- LocalStack --------------------------------------------------------------------------------------------------------
const awsOptions = { region: "us-east-1", serviceUrl: ENDPOINT, credentials: CREDENTIALS, operationTimeoutMs: 10_000, maxRetries: 1 };
const transportOptions = { ...awsOptions, provisioningMode: TransportProvisioningMode.CreateIfMissing, waitTimeSeconds: 1, visibilityTimeoutSeconds: 5 };

function message(topic: string, text: string): OutboundTransportMessage {
  const id = randomUUID();
  const envelope = { messageId: id, messageType: topic, contractVersion: "1.0", timestamp: "2026-01-01T00:00:00.000Z", source: "producer", payload: { text } };
  return { contract: ContractIdentity.parse(`${topic}:1.0`), body: Buffer.from(JSON.stringify(envelope)), headers: { "x-message-id": id, "x-message-type": topic, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "producer" } };
}

class Script {
  seen: InboundTransportMessage[] = [];
  constructor(private readonly decide: (m: InboundTransportMessage) => InboundResult) {}
  async handle(m: InboundTransportMessage): Promise<InboundResult> { this.seen.push(m); return this.decide(m); }
}

async function transports(topic: string, handler: Script) {
  const consumer = new AwsSnsSqsTransport(APP, transportOptions);
  const producer = new AwsSnsSqsTransport("producer", transportOptions);
  producer.declarePublisher(ContractIdentity.parse(`${topic}:1.0`));
  await consumer.start();
  await producer.start();
  await consumer.startConsuming([{ contract: ContractIdentity.parse(`${topic}:1.0`), handler, command: false }], { retry: new RetrySchedule(5, 0, 0, 1, false), shutdownTimeoutMs: 5000 });
  return { producer, close: async () => { await producer.stop(); await consumer.stop(); } };
}

async function parkFaults(topic: string, n: number): Promise<string[]> {
  const handler = new Script(() => ({ disposition: "fault", reason: "dependency was down", errors: [] }));
  const t = await transports(topic, handler);
  const ids: string[] = [];
  try {
    for (let i = 0; i < n; i++) { const m = message(topic, String(i)); ids.push(m.headers["x-message-id"]!); await t.producer.publish(m); }
    await until(() => handler.seen.length >= n);
    await wait(1000);
  } finally { await t.close(); }
  return ids;
}

async function parkingDepth(raw: SQSClient, topic: string): Promise<number> {
  const url = (await raw.send(new GetQueueUrlCommand({ QueueName: parkingQueueFor(queueFor("pt-", APP, topic)) }))).QueueUrl!;
  const a = (await raw.send(new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ["All"] }))).Attributes!;
  return Number(a.ApproximateNumberOfMessages) + Number(a.ApproximateNumberOfMessagesNotVisible);
}

localstack("failed messages on LocalStack", () => {
  const raw = new SQSClient({ region: "us-east-1", endpoint: ENDPOINT, credentials: CREDENTIALS });

  it("shows the parked messages, counts them and gives them back", async () => {
    const topic = unique();
    const ids = await parkFaults(topic, 3);
    const admin = new AwsFailedMessageAdmin(awsOptions);
    try {
      const records = await admin.inspectEvents(topic, APP);
      expect(records.map((r) => r.messageId).sort()).toEqual([...ids].sort());
      const r = records[0]!;
      expect([r.failureStage, r.consumerApplication, r.nativeReason, r.attempts]).toEqual(["consumer-processing", APP, "fault", null]);
      expect(r.nativeDescription).toContain("dependency was down");
      expect(r.payload).toBeNull();
      expect((await admin.inspectEvents(topic, APP, { showPayload: true }))[0]!.payload).toBeTruthy();
      expect(await admin.inspectEvents(topic, APP, { limit: 2 })).toHaveLength(2);
      expect(await admin.inspectEvents(topic, APP)).toHaveLength(3);                // given back at once: a second look sees them all
      const count = await admin.countEvents(topic, APP);
      expect([count.method, count.exact, count.count]).toEqual(["sqs-approximate", false, 3]);
      await expect(admin.inspectEvents(unique(), APP)).rejects.toBeInstanceOf(TransportResourceMissingError);
    } finally { admin.close(); }
  }, 120_000);

  it("replays by dry run, by id and from two operators without replaying a message twice", async () => {
    const topic = unique();
    const ids = await parkFaults(topic, 4);
    const audit: string[] = [];
    const admin = new AwsFailedMessageAdmin(awsOptions, (l) => audit.push(l)), other = new AwsFailedMessageAdmin(awsOptions);
    try {
      const dry = await admin.replayEvents(topic, APP, { dryRun: true });
      expect(dry.dryRun).toBe(true);
      expect([...dry.messageIds].sort()).toEqual([...ids].sort());
      await wait(1000);
      expect(await parkingDepth(raw, topic)).toBe(4);                                // nothing sent, nothing deleted

      const one = await admin.replayEvents(topic, APP, { messageIds: [ids[0]!] });
      expect(one.messageIds).toEqual([ids[0]]);
      expect(one.failure).toBeNull();
      expect(audit.some((l) => l.startsWith("replayed ") && l.includes(ids[0]!))).toBe(true);

      const both = await Promise.all([admin.replayEvents(topic, APP, { limit: 10 }), other.replayEvents(topic, APP, { limit: 10 })]);
      expect(both.flatMap((r) => r.messageIds).sort()).toEqual(ids.slice(1).sort());   // each remaining message exactly once between them
      await wait(1000);
      expect(await parkingDepth(raw, topic)).toBe(0);
    } finally { admin.close(); other.close(); }

    const healthy = new Script(() => ({ disposition: "ack", errors: [] }));
    const t = await transports(topic, healthy);
    try { await until(() => healthy.seen.length >= 4); } finally { await t.close(); }
    expect(healthy.seen.map((m) => m.headers["x-message-id"]).sort()).toEqual([...ids].sort());
    expect(healthy.seen.every((m) => m.headers["x-replay-count"] === "1" && m.headers["x-error-consumer"] === undefined && (m.headers["x-retry-count"] ?? "0") === "0")).toBe(true);
  }, 180_000);

  it("leaves a message that is not PolyTransit parked and names a gone source queue", async () => {
    const topic = unique();
    const ids = await parkFaults(topic, 1);
    const src = queueFor("pt-", APP, topic);
    const admin = new AwsFailedMessageAdmin(awsOptions);
    try {
      const parkingUrl = (await raw.send(new GetQueueUrlCommand({ QueueName: parkingQueueFor(src) }))).QueueUrl!;
      await raw.send(new SendMessageCommand({ QueueUrl: parkingUrl, MessageBody: "not a polytransit message", MessageAttributes: { [PARKED_REASON_ATTRIBUTE]: attr("unrecognized") } }));
      await wait(1000);
      const report = await admin.replayEvents(topic, APP, { limit: 10 });
      expect(report.messageIds).toEqual(ids);
      expect(report.unreplayable).toHaveLength(1);
      await wait(1000);
      expect(await parkingDepth(raw, topic)).toBe(1);                                // the foreign message is still there
      await raw.send(new DeleteQueueCommand({ QueueUrl: (await raw.send(new GetQueueUrlCommand({ QueueName: src }))).QueueUrl! }));
      await expect(admin.replayEvents(topic, APP)).rejects.toThrow(/nowhere to replay to/);
    } finally { admin.close(); }
  }, 120_000);

  it("reads the subscription dead-letter queue apart from the parking queue", async () => {
    const topic = unique();
    const sdl = subscriptionDeadLetterQueueFor(queueFor("pt-", APP, topic));
    const admin = new AwsFailedMessageAdmin(awsOptions);
    const url = (await raw.send(new CreateQueueCommand({ QueueName: sdl }))).QueueUrl!;
    try {
      const mid = randomUUID();
      await raw.send(new SendMessageCommand({ QueueUrl: url, MessageBody: '{"x":1}', MessageAttributes: { ERROR_CODE: attr("AccessDenied"), ERROR_MESSAGE: attr("queue policy forbids SNS"), [HEADERS_ATTRIBUTE]: attr(JSON.stringify({ "x-message-id": mid })) } }));
      await wait(1000);
      const [r, ...rest] = await admin.inspectSubscriptionFailures(topic, APP);
      expect(rest).toEqual([]);
      expect([r!.messageId, r!.failureStage, r!.nativeReason, r!.nativeDescription, r!.nativeAddress]).toEqual([mid, "publish-to-subscription", "AccessDenied", "queue policy forbids SNS", sdl]);
      expect((await admin.countSubscriptionFailures(topic, APP)).count).toBe(1);
      await expect(admin.inspectEvents(topic, APP)).rejects.toThrow(/parking queue/);   // the consumer parking queue is a different place, and absent here
    } finally { await raw.send(new DeleteQueueCommand({ QueueUrl: url })); admin.close(); }
  }, 60_000);
});
