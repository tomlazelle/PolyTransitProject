// PT-943: the AWS SNS/SQS Standard event transport (docs/aws-sns-sqs-typescript.md).
// The first group needs no broker. The rest run against **LocalStack** (`docker run -p 4566:4566 -e SERVICES=sns,sqs,sts localstack/localstack:4.4`; set
// POLYTRANSIT_AWS_ENDPOINT_URL=http://localhost:4566): the last release that starts without an account token is pinned, exactly as the .NET and Python suites do. LocalStack has a management
// API, so the suite exercises create-if-missing and also verify-existing against resources it provisioned itself.
// The real-AWS test runs only with POLYTRANSIT_AWS_REAL=1 (a disposable account, the default credential chain, AWS_REGION; docs/live-cloud.md).
import { randomUUID } from "node:crypto";
import {
  CreateTopicCommand, GetSubscriptionAttributesCommand, ListSubscriptionsByTopicCommand, ListTopicsCommand, PublishCommand, SNSClient, SubscribeCommand, DeleteTopicCommand,
} from "@aws-sdk/client-sns";
import {
  CreateQueueCommand, DeleteMessageCommand, DeleteQueueCommand, GetQueueAttributesCommand, GetQueueUrlCommand, ListQueuesCommand, ListQueueTagsCommand, ReceiveMessageCommand, SendMessageCommand, SQSClient, type Message,
} from "@aws-sdk/client-sqs";
import { describe, expect, it } from "vitest";
import {
  ContractIdentity, ContractValidationError, EndpointNotFoundError, InMemoryInboxStore, Messaging, PublishOutcomeUnknownError, PublishRejectedError, SchemaValidator, StartupError, TransportCapabilities, TransportProvisioningMode,
  TransportResourceMissingError, TransportUnavailableError, UnsupportedTransportCapabilityError, classifyPublishOutcome,
  type InboundResult, type InboundTransportMessage, type MessageContext, type OutboundTransportMessage, RequestFailure, RequestTimeoutError, requireCapability,
} from "../src/index.js";
import { RetrySchedule } from "../src/retry.js";
import {
  AwsSnsSqsTransport, HEADERS_ATTRIBUTE, PARKED_REASON_ATTRIBUTE, commandQueueFor, escape, parkingQueueFor, queueFor, replyQueueFor, replyQueuePrefixFor, topicFor, type AwsSnsSqsOptions,
} from "../src/aws-sns-sqs.js";

const ENDPOINT = process.env.POLYTRANSIT_AWS_ENDPOINT_URL;
const REAL = process.env.POLYTRANSIT_AWS_REAL;
const localstack = ENDPOINT ? describe : describe.skip;
const real = REAL ? describe : describe.skip;

const SCHEMA = { $schema: "https://json-schema.org/draft/2020-12/schema", type: "object", required: ["text"], properties: { text: { type: "string" } }, additionalProperties: false };
const CREDENTIALS = { accessKeyId: "test", secretAccessKey: "test" };
/** A contract name unique to one test (letters only: a contract's segments must not be digits-only). */
const unique = () => "conf." + [...randomUUID().replaceAll("-", "").slice(0, 10)].map((c) => String.fromCharCode(97 + Number.parseInt(c, 16))).join("");
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(predicate: () => boolean, timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("timed out waiting");
    await wait(100);
  }
}

const options = (extra: Partial<AwsSnsSqsOptions> = {}): AwsSnsSqsOptions => ({
  region: "us-east-1", serviceUrl: ENDPOINT, provisioningMode: TransportProvisioningMode.CreateIfMissing, waitTimeSeconds: 1, visibilityTimeoutSeconds: 5, operationTimeoutMs: 10_000,
  maxRetries: 1, credentials: CREDENTIALS, logger: process.env.TS_DEBUG ? console : undefined, ...extra,
});

function bus(app: string, topic: string, handler?: (ctx: MessageContext) => void | Promise<void>, o: { validate?: boolean; publish?: boolean; attempts?: number; transport?: Partial<AwsSnsSqsOptions> } = {}): Messaging {
  const m = new Messaging({
    applicationName: app, transport: new AwsSnsSqsTransport(app, options(o.transport)), retryInitialDelayMs: 0, retryJitter: false, maxConsumerAttempts: o.attempts ?? 5, shutdownTimeoutMs: 5000,
    logger: process.env.TS_DEBUG ? console : undefined,
  } as any);
  if (o.publish !== false) m.publishes(`${topic}:1.0`, { validate: o.validate ?? false });
  if (handler) m.consumes(`${topic}:1.0`, handler, { validate: o.validate ?? false });
  if (o.validate) (m as any).store.add({ identity: ContractIdentity.parse(`${topic}:1.0`), hash: "sha256:x", validator: new SchemaValidator(SCHEMA) });   // no registry needed
  return m;
}

/** Start `m`, expect the failure, and release the transport the failed start left open. */
async function failsToStart(m: Messaging): Promise<any> {
  try {
    return await m.start().then(() => undefined, (e) => e);
  } finally {
    await m.stop();
  }
}

/** A plain SQS/SNS client of the test, independent of the transport under test. */
class Raw {
  readonly sqs = new SQSClient({ region: "us-east-1", endpoint: ENDPOINT, credentials: CREDENTIALS });
  readonly sns = new SNSClient({ region: "us-east-1", endpoint: ENDPOINT, credentials: CREDENTIALS });
  async url(queue: string): Promise<string> { return (await this.sqs.send(new GetQueueUrlCommand({ QueueName: queue }))).QueueUrl!; }
  async take(queue: string, wait = 5, count = 10): Promise<Message[]> {
    const url = await this.url(queue);
    const out = (await this.sqs.send(new ReceiveMessageCommand({ QueueUrl: url, MaxNumberOfMessages: count, WaitTimeSeconds: wait, MessageAttributeNames: ["All"], VisibilityTimeout: 0 }))).Messages ?? [];
    for (const m of out) await this.sqs.send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: m.ReceiptHandle! }));
    return out;
  }
  close() { this.sqs.destroy(); this.sns.destroy(); }
}
async function withRaw<T>(work: (raw: Raw) => Promise<T>): Promise<T> {
  const raw = new Raw();
  try { return await work(raw); } finally { raw.close(); }
}

class Script {
  seen: InboundTransportMessage[] = [];
  constructor(private readonly decide: (m: InboundTransportMessage) => InboundResult) {}
  async handle(message: InboundTransportMessage): Promise<InboundResult> {
    this.seen.push(message);
    return this.decide(message);
  }
}

const awsError = (name: string, status = 400) => Object.assign(new Error(name), { name, $metadata: { httpStatusCode: status }, $fault: status >= 500 ? "server" : "client" });

// -- no broker needed --------------------------------------------------------------------------------------------------
describe("the AWS SNS/SQS transport: no broker needed", () => {
  it("names entities like the .NET adapter", () => {
    expect(escape("orders.order_submitted/x")).toBe("orders_porder_usubmitted_sx");
    expect(topicFor("pt-", "orders.order-submitted")).toBe("pt-orders_porder-submitted");
    expect(queueFor("pt-", "billing", "orders.order-submitted")).toBe("pt-billing__orders_porder-submitted");
    expect(parkingQueueFor("pt-billing__orders_porder-submitted")).toBe("pt-billing__orders_porder-submitted__dlq");
    expect(topicFor("", "a.b")).toBe("a_pb");
  });

  it("escapes injectively", () => {
    const names = ["a.b", "a_b", "a_pb", "a/b", "a_sb", "a__b", "a.b.c", "a_p.b"];
    expect(new Set(names.map(escape)).size).toBe(names.length);
    expect(["a__b", "_", "__", "a_.b"].map(escape).join("")).not.toContain("__");   // the queue separator cannot occur inside an escaped part
  });

  it.each([() => topicFor("pt-", "a b"), () => topicFor("pt-", "x".repeat(300)), () => queueFor("pt-", "x".repeat(40), "y".repeat(40)), () => queueFor("pt-", "billing", "has space")])(
    "refuses a name that can never be an AWS name (%#)", (call) => { expect(call).toThrow(/cannot be/); });

  it.each<[Partial<AwsSnsSqsOptions>, RegExp]>([
    [{ namePrefix: "a b" }, /namePrefix/], [{ namePrefix: "a__" }, /namePrefix/], [{ region: " " }, /region/], [{ maxConcurrentCalls: 0 }, /maxConcurrentCalls/],
    [{ waitTimeSeconds: 21 }, /waitTimeSeconds/], [{ visibilityTimeoutSeconds: 0 }, /visibilityTimeoutSeconds/], [{ maxVisibilityExtensionSeconds: -1 }, /maxVisibilityExtensionSeconds/],
    [{ maxReceiveCount: 0 }, /maxReceiveCount/], [{ messageRetentionSeconds: 10 }, /messageRetentionSeconds/], [{ operationTimeoutMs: 0 }, /operationTimeoutMs/], [{ maxRetries: -1 }, /maxRetries/],
  ])("refuses options that cannot work before any connection: %j", (o, message) => {
    expect(() => new AwsSnsSqsTransport("app", o)).toThrow(message);
  });

  it("creates nothing by default and declares exactly what it supports", () => {
    const t = new AwsSnsSqsTransport("app");
    expect(t.provider).toBe("aws-sns-sqs");
    for (const c of ["Events", "Consuming", "Commands", "RequestReply", "EventRouteProvisioning", "CreatesResources", "PreprovisionedResources"] as const) expect(t.capabilities & TransportCapabilities[c]).toBe(TransportCapabilities[c]);
    expect(t.capabilities & TransportCapabilities.Notifications).toBe(TransportCapabilities.Notifications);   // heard through a per-process subscription (docs/contract-notifications-cloud-design.md)
    for (const c of ["DelayedDelivery"] as const) expect(t.capabilities & TransportCapabilities[c]).toBe(0);
    const m = new Messaging({ applicationName: "app", transport: t });
    expect(() => m.sends("scratch.do:1.0", { validate: false })).not.toThrow();
    expect(() => m.requests("a.ask:1.0", "a.answer:1.0", { validate: false })).not.toThrow();   // so are requests (docs/request-response-cloud-design.md)
    expect(() => requireCapability(t, TransportCapabilities.DelayedDelivery)).toThrow(UnsupportedTransportCapabilityError);
  });

  it("names reply queues like the .NET adapter and refuses what cannot be one", () => {
    const sid = "0123456789abcdef0123456789abcdef";
    expect(replyQueuePrefixFor("pt-", "my.app")).toBe("pt-my_papp__reply__");
    expect(replyQueueFor("pt-", `my.app._reply.${sid}`)).toBe(`pt-my_papp__reply__${sid}`);
    expect(replyQueueFor("", `billing._reply.${sid}`)).toBe(`billing__reply__${sid}`);
    for (const bad of ["", "billing._reply", `billing._reply.${sid.toUpperCase()}`, `billing.cmd.${sid}`, `/${sid}`]) expect(() => replyQueueFor("pt-", bad)).toThrow(RangeError);
    const t = new AwsSnsSqsTransport("x", {});
    expect(() => t.validateReplyOwner("billing")).not.toThrow();
    expect(() => t.validateReplyOwner("x".repeat(45))).toThrow(/cannot be/);   // 3 + 45 + 9 + 32 is more than SQS's 80 characters
  });

  it("keys the inbox on <application>.<contract> and <application>.<contract>._command", () => {
    const t = new AwsSnsSqsTransport("billing");
    expect(t.consumerName(ContractIdentity.parse("orders.order-submitted:1.0"), false)).toBe("billing.orders.order-submitted");
    expect(t.consumerName(ContractIdentity.parse("orders.cancel-order:1.0"), true)).toBe("billing.orders.cancel-order._command");
  });

  const message = (name: string, extra: Partial<OutboundTransportMessage> = {}): OutboundTransportMessage =>
    ({ contract: ContractIdentity.parse(`${name}:1.0`), body: Buffer.from("{}"), headers: { "x-message-id": randomUUID() }, ...extra });
  const withSns = (send: (cmd: any) => Promise<unknown>) => {
    const t = new AwsSnsSqsTransport("app", { accountId: "123456789012" });
    (t as any).sns = { send };
    (t as any).started = true;
    return t;
  };

  it.each<[Error, string, new (...a: any[]) => Error]>([
    [awsError("NotFound", 404), "not-sent", TransportResourceMissingError],
    [awsError("AuthorizationError", 403), "rejected", PublishRejectedError],
    [awsError("AccessDenied", 403), "rejected", PublishRejectedError],
    [awsError("InvalidParameter"), "rejected", PublishRejectedError],
    [awsError("KMSDisabled"), "rejected", PublishRejectedError],
    [awsError("Throttling", 429), "not-sent", TransportUnavailableError],
    [awsError("ExpiredToken"), "not-sent", TransportUnavailableError],
    [awsError("RequestTimeout", 408), "not-sent", TransportUnavailableError],
    [awsError("InternalError", 500), "unknown", PublishOutcomeUnknownError],
    [Object.assign(new Error("read timed out"), { name: "TimeoutError" }), "unknown", PublishOutcomeUnknownError],
    [Object.assign(new Error("refused"), { code: "ECONNREFUSED" }), "unknown", PublishOutcomeUnknownError],
  ])("maps the AWS failure %s to the neutral publish outcome %s", async (failure, outcome, kind) => {
    const t = withSns(async () => { throw failure; });
    const error = await t.publish(message("a.b")).catch((e) => e);
    expect(error).toBeInstanceOf(kind);
    expect(classifyPublishOutcome(error)).toBe(outcome);
    expect(t.stats.publishFailed).toEqual({ [outcome]: 1 });
    expect(!t.isReady).toBe(outcome === "unknown");   // an unknown outcome is a connection problem: not ready for the problem window
  });

  it("rejects a name that can never be a topic, not retried as a missing resource", async () => {
    const t = withSns(async () => ({}));
    const error = await t.publish(message(`${"a.".repeat(140)}a`)).catch((e) => e);
    expect(error).toBeInstanceOf(PublishRejectedError);
    expect(error.message).toMatch(/cannot be/);
  });

  it("reports a failure to resolve the topic ARN as not sent: nothing was sent", async () => {
    const t = new AwsSnsSqsTransport("app");   // no account id: the first publish asks STS
    (t as any).sns = { send: async () => { throw new Error("must not be called"); } };
    (t as any).sts = { send: async () => { throw Object.assign(new Error("timed out"), { name: "TimeoutError" }); } };
    (t as any).started = true;
    const error = await t.publish(message("a.b")).catch((e) => e);
    expect(error).toBeInstanceOf(TransportUnavailableError);
    expect(classifyPublishOutcome(error)).toBe("not-sent");
    expect(t.isReady).toBe(true);   // no connection problem was recorded for a send that never happened
  });

  it("carries the body and every header in one message attribute", async () => {
    const sent: any[] = [];
    const t = withSns(async (cmd) => { sent.push(cmd.input); return { MessageId: "sns-1" }; });
    const headers = { "x-message-id": randomUUID(), "x-correlation-id": "c-1", "x-source": "app" };
    await t.publish(message("orders.placed", { body: Buffer.from('{"payload":1}'), headers }));
    expect(sent).toHaveLength(1);
    expect(sent[0].TopicArn).toBe("arn:aws:sns:us-east-1:123456789012:pt-orders_pplaced");
    expect(sent[0].Message).toBe('{"payload":1}');
    expect(sent[0].MessageAttributes).toEqual({ [HEADERS_ATTRIBUTE]: { DataType: "String", StringValue: JSON.stringify(headers) } });
    expect(t.stats.published).toBe(1);
  });

  it("names the command queue like the .NET adapter", () => {
    expect(commandQueueFor("pt-", "billing", "orders.cancel-order")).toBe("pt-billing__orders_pcancel-order__cmd");
    expect(commandQueueFor("pt-", "a.b", "c")).not.toBe(commandQueueFor("pt-", "a", "b.c"));   // the separator cannot occur inside an escaped part
    expect(commandQueueFor("pt-", "billing", "x")).not.toBe(queueFor("pt-", "billing", "x"));
    expect(() => commandQueueFor("pt-", "x".repeat(70), "c")).toThrow(/cannot be/);
    expect(() => new AwsSnsSqsTransport("app", { commandQueueOwnerAccountId: "abc" })).toThrow(/12-digit/);
  });

  it("a command to a name that cannot be a queue is an unknown endpoint", async () => {
    const t = withSns(async () => ({}));
    (t as any).sqs = {};
    const error = await t.publish(message("a.b", { endpoint: "x".repeat(70) })).catch((e) => e);
    expect(error).toBeInstanceOf(EndpointNotFoundError);
    expect(classifyPublishOutcome(error)).toBe("unroutable");
  });

  it("a command goes to the endpoint's queue and never to SNS", async () => {
    const calls: { name: string; input: any }[] = [];
    const t = withSns(async () => { throw new Error("SNS must not be used for a command"); });
    (t as any).sqs = { send: async (cmd: any) => { calls.push({ name: cmd.constructor.name, input: cmd.input }); return cmd.constructor.name === "GetQueueUrlCommand" ? { QueueUrl: "http://q/billing" } : {}; } };
    const headers = { "x-message-id": randomUUID(), "x-message-kind": "command", "x-endpoint": "billing" };
    await t.publish(message("orders.cancel-order", { body: Buffer.from('{"p":1}'), headers, endpoint: "billing" }));
    await t.publish(message("orders.cancel-order", { endpoint: "billing" }));
    expect(calls.map((c) => c.name)).toEqual(["GetQueueUrlCommand", "SendMessageCommand", "SendMessageCommand"]);   // the URL is cached
    expect(calls[0]!.input.QueueName).toBe("pt-billing__orders_pcancel-order__cmd");
    expect(calls[1]!.input).toMatchObject({ QueueUrl: "http://q/billing", MessageBody: '{"p":1}', MessageAttributes: { [HEADERS_ATTRIBUTE]: { StringValue: JSON.stringify(headers) } } });
    expect(t.stats.published).toBe(2);
  });

  it("a failed queue lookup is not sent, not unknown", async () => {
    const t = withSns(async () => ({}));
    (t as any).sqs = { send: async () => { throw awsError("ServiceUnavailable", 503); } };
    const error = await t.publish(message("a.b", { endpoint: "billing" })).catch((e) => e);
    expect(error).toBeInstanceOf(TransportUnavailableError);
    expect(classifyPublishOutcome(error)).toBe("not-sent");
    expect(t.isReady).toBe(false);   // a server error means AWS is unreachable right now: noted as a connection problem
  });

  it("a definite refusal of the queue lookup is rejected, not retried as an outage", async () => {
    const t = withSns(async () => ({}));
    (t as any).sqs = { send: async () => { throw awsError("InvalidParameterValue", 400); } };
    const error = await t.publish(message("a.b", { endpoint: "billing" })).catch((e) => e);
    expect(error).toBeInstanceOf(PublishRejectedError);
    expect(classifyPublishOutcome(error)).toBe("rejected");
    expect(t.isReady).toBe(true);
  });

  it("publishing before start is not sent", async () => {
    const t = new AwsSnsSqsTransport("app");
    const error = await t.publish(message("a.b")).catch((e) => e);
    expect(error).toBeInstanceOf(TransportUnavailableError);
    expect(t.isReady).toBe(false);
  });

  it("an unreachable endpoint fails a publisher startup with a transient cause", async () => {
    const t = new AwsSnsSqsTransport("app", { serviceUrl: "http://127.0.0.1:1", accountId: "123456789012", maxRetries: 0, operationTimeoutMs: 3000, credentials: CREDENTIALS });
    const m = new Messaging({ applicationName: "app", transport: t, startupRetryTimeoutMs: 0 } as any);
    m.publishes("a.b:1.0", { validate: false });
    const error = await m.start().then(() => undefined, (e) => e);
    expect(error).toBeInstanceOf(StartupError);
    expect(error.transient).toBe(true);
    expect(t.isReady).toBe(false);
  }, 30_000);

  it("an unreachable endpoint fails a consumer startup with a transient cause the runtime retries", async () => {
    const t = new AwsSnsSqsTransport("app", { serviceUrl: "http://127.0.0.1:1", accountId: "123456789012", maxRetries: 0, operationTimeoutMs: 3000, credentials: CREDENTIALS });
    const m = new Messaging({ applicationName: "app", transport: t, startupRetryTimeoutMs: 0 } as any);
    m.consumes("a.b:1.0", () => {}, { validate: false });
    const error = await m.start().then(() => undefined, (e) => e);
    expect(error).toBeInstanceOf(StartupError);
    expect(error.transient).toBe(true);
    expect(t.isReady).toBe(false);
    expect((t as any).sqs).toBeUndefined();   // the failed start released its clients
  }, 30_000);

  it("a foreign header attribute without text does not stop a message being parked", async () => {
    const sent: any[] = [];
    const t = new AwsSnsSqsTransport("app");
    (t as any).sqs = { send: async (cmd: any) => { sent.push(cmd.input); return {}; } };
    const original: Message = { Body: "x", ReceiptHandle: "r", MessageAttributes: { [HEADERS_ATTRIBUTE]: { DataType: "Binary", BinaryValue: Buffer.from("x") } } };
    await (t as any).park("q-url", "dlq-url", original, {}, "unrecognized", "");
    const park = sent.find((i) => i.QueueUrl === "dlq-url");
    expect(park.MessageAttributes[HEADERS_ATTRIBUTE]).toBeUndefined();
    expect(park.MessageAttributes["polytransit-parked-detail"].StringValue).toBe("(no detail)");
  });
});

// -- against LocalStack ------------------------------------------------------------------------------------------------
localstack("the AWS SNS/SQS transport against LocalStack", () => {
  it("gives every subscribed application one copy with the envelope intact", async () => {
    const topic = unique();
    const got: Record<string, MessageContext[]> = { "app-a": [], "app-b": [], "app-c": [] };
    const consumers = Object.keys(got).map((app) => bus(app, topic, (ctx) => void got[app]!.push(ctx), { publish: false }));
    const producer = bus("producer", topic);
    for (const m of [...consumers, producer]) await m.start();
    try {
      await producer.publish(topic, { text: "hello" }, { correlationId: "corr-1" });
      await until(() => Object.values(got).every((v) => v.length === 1));
      await wait(2000);   // nobody gets a second copy
    } finally {
      for (const m of [producer, ...consumers]) await m.stop();
    }
    const contexts = Object.values(got).map((v) => v[0]!);
    expect(Object.values(got).every((v) => v.length === 1)).toBe(true);
    expect(new Set(contexts.map((c) => c.messageId)).size).toBe(1);   // one message, the same id everywhere
    for (const c of contexts) {
      expect(c.payload).toEqual({ text: "hello" });
      expect(c.correlationId).toBe("corr-1");
      expect(c.contract.toString()).toBe(`${topic}:1.0`);
      expect(c.source).toBe("producer");
    }
  }, 60_000);

  it("shares the work among the workers of one application", async () => {
    const topic = unique();
    const got: [number, string][] = [];
    const worker = (n: number) => async (ctx: MessageContext) => { await wait(200); got.push([n, ctx.payload.text]); };
    const workers = [1, 2, 3].map((n) => bus("app-a", topic, worker(n), { publish: false }));
    const producer = bus("producer", topic);
    for (const m of [...workers, producer]) await m.start();
    try {
      for (let i = 0; i < 30; i++) await producer.publish(topic, { text: String(i) });
      await until(() => got.length >= 30, 60_000);
      await wait(2000);
    } finally {
      for (const m of [producer, ...workers]) await m.stop();
    }
    expect(got.map(([, t]) => t).sort()).toEqual(Array.from({ length: 30 }, (_, i) => String(i)).sort());   // every message once: no duplicates, none lost
    expect(new Set(got.map(([n]) => n)).size).toBeGreaterThan(1);
  }, 120_000);

  it("writes and reads the wire format of the .NET adapter", async () => {
    const topic = unique();
    const got: MessageContext[] = [];
    const consumer = bus("app-a", topic, (ctx) => void got.push(ctx), { publish: false });
    const observer = bus("app-b", topic, () => {}, { publish: false });   // a second application's queue, read raw below (its poller is stopped first)
    const producer = bus("producer", topic);
    await consumer.start();
    await observer.start();
    await (observer.messageTransport as AwsSnsSqsTransport).stopConsuming();
    await producer.start();
    try {
      await producer.publish(topic, { text: "from typescript" }, { correlationId: "c-9" });
      await until(() => got.length === 1);
      await withRaw(async (raw) => {
        // What a raw receiver of another SDK sees on a second queue: the body is the canonical envelope, every header is in one message attribute.
        const [message] = await raw.take(queueFor("pt-", "app-b", topic));
        const headers = JSON.parse(message!.MessageAttributes![HEADERS_ATTRIBUTE]!.StringValue!);
        expect(headers["x-message-id"]).toBe(got[0]!.messageId);
        expect(headers["x-message-type"]).toBe(topic);
        expect(headers["x-contract-version"]).toBe("1.0");
        expect(headers["x-source"]).toBe("producer");
        expect(headers["x-correlation-id"]).toBe("c-9");
        expect(JSON.parse(message!.Body!).payload).toEqual({ text: "from typescript" });

        // A message written the way the .NET transport writes one (SNS Publish: the body text and the headers attribute) is consumed unchanged.
        const netId = randomUUID();
        const envelope = { messageId: netId, messageType: topic, contractVersion: "1.0", timestamp: "2026-01-01T00:00:00.000Z", source: "dotnet-app", correlationId: "net-corr", payload: { text: "from dotnet" } };
        const netHeaders = { "x-message-id": netId, "x-message-type": topic, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dotnet-app", "x-correlation-id": "net-corr" };
        const arn = (await raw.sns.send(new CreateTopicCommand({ Name: topicFor("pt-", topic) }))).TopicArn!;
        await raw.sns.send(new PublishCommand({ TopicArn: arn, Message: JSON.stringify(envelope), MessageAttributes: { [HEADERS_ATTRIBUTE]: { DataType: "String", StringValue: JSON.stringify(netHeaders) } } }));
        await until(() => got.length === 2);
        expect(got[1]!.messageId).toBe(netId);
        expect(got[1]!.payload).toEqual({ text: "from dotnet" });
        expect(got[1]!.source).toBe("dotnet-app");
        expect(got[1]!.correlationId).toBe("net-corr");
      });
    } finally {
      await producer.stop();
      await observer.stop();
      await consumer.stop();
    }
  }, 60_000);

  it("refuses a payload that breaks the contract before sending, and parks a bad message", async () => {
    const topic = unique();
    const got: MessageContext[] = [];
    const consumer = bus("app-a", topic, (ctx) => void got.push(ctx), { publish: false, validate: true });
    const producer = bus("producer", topic, undefined, { validate: true });
    await consumer.start();
    await producer.start();
    try {
      await expect(producer.publish(topic, { unexpected: 1 })).rejects.toBeInstanceOf(ContractValidationError);
      // A producer that does not validate (or another SDK) sends a message that breaks the schema: the consumer parks it, it never reaches the handler.
      const lax = bus("lax", topic);
      await lax.start();
      try { await lax.publish(topic, { unexpected: 1 }); } finally { await lax.stop(); }
      await until(() => (consumer.messageTransport as AwsSnsSqsTransport).stats.settled["invalid"] === 1);
    } finally {
      await producer.stop();
      await consumer.stop();
    }
    expect(got).toEqual([]);
    await withRaw(async (raw) => {
      const [parked] = await raw.take(parkingQueueFor(queueFor("pt-", "app-a", topic)));
      expect(parked!.MessageAttributes![PARKED_REASON_ATTRIBUTE]!.StringValue).toBe("invalid");
      expect(parked!.MessageAttributes!["polytransit-parked-detail"]!.StringValue!.toLowerCase()).toContain("validation");
    });
  }, 60_000);

  it("parks a message without PolyTransit headers: never handled, never looped", async () => {
    const topic = unique();
    const got: MessageContext[] = [];
    const consumer = bus("app-a", topic, (ctx) => void got.push(ctx), { publish: false });
    await consumer.start();
    try {
      await withRaw(async (raw) => {
        await raw.sqs.send(new SendMessageCommand({ QueueUrl: await raw.url(queueFor("pt-", "app-a", topic)), MessageBody: "not a polytransit message" }));
      });
      await until(() => (consumer.messageTransport as AwsSnsSqsTransport).stats.unrecognized === 1);
    } finally {
      await consumer.stop();
    }
    expect(got).toEqual([]);
    await withRaw(async (raw) => {
      const [parked] = await raw.take(parkingQueueFor(queueFor("pt-", "app-a", topic)));
      expect(parked!.Body).toBe("not a polytransit message");
      expect(parked!.MessageAttributes![PARKED_REASON_ATTRIBUTE]!.StringValue).toBe("unrecognized");
    });
  }, 60_000);

  const verify = { provisioningMode: TransportProvisioningMode.VerifyExisting };

  it("verify-existing uses what exists and creates nothing", async () => {
    const topic = unique();
    const got: string[] = [];
    const handler = (ctx: MessageContext) => void got.push(ctx.payload.text);
    const provision = bus("app-a", topic, handler);   // create-if-missing: an administrator's run
    await provision.start();
    await provision.stop();
    const consumer = bus("app-a", topic, handler, { publish: false, transport: verify });
    const producer = bus("producer", topic, undefined, { transport: verify });
    await consumer.start();
    await producer.start();
    try {
      await producer.publish(topic, { text: "verified" });
      await until(() => got.length === 1);
      expect(got).toEqual(["verified"]);
    } finally {
      await producer.stop();
      await consumer.stop();
    }
  }, 60_000);

  it("fails startup naming a missing queue, and creates nothing", async () => {
    const topic = unique();
    const consumer = bus("no-such-app", topic, () => {}, { publish: false, transport: verify });
    const error = await failsToStart(consumer);
    expect(error).toBeInstanceOf(TransportResourceMissingError);
    expect(error.message).toContain(queueFor("pt-", "no-such-app", topic));
    await withRaw(async (raw) => { await expect(raw.url(queueFor("pt-", "no-such-app", topic))).rejects.toThrow(); });
  }, 30_000);

  it("names a queue that is not subscribed, or not raw, at startup", async () => {
    const topic = unique();
    const queue = queueFor("pt-", "app-a", topic);
    await withRaw(async (raw) => {
      for (const name of [queue, parkingQueueFor(queue)]) await raw.sqs.send(new CreateQueueCommand({ QueueName: name }));
      const arn = (await raw.sns.send(new CreateTopicCommand({ Name: topicFor("pt-", topic) }))).TopicArn!;
      const start = () => failsToStart(bus("app-a", topic, () => {}, { publish: false, transport: verify }));
      let error = await start();
      expect(error).toBeInstanceOf(TransportResourceMissingError);
      expect(error.message).toContain("not subscribed");
      const url = await raw.url(queue);
      const queueArn = (await raw.sqs.send(new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ["QueueArn"] }))).Attributes!["QueueArn"]!;
      await raw.sns.send(new SubscribeCommand({ TopicArn: arn, Protocol: "sqs", Endpoint: queueArn }));   // no raw message delivery
      error = await start();
      expect(error).toBeInstanceOf(TransportResourceMissingError);
      expect(error.message).toContain("raw message delivery");
    });
  }, 60_000);

  it("reports a missing topic as not sent and never creates it", async () => {
    const topic = unique();
    const atStart = await failsToStart(bus("producer", topic, undefined, { transport: verify }));   // verifyTopics: caught when the publisher starts
    expect(atStart).toBeInstanceOf(TransportResourceMissingError);
    expect(atStart.message).toContain("does not exist");
    expect(classifyPublishOutcome(atStart)).toBe("not-sent");
    const producer = bus("producer", topic, undefined, { transport: { ...verify, verifyTopics: false } });   // not checked at startup: the first publish names it
    await producer.start();
    try {
      const error = await producer.publish(topic, { text: "x" }).catch((e) => e);
      expect(error).toBeInstanceOf(TransportResourceMissingError);
      expect(classifyPublishOutcome(error)).toBe("not-sent");
      expect(error.message).toContain(topicFor("pt-", topic));
    } finally {
      await producer.stop();
    }
    await withRaw(async (raw) => {
      const names = (await raw.sns.send(new ListTopicsCommand({}))).Topics?.map((t) => t.TopicArn!) ?? [];
      expect(names.some((n) => n.endsWith(":" + topicFor("pt-", topic)))).toBe(false);
    });
  }, 60_000);

  it("create-if-missing builds the documented topology and leaves an existing queue alone", async () => {
    const topic = unique();
    const queue = queueFor("pt-", "app-a", topic);
    const consumer = bus("app-a", topic, () => {}, { publish: false, transport: { visibilityTimeoutSeconds: 7, maxReceiveCount: 4 } });
    await consumer.start();
    await consumer.stop();
    let url: string;
    await withRaw(async (raw) => {
      url = await raw.url(queue);
      const attrs = (await raw.sqs.send(new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ["All"] }))).Attributes!;
      expect(attrs["VisibilityTimeout"]).toBe("7");
      const redrive = JSON.parse(attrs["RedrivePolicy"]!);
      expect(redrive.maxReceiveCount).toBe(4);
      expect(redrive.deadLetterTargetArn.endsWith(":" + parkingQueueFor(queue))).toBe(true);
      expect(attrs["Policy"]).toContain("polytransit-sns-to-sqs");
      const parking = await raw.sqs.send(new GetQueueAttributesCommand({ QueueUrl: await raw.url(parkingQueueFor(queue)), AttributeNames: ["MessageRetentionPeriod"] }));
      expect(parking.Attributes!["MessageRetentionPeriod"]).toBe("1209600");
      const topicArn = (await raw.sns.send(new CreateTopicCommand({ Name: topicFor("pt-", topic) }))).TopicArn!;
      const subscriptions = (await raw.sns.send(new ListSubscriptionsByTopicCommand({ TopicArn: topicArn }))).Subscriptions!;
      expect(subscriptions.map((s) => s.Endpoint)).toEqual([attrs["QueueArn"]]);
      expect((await raw.sns.send(new GetSubscriptionAttributesCommand({ SubscriptionArn: subscriptions[0]!.SubscriptionArn! }))).Attributes!["RawMessageDelivery"]).toBe("true");
    });
    // A second start with other settings finds everything and alters nothing.
    const again = bus("app-a", topic, () => {}, { publish: false, transport: { visibilityTimeoutSeconds: 9 } });
    await again.start();
    await again.stop();
    await withRaw(async (raw) => {
      expect((await raw.sqs.send(new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ["VisibilityTimeout"] }))).Attributes!["VisibilityTimeout"]).toBe("7");
    });
  }, 60_000);

  it("retries a failing handler with the attempt counted, then succeeds", async () => {
    const topic = unique();
    const attempts: string[] = [];
    const consumer = bus("app-a", topic, (ctx) => {
      attempts.push(ctx.headers["x-retry-count"] ?? "0");
      if (attempts.length < 3) throw new Error("boom");
    }, { publish: false });
    const producer = bus("producer", topic);
    await consumer.start();
    await producer.start();
    try {
      await producer.publish(topic, { text: "x" });
      await until(() => attempts.length === 3);
      await wait(2000);
    } finally {
      await producer.stop();
      await consumer.stop();
    }
    expect(attempts).toEqual(["0", "1", "2"]);
  }, 60_000);

  it("parks a message that keeps failing with the fault reason, only for that application", async () => {
    const topic = unique();
    const seen = { "app-a": 0, "app-b": 0 };
    const failing = bus("app-a", topic, () => { seen["app-a"]++; throw new Error("always"); }, { publish: false, attempts: 2 });
    const healthy = bus("app-b", topic, () => { seen["app-b"]++; }, { publish: false });
    const producer = bus("producer", topic);
    for (const m of [failing, healthy, producer]) await m.start();
    try {
      await producer.publish(topic, { text: "x" });
      await until(() => seen["app-a"] === 2 && seen["app-b"] >= 1 && (failing.messageTransport as AwsSnsSqsTransport).stats.settled["fault"] === 1);
      await wait(2000);
    } finally {
      for (const m of [producer, healthy, failing]) await m.stop();
    }
    expect(seen).toEqual({ "app-a": 2, "app-b": 1 });   // the retry copy went back to the failing application's queue only
    await withRaw(async (raw) => {
      const [parked] = await raw.take(parkingQueueFor(queueFor("pt-", "app-a", topic)));
      expect(parked!.MessageAttributes![PARKED_REASON_ATTRIBUTE]!.StringValue).toBe("fault");
      const headers = JSON.parse(parked!.MessageAttributes![HEADERS_ATTRIBUTE]!.StringValue!);
      expect(headers["x-error-consumer"]).toBe("app-a");
      expect(headers["x-error-timestamp"]).toBeDefined();
      expect(await raw.take(parkingQueueFor(queueFor("pt-", "app-b", topic)), 1)).toEqual([]);
    });
  }, 60_000);

  it("maps every disposition to its SQS operation with no silent loss", async () => {
    const topic = unique();
    const handler = new Script((m) => {
      const kind = JSON.parse(m.body.toString()).payload.text as string;
      const count = Number(m.headers["x-retry-count"] ?? "0");
      switch (kind) {
        case "ack": return { disposition: "ack", errors: [] };
        case "retry-once": return count === 0 ? { disposition: "retry", reason: "try again", errors: [] } : { disposition: "ack", errors: [] };
        case "defer-once": return m.headers["x-retry-reason"] === undefined ? { disposition: "defer", reason: "busy", errors: [] } : { disposition: "ack", errors: [] };
        case "fault": return { disposition: "fault", reason: "gave up", errors: [] };
        case "invalid": return { disposition: "invalid", reason: "bad shape", errors: [{ path: "$.text", message: "must be shorter" }] };
        default: return { disposition: "discard", reason: "drop it", errors: [] };
      }
    });
    const identity = ContractIdentity.parse(`${topic}:1.0`);
    const consumer = new AwsSnsSqsTransport("app-a", options()), producer = new AwsSnsSqsTransport("producer", options());
    producer.declarePublisher(identity);
    await consumer.start();
    await producer.start();
    await consumer.startConsuming([{ contract: identity, handler, command: false }], { retry: new RetrySchedule(5, 0, 0, 1, false), shutdownTimeoutMs: 5000 });
    const sent: Record<string, string> = {};
    let settled: Record<string, number>;
    try {
      for (const kind of ["ack", "retry-once", "defer-once", "fault", "invalid", "discard"]) {
        const id = randomUUID();
        sent[kind] = id;
        const envelope = { messageId: id, messageType: topic, contractVersion: "1.0", timestamp: "2026-01-01T00:00:00.000Z", source: "producer", payload: { text: kind } };
        await producer.publish({
          contract: identity, body: Buffer.from(JSON.stringify(envelope)),
          headers: { "x-message-id": id, "x-message-type": topic, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "producer" },
        });
      }
      await until(() => handler.seen.length >= 8 && Object.values(consumer.stats.settled).reduce((a, b) => a + b, 0) >= 8, 60_000);   // 6 first deliveries + the retry copy + the defer copy
      await wait(3000);   // nothing else arrives: no redelivery of settled messages
      settled = { ...consumer.stats.settled };
    } finally {
      await consumer.stop();
      await producer.stop();
    }
    const byId = new Map<string, InboundTransportMessage[]>();
    for (const m of handler.seen) byId.set(m.headers["x-message-id"]!, [...(byId.get(m.headers["x-message-id"]!) ?? []), m]);
    for (const kind of ["ack", "fault", "invalid", "discard"]) expect(byId.get(sent[kind]!), kind).toHaveLength(1);   // settled, never redelivered
    const retried = byId.get(sent["retry-once"]!)!;
    expect(retried.map((m) => m.headers["x-retry-count"] ?? "0")).toEqual(["0", "1"]);   // the attempt is counted; the canonical id is stable
    expect(retried[1]!.headers["x-retry-reason"]).toBe("try again");
    expect(retried[1]!.headers["x-retry-timestamp"]).toBeDefined();
    const deferred = byId.get(sent["defer-once"]!)!;
    expect(deferred).toHaveLength(2);
    expect(deferred[1]!.headers["x-retry-count"] ?? "0").toBe("0");   // a deferral spends no attempt
    expect(deferred[1]!.headers["x-retry-reason"]).toBe("busy");
    expect(settled).toEqual({ ack: 3, retry: 1, defer: 1, fault: 1, invalid: 1, discard: 1 });
    await withRaw(async (raw) => {
      const parked = await raw.take(parkingQueueFor(queueFor("pt-", "app-a", topic)));
      const reasons = parked.map((m) => m.MessageAttributes![PARKED_REASON_ATTRIBUTE]!.StringValue!).sort();
      expect(reasons).toEqual(["fault", "invalid"]);   // Discard is dropped, not parked
      const invalid = parked.find((m) => m.MessageAttributes![PARKED_REASON_ATTRIBUTE]!.StringValue === "invalid")!;
      expect(JSON.parse(JSON.parse(invalid.MessageAttributes![HEADERS_ATTRIBUTE]!.StringValue!)["x-invalid-errors"])).toEqual([{ path: "$.text", message: "must be shorter" }]);
    });
  }, 120_000);

  it("gives the message back when a stop interrupts its handler, for another worker", async () => {
    const topic = unique();
    let started = false;
    const finished: string[] = [];
    const first = bus("app-a", topic, async () => { started = true; await wait(60_000); }, { publish: false, transport: { visibilityTimeoutSeconds: 60 } });
    (first.messageTransport as any).shutdownTimeoutMs = 1000;
    const producer = bus("producer", topic);
    await first.start();
    await producer.start();
    try {
      await producer.publish(topic, { text: "survives" });
      await until(() => started, 20_000);
      (first.messageTransport as any).shutdownTimeoutMs = 1000;
      await first.stop();   // the handler outlives the shutdown timeout: the message is released, not lost
      const second = bus("app-a", topic, (ctx) => void finished.push(ctx.payload.text), { publish: false, transport: { visibilityTimeoutSeconds: 60 } });
      await second.start();
      try { await until(() => finished[0] === "survives", 20_000); } finally { await second.stop(); }   // well inside the 60 s visibility timeout: released, not waited out
    } finally {
      await producer.stop();
    }
  }, 120_000);

  it("keeps a slow handler's message by extending the visibility timeout", async () => {
    const topic = unique();
    const handled: string[] = [];
    const slow = async (ctx: MessageContext) => { await wait(9000); handled.push(ctx.payload.text); };   // longer than the 4 s visibility timeout
    const consumer = bus("app-a", topic, slow, { publish: false, transport: { visibilityTimeoutSeconds: 4, maxConcurrentCalls: 2 } });
    const twin = bus("app-a", topic, slow, { publish: false, transport: { visibilityTimeoutSeconds: 4 } });
    const producer = bus("producer", topic);
    for (const m of [consumer, twin, producer]) await m.start();
    try {
      await producer.publish(topic, { text: "once" });
      await until(() => handled.length > 0, 30_000);
      await wait(6000);
    } finally {
      for (const m of [producer, twin, consumer]) await m.stop();
    }
    expect(handled).toEqual(["once"]);   // not delivered a second time to the other worker
    expect((consumer.messageTransport as AwsSnsSqsTransport).stats.visibilityExtended + (twin.messageTransport as AwsSnsSqsTransport).stats.visibilityExtended).toBeGreaterThanOrEqual(2);
  }, 90_000);
});

// -- commands (PT-944), against LocalStack -----------------------------------------------------------------------------
function cmdBus(app: string, contract: string, handler?: (ctx: MessageContext) => void | Promise<void>, o: { sender?: boolean; attempts?: number; inbox?: boolean; transport?: Partial<AwsSnsSqsOptions> } = {}): Messaging {
  const m = new Messaging({
    applicationName: app, transport: new AwsSnsSqsTransport(app, options(o.transport)), retryInitialDelayMs: 0, retryJitter: false, maxConsumerAttempts: o.attempts ?? 5, shutdownTimeoutMs: 5000,
    logger: process.env.TS_DEBUG ? console : undefined, ...(o.inbox ? { inbox: new InMemoryInboxStore() } : {}),
  } as any);
  if (o.sender !== false) m.sends(`${contract}:1.0`, { validate: false });
  if (handler) m.handles(`${contract}:1.0`, handler, { validate: false });
  return m;
}

localstack("the AWS SNS/SQS transport: commands against LocalStack", () => {
  it("delivers a command to one worker of the endpoint, never as an event and never to another endpoint", async () => {
    const contract = unique();
    const got: [string, string][] = [];
    const events: MessageContext[] = [], others: MessageContext[] = [];
    const worker = (n: string) => async (ctx: MessageContext) => { await wait(200); got.push([n, ctx.payload.text]); };
    const workers = ["w1", "w2", "w3"].map((n) => cmdBus("billing", contract, worker(n), { sender: false }));
    const bystander = cmdBus("other", contract, (ctx) => void others.push(ctx), { sender: false });   // another endpoint's handler of the same contract: its own queue
    const sender = cmdBus("producer", contract);
    const watcher = bus("watcher", contract, (ctx) => void events.push(ctx), { publish: false });      // a subscribed event consumer of the same name: must see nothing
    for (const m of [...workers, bystander, sender, watcher]) await m.start();
    try {
      for (let i = 0; i < 20; i++) await sender.send(contract, "billing", { text: String(i) });
      await until(() => got.length >= 20, 60_000);
      await wait(2000);
    } finally {
      for (const m of [sender, watcher, bystander, ...workers]) await m.stop();
    }
    expect(got.map(([, t]) => t).sort()).toEqual(Array.from({ length: 20 }, (_, i) => String(i)).sort());   // each command exactly once, none lost
    expect(new Set(got.map(([n]) => n)).size).toBeGreaterThan(1);
    expect(events).toEqual([]);
    expect(others).toEqual([]);
  }, 120_000);

  it("keeps identity and headers and handles a command written like the .NET adapter", async () => {
    const contract = unique();
    const got: MessageContext[] = [];
    const consumer = cmdBus("billing", contract, (ctx) => void got.push(ctx), { sender: false });
    const sender = cmdBus("producer", contract);
    await consumer.start();
    await sender.start();
    try {
      await sender.send(contract, "billing", { text: "go" }, { correlationId: "c-5" });
      await until(() => got.length === 1);
      expect(got[0]!.payload).toEqual({ text: "go" });
      expect(got[0]!.correlationId).toBe("c-5");
      expect(got[0]!.source).toBe("producer");
      expect(got[0]!.headers["x-message-kind"]).toBe("command");
      expect(got[0]!.headers["x-endpoint"]).toBe("billing");
      // A command written the way the .NET transport writes one (a plain SQS SendMessage with the headers attribute) is handled unchanged.
      const netId = randomUUID();
      const envelope = { messageId: netId, messageType: contract, contractVersion: "1.0", timestamp: "2026-01-01T00:00:00.000Z", source: "dotnet-app", correlationId: "net-corr", payload: { text: "from dotnet" } };
      const headers = { "x-message-id": netId, "x-message-type": contract, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dotnet-app", "x-correlation-id": "net-corr", "x-message-kind": "command", "x-endpoint": "billing" };
      await withRaw(async (raw) => {
        await raw.sqs.send(new SendMessageCommand({ QueueUrl: await raw.url(commandQueueFor("pt-", "billing", contract)), MessageBody: JSON.stringify(envelope), MessageAttributes: { [HEADERS_ATTRIBUTE]: { DataType: "String", StringValue: JSON.stringify(headers) } } }));
      });
      await until(() => got.length === 2);
      expect(got[1]!.messageId).toBe(netId);
      expect(got[1]!.payload).toEqual({ text: "from dotnet" });
      expect(got[1]!.source).toBe("dotnet-app");
    } finally {
      await sender.stop();
      await consumer.stop();
    }
  }, 60_000);

  it("reports a command to a missing endpoint as unroutable, never creates the queue and never sends an event", async () => {
    const contract = unique();
    const watcherEvents: MessageContext[] = [];
    const watcher = bus("watcher", contract, (ctx) => void watcherEvents.push(ctx), { publish: false });
    const sender = cmdBus("producer", contract);   // create-if-missing: still never creates a command queue
    await watcher.start();
    await sender.start();
    try {
      const error = await sender.send(contract, "no-such-endpoint", { text: "x" }).catch((e) => e);
      expect(error).toBeInstanceOf(EndpointNotFoundError);
      expect(classifyPublishOutcome(error)).toBe("unroutable");
      expect(error.message).toContain(commandQueueFor("pt-", "no-such-endpoint", contract));
      await wait(2000);
    } finally {
      await sender.stop();
      await watcher.stop();
    }
    expect(watcherEvents).toEqual([]);   // a failed command is not an event
    await withRaw(async (raw) => { await expect(raw.url(commandQueueFor("pt-", "no-such-endpoint", contract))).rejects.toThrow(); });
  }, 60_000);

  it("fails the startup of a command handler whose queue is missing, naming the queue", async () => {
    const contract = unique();
    const verify = { provisioningMode: TransportProvisioningMode.VerifyExisting };
    const error = await failsToStart(cmdBus("billing", contract, () => {}, { sender: false, transport: verify }));
    expect(error).toBeInstanceOf(TransportResourceMissingError);
    expect(error.message).toContain(commandQueueFor("pt-", "billing", contract));
    const provision = cmdBus("billing", contract, () => {}, { sender: false });   // create-if-missing by the receiving application
    await provision.start();
    await provision.stop();
    const found = cmdBus("billing", contract, () => {}, { sender: false, transport: verify });
    await found.start();   // and now the verifying one finds it
    await found.stop();
  }, 60_000);

  it("suppresses a duplicate command delivery with the inbox, and accepted is not handled", async () => {
    const contract = unique();
    const handled: string[] = [];
    const handler = (ctx: MessageContext) => void handled.push(ctx.payload.text);
    const provision = cmdBus("billing", contract, handler, { sender: false, inbox: true });
    const sender = cmdBus("producer", contract);
    await provision.start();
    await provision.stop();   // the queue exists, no worker runs
    await sender.start();
    try {
      await sender.send(contract, "billing", { text: "waits" });   // accepted by SQS although nobody is handling
      expect(handled).toEqual([]);
      const id = randomUUID();
      const envelope = { messageId: id, messageType: contract, contractVersion: "1.0", timestamp: "2026-01-01T00:00:00.000Z", source: "producer", payload: { text: "twice" } };
      const headers = { "x-message-id": id, "x-message-type": contract, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "producer", "x-message-kind": "command", "x-endpoint": "billing" };
      await withRaw(async (raw) => {   // the same message id delivered twice, as SQS Standard may
        const url = await raw.url(commandQueueFor("pt-", "billing", contract));
        for (let i = 0; i < 2; i++) await raw.sqs.send(new SendMessageCommand({ QueueUrl: url, MessageBody: JSON.stringify(envelope), MessageAttributes: { [HEADERS_ATTRIBUTE]: { DataType: "String", StringValue: JSON.stringify(headers) } } }));
      });
      const consumer = cmdBus("billing", contract, handler, { sender: false, inbox: true });
      await consumer.start();
      try {
        await until(() => [...handled].sort().join() === "twice,waits");
        await wait(2000);
      } finally {
        await consumer.stop();
      }
    } finally {
      await sender.stop();
    }
    expect([...handled].sort()).toEqual(["twice", "waits"]);   // "twice" ran once
  }, 90_000);

  it("retries a failing command on its queue, then parks it with the fault reason", async () => {
    const contract = unique();
    const attempts: string[] = [];
    const worker = cmdBus("billing", contract, (ctx) => { attempts.push(ctx.headers["x-retry-count"] ?? "0"); throw new Error("always"); }, { sender: false, attempts: 3 });
    const sender = cmdBus("producer", contract);
    await worker.start();
    await sender.start();
    try {
      await sender.send(contract, "billing", { text: "x" });
      await until(() => attempts.length === 3);
      await wait(2000);
    } finally {
      await sender.stop();
      await worker.stop();
    }
    expect(attempts).toEqual(["0", "1", "2"]);
    await withRaw(async (raw) => {
      const [parked] = await raw.take(parkingQueueFor(commandQueueFor("pt-", "billing", contract)));
      expect(parked!.MessageAttributes![PARKED_REASON_ATTRIBUTE]!.StringValue).toBe("fault");
      expect(JSON.parse(parked!.MessageAttributes![HEADERS_ATTRIBUTE]!.StringValue!)["x-error-consumer"]).toBe("billing");
    });
  }, 60_000);
});

// -- real AWS (gated; docs/live-cloud.md) ------------------------------------------------------------------------------
// -- request / response (docs/request-response-cloud-design.md), against LocalStack ---------------------------------------
function reqBus(app: string, contract: string, o: { ask?: boolean; answer?: (ctx: MessageContext) => unknown } = {}): Messaging {
  const m = new Messaging({
    applicationName: app, transport: new AwsSnsSqsTransport(app, options()), retryInitialDelayMs: 0, retryJitter: false, maxConsumerAttempts: 1, shutdownTimeoutMs: 5000,
    logger: process.env.TS_DEBUG ? console : undefined,
  } as any);
  if (o.ask) m.requests(`${contract}:1.0`, `${contract}.answer:1.0`, { validate: false });
  if (o.answer) m.responds(`${contract}:1.0`, `${contract}.answer:1.0`, o.answer as any, { validate: false });
  return m;
}

const double = (ctx: MessageContext) => {
  if (ctx.payload.reject) throw new RequestFailure("not-allowed", "nope");
  return { doubled: ctx.payload.n * 2 };
};
const shortId = (stem: string) => stem + randomUUID().replaceAll("-", "").slice(0, 8);

localstack("the AWS SNS/SQS transport: request/response against LocalStack", () => {
  const raw = () => new SQSClient({ region: "us-east-1", endpoint: ENDPOINT, credentials: CREDENTIALS });
  const replyQueues = async (sqs: SQSClient, app: string) => (await sqs.send(new ListQueuesCommand({ QueueNamePrefix: replyQueuePrefixFor("pt-", app) }))).QueueUrls ?? [];

  it("answers a request and the reply queue lives only while the process runs", async () => {
    const contract = unique(), server = shortId("rsp"), callerApp = shortId("cal"), sqs = raw();
    const responder = reqBus(server, contract, { answer: double }), caller = reqBus(callerApp, contract, { ask: true });
    await responder.start();
    await caller.start();
    try {
      expect(await replyQueues(sqs, callerApp)).toEqual([]);   // nothing yet: no request, no queue, no polling
      expect(await caller.request(contract, server, { n: 21 }, { correlationId: "c-ask", timeoutMs: 20_000 })).toEqual({ doubled: 42 });
      const [url] = await replyQueues(sqs, callerApp);
      expect(url).toBeDefined();
      expect((await sqs.send(new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ["MessageRetentionPeriod"] }))).Attributes!.MessageRetentionPeriod).toBe("60");
      expect((await sqs.send(new ListQueueTagsCommand({ QueueUrl: url }))).Tags!["polytransit:owner"]).toBe(callerApp);
      await expect(caller.request(contract, server, { n: 1, reject: true }, { timeoutMs: 20_000 })).rejects.toMatchObject({ code: "not-allowed" });
      const ns = [...Array(10).keys()].map((i) => i + 1);
      expect(await Promise.all(ns.map((n) => caller.request(contract, server, { n }, { timeoutMs: 30_000 })))).toEqual(ns.map((n) => ({ doubled: n * 2 })));
      await expect(caller.request(contract, "nobody-home", { n: 1 }, { timeoutMs: 5000 })).rejects.toBeInstanceOf(EndpointNotFoundError);   // reported, never created, nothing awaited
      expect((caller as any).pending.size).toBe(0);
      expect((caller as any).transport.pendingReplies.size).toBe(0);
    } finally {
      await caller.stop();
      await responder.stop();
    }
    expect(await replyQueues(sqs, callerApp)).toEqual([]);   // deleted at a graceful stop
  }, 90_000);

  it("releases a request that times out, drops a late answer, and a stopped caller is not an error", async () => {
    const contract = unique(), server = shortId("rsp"), callerApp = shortId("cal");
    let release!: () => void;
    const gate = new Promise<void>((r) => { release = r; });
    const responder = reqBus(server, contract, { answer: async () => { await gate; return { doubled: 0 }; } }), caller = reqBus(callerApp, contract, { ask: true });
    await responder.start();
    await caller.start();
    try {
      await expect(caller.request(contract, server, { n: 1 }, { timeoutMs: 1000 })).rejects.toBeInstanceOf(RequestTimeoutError);
      expect((caller as any).pending.size).toBe(0);
      release();
      await wait(3000);   // the late answer lands in the queue (or is dropped) and nothing breaks
      expect((caller as any).pending.size).toBe(0);
      const ac = new AbortController();
      const pending = caller.request(contract, server, { n: 2 }, { timeoutMs: 30_000, signal: ac.signal }).catch(() => undefined);
      await wait(2000);
      ac.abort();
      await pending;
      await caller.stop();   // the caller goes away; its queue with it
      await wait(3000);
      expect(responder.isReady).toBe(true);   // the answer to a queue that no longer exists was dropped, not raised
    } finally {
      release();
      for (const m of [caller, responder]) await m.stop().catch(() => {});
    }
  }, 90_000);

  it("never lets a starting sibling take a live queue, and creates a deleted queue again", async () => {
    const contract = unique(), server = shortId("rsp"), callerApp = shortId("cal"), sqs = raw();
    const responder = reqBus(server, contract, { answer: double }), first = reqBus(callerApp, contract, { ask: true }), second = reqBus(callerApp, contract, { ask: true });
    await responder.start();
    await first.start();
    try {
      expect(await first.request(contract, server, { n: 1 }, { timeoutMs: 20_000 })).toEqual({ doubled: 2 });
      await second.start();   // same application: its start sweeps abandoned queues, but the first one's is fresh
      expect(await second.request(contract, server, { n: 3 }, { timeoutMs: 20_000 })).toEqual({ doubled: 6 });
      expect((await replyQueues(sqs, callerApp)).length).toBe(2);
      expect(await first.request(contract, server, { n: 4 }, { timeoutMs: 20_000 })).toEqual({ doubled: 8 });
      for (const url of await replyQueues(sqs, callerApp)) await sqs.send(new DeleteQueueCommand({ QueueUrl: url }));   // taken from under both
      let answered: unknown;
      for (let i = 0; i < 3 && answered === undefined; i++) {
        answered = await first.request(contract, server, { n: 5 }, { timeoutMs: 6000 }).catch((ex) => { if (!(ex instanceof RequestTimeoutError)) throw ex; return undefined; });   // a reply sent while the queue was missing is lost
      }
      expect(answered).toEqual({ doubled: 10 });
    } finally {
      for (const m of [first, second, responder]) await m.stop().catch(() => {});
    }
  }, 120_000);

  it("works across SDKs: a .NET-style requester gets a TypeScript answer and a TypeScript requester gets a .NET-style answer", async () => {
    const contract = unique(), server = shortId("rsp"), callerApp = shortId("cal"), sqs = raw();
    const queue = commandQueueFor("pt-", server, contract);
    const wire = (messageId: string, kind: string, extra: Record<string, string>, payload: unknown, name: string) => {
      const envelope = { messageId, messageType: name, contractVersion: "1.0", timestamp: "2026-01-01T00:00:00.000Z", source: "dotnet-app", correlationId: "net-corr", payload, ...(extra["x-in-reply-to"] ? { causationId: extra["x-in-reply-to"] } : {}) };
      const headers = { "x-message-id": messageId, "x-message-type": name, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dotnet-app", "x-correlation-id": "net-corr", "x-message-kind": kind, ...extra };
      return { body: JSON.stringify(envelope), attributes: { [HEADERS_ATTRIBUTE]: { DataType: "String", StringValue: JSON.stringify(headers) } } };
    };
    const read = async (url: string) => {
      const deadline = Date.now() + 15_000;
      while (Date.now() < deadline) {
        const [m] = (await sqs.send(new ReceiveMessageCommand({ QueueUrl: url, MaxNumberOfMessages: 1, WaitTimeSeconds: 2, MessageAttributeNames: ["All"] }))).Messages ?? [];
        if (m) {
          await sqs.send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: m.ReceiptHandle }));
          return { headers: JSON.parse(m.MessageAttributes![HEADERS_ATTRIBUTE]!.StringValue!) as Record<string, string>, envelope: JSON.parse(m.Body!) };
        }
      }
      throw new Error("nothing arrived");
    };

    // A request written the way the .NET requester writes one (to its own per-process reply queue), answered by TypeScript.
    const responder = reqBus(server, contract, { answer: (ctx) => ({ doubled: ctx.payload.n * 2 }) });
    await responder.start();
    const session = randomUUID().replaceAll("-", ""), requestId = randomUUID();
    try {
      const replyUrl = (await sqs.send(new CreateQueueCommand({ QueueName: `pt-${escape(callerApp)}__reply__${session}`, Attributes: { MessageRetentionPeriod: "60" } }))).QueueUrl!;
      const expires = new Date(Date.now() + 60_000).toISOString();
      const w = wire(requestId, "request", { "x-endpoint": server, "x-reply-to": `${callerApp}._reply.${session}`, "x-expires-at": expires }, { n: 21 }, contract);
      await sqs.send(new SendMessageCommand({ QueueUrl: (await sqs.send(new GetQueueUrlCommand({ QueueName: queue }))).QueueUrl, MessageBody: w.body, MessageAttributes: w.attributes }));
      const { headers, envelope } = await read(replyUrl);
      await sqs.send(new DeleteQueueCommand({ QueueUrl: replyUrl }));
      expect(headers["x-message-kind"]).toBe("response");
      expect(headers["x-in-reply-to"]).toBe(requestId);
      expect(headers["x-reply-status"]).toBe("ok");
      expect(headers["x-message-type"]).toBe(`${contract}.answer`);
      expect(envelope.payload).toEqual({ doubled: 42 });
      expect(envelope.causationId).toBe(requestId);
      expect(envelope.correlationId).toBe("net-corr");
    } finally {
      await responder.stop();
    }

    // A request written by TypeScript, answered the way the .NET responder answers: a message in the caller's reply queue.
    const caller = reqBus(callerApp, contract, { ask: true });
    await caller.start();
    try {
      let task = caller.request(contract, server, { n: 4 }, { timeoutMs: 40_000 });
      let requestUrl: string | undefined;
      for (let i = 0; i < 20 && !requestUrl; i++) {
        requestUrl = (await sqs.send(new GetQueueUrlCommand({ QueueName: queue })).catch(() => undefined))?.QueueUrl;
        if (!requestUrl) await wait(500);
      }
      if (!requestUrl) {   // the responder's queue was deleted with its stop: the endpoint is gone
        await expect(task).rejects.toBeInstanceOf(EndpointNotFoundError);
        requestUrl = (await sqs.send(new CreateQueueCommand({ QueueName: queue }))).QueueUrl!;
        task = caller.request(contract, server, { n: 4 }, { timeoutMs: 40_000 });
      }
      const { headers: props, envelope } = await read(requestUrl);
      expect(props["x-message-kind"]).toBe("request");
      expect(props["x-endpoint"]).toBe(server);
      expect(props["x-expires-at"]).toMatch(/Z$/);
      expect(props["x-reply-to"]).toMatch(new RegExp(`^${callerApp}\\._reply\\.`));
      expect(envelope.payload).toEqual({ n: 4 });
      const w = wire(randomUUID(), "response", { "x-in-reply-to": props["x-message-id"]!, "x-reply-status": "ok" }, { doubled: 8 }, `${contract}.answer`);
      await sqs.send(new SendMessageCommand({ QueueUrl: (await sqs.send(new GetQueueUrlCommand({ QueueName: replyQueueFor("pt-", props["x-reply-to"]!) }))).QueueUrl, MessageBody: w.body, MessageAttributes: w.attributes }));
      await sqs.send(new DeleteQueueCommand({ QueueUrl: requestUrl }));
      expect(await task).toEqual({ doubled: 8 });
    } finally {
      await caller.stop();
    }
  }, 120_000);
});

real("the AWS SNS/SQS transport against a real account (gated; docs/live-cloud.md)", () => {
  // Everything a real run creates carries the prefix "ptsmoke-" (the IAM policy and the workflow's sweep cover only that) and is deleted in `finally`, also after a failure.
  const PREFIX = "ptsmoke-";
  const region = process.env.AWS_REGION ?? process.env.AWS_DEFAULT_REGION ?? "us-east-1";
  const letters = (hex: string) => [...hex].map((c) => String.fromCharCode(97 + Number.parseInt(c, 16))).join("");
  const names = () => {
    const run = randomUUID().replaceAll("-", "").slice(0, 8);
    return { run, contract: `smoke.${letters(run)}`, app: (n: string) => `smoke-${run}-${n}` };
  };
  const opts = (extra: Partial<AwsSnsSqsOptions> = {}): AwsSnsSqsOptions => ({ region, namePrefix: PREFIX, provisioningMode: TransportProvisioningMode.CreateIfMissing, waitTimeSeconds: 5, ...extra });

  /** Deletes the named queues and topics; a missing one is ignored. */
  async function cleanup(queues: string[], topics: string[]): Promise<void> {
    const sqs = new SQSClient({ region }), sns = new SNSClient({ region });
    try {
      for (const name of queues) {
        try { await sqs.send(new DeleteQueueCommand({ QueueUrl: (await sqs.send(new GetQueueUrlCommand({ QueueName: name }))).QueueUrl! })); } catch { /* not found */ }
      }
      for (const name of topics) {
        try { await sns.send(new DeleteTopicCommand({ TopicArn: (await sns.send(new CreateTopicCommand({ Name: name }))).TopicArn! })); } catch { /* not found */ }
      }
    } finally { sqs.destroy(); sns.destroy(); }
  }

  /** Receives from a queue (and deletes what it took), for the parking-queue check. */
  async function takeFrom(queue: string, timeoutMs: number): Promise<Message[]> {
    const sqs = new SQSClient({ region });
    try {
      const url = (await sqs.send(new GetQueueUrlCommand({ QueueName: queue }))).QueueUrl!;
      const deadline = Date.now() + timeoutMs;
      while (Date.now() < deadline) {
        const out = (await sqs.send(new ReceiveMessageCommand({ QueueUrl: url, MaxNumberOfMessages: 10, WaitTimeSeconds: 5, MessageAttributeNames: ["All"] }))).Messages ?? [];
        for (const m of out) await sqs.send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: m.ReceiptHandle! }));
        if (out.length > 0) return out;
      }
      return [];
    } finally { sqs.destroy(); }
  }

  it("create-if-missing, then events flow between independent subscribers", async () => {
    const { contract, app } = names();
    const apps = [app("a"), app("b")];
    const got: Record<string, string[]> = { [apps[0]!]: [], [apps[1]!]: [] };
    const consumers = apps.map((a) => {
      const m = new Messaging({ applicationName: a, transport: new AwsSnsSqsTransport(a, opts()) });
      m.consumes(`${contract}:1.0`, (ctx) => void got[a]!.push(ctx.payload.text), { validate: false });
      return m;
    });
    const producer = new Messaging({ applicationName: app("p"), transport: new AwsSnsSqsTransport(app("p"), opts()) });
    producer.publishes(`${contract}:1.0`, { validate: false });
    try {
      for (const m of [...consumers, producer]) await m.start();
      await producer.publish(contract, { text: "real" });
      await until(() => Object.values(got).every((v) => v[0] === "real"), 90_000);
    } finally {
      for (const m of [producer, ...consumers]) await m.stop().catch(() => {});
      await cleanup(apps.flatMap((a) => [queueFor(PREFIX, a, contract), parkingQueueFor(queueFor(PREFIX, a, contract))]), [topicFor(PREFIX, contract)]);
    }
  }, 180_000);

  it("a command to an endpoint is unroutable before the receiving application started, and delivered after", async () => {
    const { contract, app } = names();
    const endpoint = app("w"), got: string[] = [];
    const worker = new Messaging({ applicationName: endpoint, transport: new AwsSnsSqsTransport(endpoint, opts()) });
    worker.handles(`${contract}:1.0`, (ctx) => void got.push(ctx.payload.text), { validate: false });
    const sender = new Messaging({ applicationName: app("s"), transport: new AwsSnsSqsTransport(app("s"), opts()) });
    sender.sends(`${contract}:1.0`, { validate: false });
    const cmd = commandQueueFor(PREFIX, endpoint, contract);
    try {
      await sender.start();
      await expect(sender.send(contract, endpoint, { text: "too early" })).rejects.toBeInstanceOf(EndpointNotFoundError);   // a sender never creates the queue
      await worker.start();                                                                                                    // the receiving application creates it
      const t0 = Date.now();
      for (;;) {   // a just-created SQS queue is not visible to every request at once
        try { await sender.send(contract, endpoint, { text: "real-command" }); break; } catch (ex) {
          if (!(ex instanceof EndpointNotFoundError) || Date.now() - t0 > 60_000) throw ex;
          await new Promise((r) => setTimeout(r, 1000));
        }
      }
      console.log(`command accepted ${((Date.now() - t0) / 1000).toFixed(1)}s after the receiver started`);
      await until(() => got[0] === "real-command", 90_000);
    } finally {
      for (const m of [sender, worker]) await m.stop().catch(() => {});
      await cleanup([cmd, parkingQueueFor(cmd)], []);
    }
  }, 180_000);

  it("a command whose handler always faults is parked with its original message id", async () => {
    const { contract, app } = names();
    const endpoint = app("w"), ids: string[] = [];
    const worker = new Messaging({ applicationName: endpoint, transport: new AwsSnsSqsTransport(endpoint, opts()), maxConsumerAttempts: 1, retryInitialDelayMs: 0, retryJitter: false } as any);
    worker.handles(`${contract}:1.0`, (ctx) => { ids.push(ctx.messageId); throw new Error("always"); }, { validate: false });
    const sender = new Messaging({ applicationName: app("s"), transport: new AwsSnsSqsTransport(app("s"), opts()) });
    sender.sends(`${contract}:1.0`, { validate: false });
    const cmd = commandQueueFor(PREFIX, endpoint, contract);
    try {
      await worker.start();
      await sender.start();
      await sender.send(contract, endpoint, { text: "poison" });
      await until(() => ids.length >= 1, 90_000);
      const [parked] = await takeFrom(parkingQueueFor(cmd), 90_000);
      expect(parked).toBeDefined();
      expect(parked!.MessageAttributes![PARKED_REASON_ATTRIBUTE]!.StringValue).toBe("fault");
      expect(JSON.parse(parked!.MessageAttributes![HEADERS_ATTRIBUTE]!.StringValue!)["x-message-id"]).toBe(ids[0]);
      expect(JSON.parse(parked!.Body!).messageId).toBe(ids[0]);
    } finally {
      for (const m of [sender, worker]) await m.stop().catch(() => {});
      await cleanup([cmd, parkingQueueFor(cmd)], []);
    }
  }, 180_000);
});
