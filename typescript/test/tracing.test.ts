// PT-304: correlation, causation and OpenTelemetry spans (docs/observability.md). Unit tests need no broker; the live ones need the stack.
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { context, SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { BasicTracerProvider, InMemorySpanExporter, SimpleSpanProcessor, type ReadableSpan } from "@opentelemetry/sdk-trace-base";
import amqp from "amqplib";
import { beforeEach, describe, expect, it } from "vitest";
import { ConsumerPipeline, ContractIdentity, currentMessage, Messaging, SchemaValidator } from "../src/index.js";
import * as telemetry from "../src/telemetry.js";

const SECRET = "S3CR3T-card-4111111111111111";
const root = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const json = (p: string) => JSON.parse(readFileSync(p, "utf8"));
const vectors = <T>(name: string): T[] => json(join(root, "conformance", "tracing", name)).cases;
type TraceCase = { name: string; header: string | null; valid: boolean; traceId?: string; parentId?: string; sampled?: boolean };
type CorrelationCase = { name: string; inbound: { messageId: string; correlationId: string | null } | null; explicit: { correlationId?: string; causationId?: string };
  expect: { correlationId: string | null; causationId: string | null } };

context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
const exporter = new InMemorySpanExporter();
const provider = new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] });
trace.setGlobalTracerProvider(provider);
const caller = provider.getTracer("tests.caller");

beforeEach(() => exporter.reset());

const contract = () => ({
  identity: ContractIdentity.parse("orders.order-submitted:1.0"),
  hash: "sha256:x",
  validator: new SchemaValidator(json(join(root, "contracts/orders/order-submitted/1.0.json"))),
});
const body = (o: { id?: string; payload?: unknown; correlation?: string | null; causation?: string | null } = {}) =>
  Buffer.from(JSON.stringify({
    messageId: o.id ?? randomUUID(), messageType: "orders.order-submitted", contractVersion: "1.0", timestamp: "2026-10-02T20:30:00Z", source: "s",
    correlationId: o.correlation ?? null, causationId: o.causation ?? null,
    payload: o.payload ?? { orderId: randomUUID(), total: 1.5, submittedAt: "2026-10-02T20:30:00Z" },
  }));
const H = { "x-messaging-protocol-version": "1" };

const mine = () => exporter.getFinishedSpans().filter((s) => s.instrumentationScope.name === "polytransit");
const byKind = (kind: SpanKind): ReadableSpan => {
  const found = mine().filter((s) => s.kind === kind);
  expect(found.map((s) => s.name), "spans").toHaveLength(1);
  return found[0]!;
};
const everything = (s: ReadableSpan): string[] => [
  s.name, s.status.message ?? "", ...Object.values(s.attributes).map(String),
  ...s.events.flatMap((e) => [e.name, ...Object.values(e.attributes ?? {}).map(String)]),
];
const expectNoSecret = () => {
  for (const s of exporter.getFinishedSpans()) expect(everything(s).some((v) => v.includes("S3CR3T") || v.includes("4111")), s.name).toBe(false);
};

describe("conformance: traceparent", () => {
  it.each(vectors<TraceCase>("traceparent.json"))("$name", async (c) => {
    const seen: { traceId: string; flags: number }[] = [];
    const headers: Record<string, string> = { ...H };
    if (c.header !== null) headers["traceparent"] = c.header;
    const r = await new ConsumerPipeline(contract(), async () => {
      const sc = trace.getActiveSpan()!.spanContext();
      seen.push({ traceId: sc.traceId, flags: sc.traceFlags });
    }).handle(body(), headers);

    expect(r.disposition).toBe("ack"); // an unreadable header never fails delivery
    expect(seen).toHaveLength(1);
    if (c.valid) {
      expect(seen[0]!.traceId).toBe(c.traceId);
      expect((seen[0]!.flags & 1) === 1).toBe(c.sampled);
      if (c.sampled) expect(byKind(SpanKind.CONSUMER).parentSpanContext?.spanId).toBe(c.parentId);
    } else {
      expect(byKind(SpanKind.CONSUMER).parentSpanContext).toBeUndefined(); // a new trace
    }
  });
});

describe("conformance: correlation", () => {
  it.each(vectors<CorrelationCase>("correlation.json"))("$name", (c) => {
    const inbound = c.inbound ? { messageId: c.inbound.messageId, correlationId: c.inbound.correlationId } : undefined;
    const got = telemetry.resolveCorrelation(inbound, c.explicit.correlationId, c.explicit.causationId);
    expect(got).toEqual({ correlationId: c.expect.correlationId, causationId: c.expect.causationId });
  });
});

describe("messaging.system", () => {
  it.each([
    ["rabbitmq", "rabbitmq", "rabbitmq"], ["azure-service-bus", "servicebus", "servicebus"], ["aws-sns-sqs", "aws_sqs", "aws_sns"],
    ["memory", "memory", "memory"], ["unknown", "_OTHER", "_OTHER"], [undefined, "_OTHER", "_OTHER"],
  ])("comes from the transport provider %s", async (provider, system, eventSystem) => {
    expect(telemetry.messagingSystem(provider)).toBe(system);
    const c = { name: "orders.order-submitted", version: "1.0" };
    const systems = async (): Promise<string[]> => {
      await telemetry.withPublishSpan(true, c, "d", async () => {}, false, system);
      await telemetry.withPublishSpan(true, c, "d", async () => {}, true, system);
      await telemetry.withProcessSpan(true, {}, async () => {}, system);
      return exporter.getFinishedSpans().map((s) => String(s.attributes["messaging.system"]));
    };
    expect(await systems()).toEqual([eventSystem, system, system]);
  });
});

describe("messaging.destination.name", () => {
  it("is the entity the transport names, else the RabbitMQ name", () => {
    const named = { eventDestination: (c: string) => `pt-${c}`, commandDestination: (e: string, c: string) => `pt-${e}__${c}__cmd` };
    expect(telemetry.destination(named, "orders")).toBe("pt-orders");
    expect(telemetry.destination(named, "orders", "shop")).toBe("pt-shop__orders__cmd");
    expect(telemetry.destination({}, "orders")).toBe("message.orders");
    expect(telemetry.destination({}, "orders", "shop")).toBe("shop.orders._command");
    expect(telemetry.destination({ eventDestination: () => { throw new Error("bad"); } }, "orders")).toBe("message.orders");
  });

  it("is the real topic or queue on Azure Service Bus and AWS", async () => {
    const { AwsSnsSqsTransport } = await import("../src/aws-sns-sqs.js");
    const { AzureServiceBusTransport } = await import("../src/azure-servicebus.js");
    const aws = new AwsSnsSqsTransport("shop", { region: "us-east-1" });
    expect(aws.eventDestination("orders.order-submitted")).toBe("pt-orders_porder-submitted");
    expect(aws.commandDestination("billing", "orders.pay")).toBe("pt-billing__orders_ppay__cmd");
    const az = new AzureServiceBusTransport("shop", { connectionString: "Endpoint=sb://x/;SharedAccessKeyName=a;SharedAccessKey=b" });
    expect(az.eventDestination("orders.order-submitted")).toBe("orders.order-submitted");
    expect(az.commandDestination("billing", "orders.pay")).toBe("billing/orders.pay._command");
  });
});

describe("consuming", () => {
  it("receive and handler spans continue the trace and describe the delivery", async () => {
    const seen: { span: string; current: ReturnType<typeof currentMessage> }[] = [];
    const rootSpan = caller.startSpan("request");
    const headers: Record<string, string> = { ...H, "x-retry-count": "2" };
    context.with(trace.setSpan(context.active(), rootSpan), () => telemetry.inject(true, headers));
    rootSpan.end();
    const id = randomUUID();
    const r = await new ConsumerPipeline(contract(), async () => {
      seen.push({ span: trace.getActiveSpan()!.spanContext().spanId, current: currentMessage() });
    }, 5, false, () => {}, undefined, "app.orders.order-submitted").handle(body({ id, correlation: "order-42", causation: "c-0" }), headers);
    expect(r.disposition).toBe("ack");

    const process = byKind(SpanKind.CONSUMER), handle = byKind(SpanKind.INTERNAL);
    expect(process.spanContext().traceId).toBe(rootSpan.spanContext().traceId);
    expect(process.parentSpanContext?.spanId).toBe(rootSpan.spanContext().spanId);
    expect(handle.parentSpanContext?.spanId).toBe(process.spanContext().spanId);
    expect([process.name, handle.name]).toEqual(["orders.order-submitted process", "orders.order-submitted handle"]);
    expect(process.attributes).toMatchObject({
      "messaging.system": "rabbitmq", "messaging.operation.type": "process", "messaging.destination.name": "app.orders.order-submitted",
      "messaging.message.id": id, "messaging.message.conversation_id": "order-42", "polytransit.message.causation_id": "c-0",
      "polytransit.delivery.attempt": 3, "polytransit.contract.name": "orders.order-submitted", "polytransit.contract.version": "1.0",
      "polytransit.outcome": "ack",
    });
    expect(process.status.code).toBe(SpanStatusCode.UNSET);
    expect(seen[0]!.span).toBe(handle.spanContext().spanId); // the handler runs inside its own span
    expect(seen[0]!.current).toMatchObject({ messageId: id, correlationId: "order-42" });
    expect(currentMessage()).toBeUndefined(); // nothing ambient afterwards
  });

  it("a handler failure records the exception type only", async () => {
    const r = await new ConsumerPipeline(contract(), async () => { throw new TypeError(`could not charge ${SECRET}`); }).handle(body(), H);
    expect(r.disposition).toBe("retry");
    const handle = byKind(SpanKind.INTERNAL), process = byKind(SpanKind.CONSUMER);
    expect(handle.status.code).toBe(SpanStatusCode.ERROR);
    expect(handle.attributes["error.type"]).toBe("TypeError");
    expect(process.status.code).toBe(SpanStatusCode.ERROR);
    expect(process.attributes["polytransit.outcome"]).toBe("retry");
    expect(handle.events).toHaveLength(0); // no recorded exception, which would carry its message and stack
    expectNoSecret();
  });

  it("an invalid message gets a receive span and no payload leaks", async () => {
    let called = 0;
    const r = await new ConsumerPipeline(contract(), async () => void called++).handle(
      body({ payload: { orderId: SECRET, total: "nope", submittedAt: 4111111111111111 } }), H);
    expect(r.disposition).toBe("invalid");
    expect(called).toBe(0);
    const process = byKind(SpanKind.CONSUMER);
    expect(process.attributes["polytransit.outcome"]).toBe("invalid");
    expect(process.status.code).toBe(SpanStatusCode.ERROR);
    expect(mine().some((s) => s.kind === SpanKind.INTERNAL)).toBe(false);
    expectNoSecret();
  });

  it("an unreadable body still gets a receive span", async () => {
    const r = await new ConsumerPipeline(contract(), async () => {}).handle(Buffer.from("not json"), H);
    expect(r.disposition).toBe("invalid");
    expect(byKind(SpanKind.CONSUMER).name).toBe("process");
  });

  it("with tracing switched off there is no span and the header is ignored", async () => {
    let called = 0;
    const headers = { ...H, traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" };
    const r = await new ConsumerPipeline(contract(), async () => void called++, 5, false, () => {}, undefined, "", undefined, false).handle(body(), headers);
    expect(r.disposition).toBe("ack");
    expect(called).toBe(1);
    expect(exporter.getFinishedSpans()).toHaveLength(0);
  });

  it("a message scope nests and does not leak", () => {
    const a = { messageId: "a", correlationId: null, causationId: null };
    expect(currentMessage()).toBeUndefined();
    telemetry.runInMessageScope(a, () => {
      telemetry.runInMessageScope({ ...a, messageId: "b" }, () => expect(currentMessage()?.messageId).toBe("b"));
      expect(currentMessage()?.messageId).toBe("a");
    });
    expect(currentMessage()).toBeUndefined();
  });
});

describe("inject", () => {
  it("writes only the trace context headers", () => {
    const span = caller.startSpan("request");
    const headers: Record<string, string> = { keep: "me" };
    context.with(trace.setSpan(context.active(), span), () => telemetry.inject(true, headers));
    span.end();
    expect(Object.keys(headers).sort()).toEqual(["keep", "traceparent"]);
    expect(headers["traceparent"]!.split("-")[1]).toBe(span.spanContext().traceId);
  });

  it("adds nothing without an active trace, or when switched off", () => {
    const none: Record<string, string> = {};
    telemetry.inject(true, none);
    expect(none).toEqual({});
    const span = caller.startSpan("request");
    const off: Record<string, string> = {};
    context.with(trace.setSpan(context.active(), span), () => telemetry.inject(false, off));
    span.end();
    expect(off).toEqual({});
  });
});

// -- live: needs the Compose stack -----------------------------------------------------------------------------------------
const amqpUrl = process.env.POLYTRANSIT_AMQP_URL;
const registryUrl = process.env.POLYTRANSIT_REGISTRY_URL;
const SCHEMA = { $schema: "https://json-schema.org/draft/2020-12/schema", type: "object", additionalProperties: false, required: ["id"], properties: { id: { type: "string", format: "uuid" } } };
const A = "tests.trace-a", B = "tests.trace-b";

describe.skipIf(!(amqpUrl && registryUrl))("live", () => {
  const register = async (name: string) => {
    const r = await fetch(`${registryUrl}/contracts`, {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ name, version: "1.0", schemaType: "json-schema", schemaVersion: "2020-12", schema: SCHEMA }),
    });
    expect([200, 201]).toContain(r.status);
  };
  const collect = async (ch: amqp.Channel, exchange: string) => {
    await ch.assertExchange(exchange, "fanout", { durable: true });
    const { queue } = await ch.assertQueue("", { exclusive: true });
    await ch.bindQueue(queue, exchange, "");
    const got: amqp.ConsumeMessage[] = [];
    await ch.consume(queue, (m) => { if (m) { got.push(m); ch.ack(m); } });
    return got;
  };
  const until = async (f: () => boolean, ms = 15_000) => {
    for (const end = Date.now() + ms; Date.now() < end; await new Promise((r) => setTimeout(r, 50))) if (f()) return true;
    return false;
  };

  it("a workflow is one trace and carries correlation and causation", async () => {
    await register(A); await register(B);
    const conn = await amqp.connect(amqpUrl!);
    const ch = await conn.createChannel();
    const inbound = await collect(ch, `message.${A}`), outbound = await collect(ch, `message.${B}`);
    const app = new Messaging({ applicationName: "ts-trace-" + randomUUID().slice(0, 6), registryUrl: registryUrl!, amqpUrl: amqpUrl! });
    app.publishes(`${B}:1.0`);
    let current: ReturnType<typeof currentMessage>;
    app.consumes(`${A}:1.0`, async () => {
      current = currentMessage();
      await app.publish(B, { id: randomUUID() }); // no ids passed: they come from the message being handled
    });
    const producer = new Messaging({ applicationName: "ts-trace-p-" + randomUUID().slice(0, 6), registryUrl: registryUrl!, amqpUrl: amqpUrl! });
    producer.publishes(`${A}:1.0`);
    try {
      await app.start(); await producer.start();
      const rootSpan = caller.startSpan("request");
      const firstId = await context.with(trace.setSpan(context.active(), rootSpan), () => producer.publish(A, { id: randomUUID() }, { correlationId: "order-42" }));
      rootSpan.end();
      expect(await until(() => inbound.length > 0 && outbound.length > 0)).toBe(true);

      const traceId = rootSpan.spanContext().traceId;
      expect(String(inbound[0]!.properties.headers?.["traceparent"]).split("-")[1]).toBe(traceId);
      expect(String(outbound[0]!.properties.headers?.["traceparent"]).split("-")[1]).toBe(traceId);
      const envelope = JSON.parse(outbound[0]!.content.toString());
      expect(envelope).toMatchObject({ correlationId: "order-42", causationId: firstId });
      expect(outbound[0]!.properties.headers).toMatchObject({ "x-correlation-id": "order-42", "x-causation-id": firstId });
      expect(current!).toMatchObject({ correlationId: "order-42" });
      expect(envelope.correlationId).not.toBe(traceId); // the trace id is never the correlation id

      expect(await until(() => mine().filter((s) => s.name === `${A} handle`).length === 1)).toBe(true);
      expect(new Set(mine().map((s) => s.spanContext().traceId))).toEqual(new Set([traceId]));
      expect(mine().map((s) => s.name).sort()).toEqual([`${A} handle`, `${A} process`, `${A} publish`, `${B} publish`]);
      const handle = mine().find((s) => s.name === `${A} handle`)!, publishB = mine().find((s) => s.name === `${B} publish`)!;
      expect(publishB.parentSpanContext?.spanId).toBe(handle.spanContext().spanId);
    } finally {
      await producer.stop(); await app.stop(); await conn.close();
    }
  });

  it("publishing with tracing off adds exactly the protocol headers", async () => {
    await register(A);
    const conn = await amqp.connect(amqpUrl!);
    const ch = await conn.createChannel();
    const got = await collect(ch, `message.${A}`);
    const producer = new Messaging({ applicationName: "ts-trace-off-" + randomUUID().slice(0, 6), registryUrl: registryUrl!, amqpUrl: amqpUrl!, tracing: false });
    producer.publishes(`${A}:1.0`);
    try {
      await producer.start();
      const span = caller.startSpan("request");
      await context.with(trace.setSpan(context.active(), span), () => producer.publish(A, { id: randomUUID() }));
      span.end();
      expect(await until(() => got.length > 0)).toBe(true);
      expect(Object.keys(got[0]!.properties.headers!).sort()).toEqual(
        ["x-contract-version", "x-message-id", "x-message-type", "x-messaging-protocol-version", "x-source"]);
      expect(JSON.parse(got[0]!.content.toString()).correlationId).toBeNull();
    } finally {
      await producer.stop(); await conn.close();
    }
  });
});
