import { describe, expect, it } from "vitest";
import {
  EndpointNotFoundError, InMemoryTransport, Messaging, PublishOutcomeUnknownError, PublishRejectedError, RabbitMqTransport, TransportCapabilities,
  TransportUnavailableError, UnroutableMessageError, UnsupportedTransportCapabilityError, classifyPublishOutcome,
} from "../src/index.js";

describe("the pluggable transport abstraction (PT-926)", () => {
  it("classifies publish outcomes the same way for every provider", () => {
    expect(classifyPublishOutcome(undefined)).toBe("accepted");
    expect(classifyPublishOutcome(new TransportUnavailableError("x"))).toBe("not-sent");
    expect(classifyPublishOutcome(new PublishOutcomeUnknownError("x"))).toBe("unknown");   // a subclass of unavailable: not "not-sent"
    expect(classifyPublishOutcome(new PublishRejectedError("x"))).toBe("rejected");
    expect(classifyPublishOutcome(new UnroutableMessageError("x"))).toBe("unroutable");
    expect(classifyPublishOutcome(new EndpointNotFoundError("e", "x"))).toBe("unroutable");
    expect(() => classifyPublishOutcome(new TypeError("a bug is not an outcome"))).toThrow(TypeError);
  });

  it("takes amqpUrl or transport, not both", () => {
    expect(() => new Messaging({ applicationName: "app", amqpUrl: "amqp://x", transport: new InMemoryTransport() })).toThrow(/not both/);
    expect(() => new Messaging({ applicationName: "app" })).toThrow(/transport is required/);
  });

  it("builds the RabbitMQ adapter from amqpUrl and declares its capabilities", () => {
    const m = new Messaging({ applicationName: "app", amqpUrl: "amqp://x" });
    expect(m.messageTransport).toBeInstanceOf(RabbitMqTransport);
    for (const c of [TransportCapabilities.Events, TransportCapabilities.Commands, TransportCapabilities.RequestReply, TransportCapabilities.Notifications])
      expect(m.messageTransport.capabilities & c).toBe(c);
  });

  it("refuses an unsupported capability when declared, not at runtime", () => {
    const m = new Messaging({ applicationName: "app", transport: new InMemoryTransport() });
    expect(() => m.requests("a.ask:1.0", "a.answer:1.0", { validate: false })).toThrow(UnsupportedTransportCapabilityError);
    try {
      m.requests("a.ask:1.0", "a.answer:1.0", { validate: false });
    } catch (e) {
      expect((e as UnsupportedTransportCapabilityError).provider).toBe("memory");
      expect((e as UnsupportedTransportCapabilityError).capability).toBe(TransportCapabilities.RequestReply);
    }
  });

  it("rejects RabbitMQ options combined with a custom transport, and a mismatched application name", () => {
    expect(() => new Messaging({ applicationName: "app", transport: new InMemoryTransport("app"), failOnUnroutable: true })).toThrow(/RabbitMQ adapter/);
    expect(() => new Messaging({ applicationName: "orders", transport: new InMemoryTransport("billing") })).toThrow(/serves application/);
  });

  it("round-trips an event through a custom transport, keeping the message id", async () => {
    const transport = new InMemoryTransport("app");
    const m = new Messaging({ applicationName: "app", transport });
    const got: unknown[] = [];
    m.publishes("scratch.note:1.0", { validate: false });
    m.consumes("scratch.note:1.0", (ctx) => { got.push(ctx.payload); }, { validate: false });
    await m.start();
    try {
      const id = await m.publish("scratch.note", { text: "hi" });
      expect(got).toEqual([{ text: "hi" }]);
      expect(transport.published[0]!.headers["x-message-id"]).toBe(id);
    } finally {
      await m.stop();
    }
  });

  it("reports a command to an unknown endpoint and an event nobody consumes as unroutable", async () => {
    const m = new Messaging({ applicationName: "app", transport: new InMemoryTransport("app") });
    m.sends("scratch.do:1.0", { validate: false });
    m.publishes("scratch.note:1.0", { validate: false });
    await m.start();
    try {
      await expect(m.send("scratch.do", "nobody", { x: 1 })).rejects.toBeInstanceOf(EndpointNotFoundError);
      await expect(m.publish("scratch.note", { x: 1 })).rejects.toBeInstanceOf(UnroutableMessageError);
    } finally {
      await m.stop();
    }
  });

  it("is not sent before start", async () => {
    const m = new Messaging({ applicationName: "app", transport: new InMemoryTransport() });
    m.publishes("scratch.note:1.0", { validate: false });
    await expect(m.publish("scratch.note", { x: 1 })).rejects.toBeInstanceOf(TransportUnavailableError);
  });

  it("refuses notification features on a transport without them, and an unnamed in-memory transport serves any application", () => {
    const m = new Messaging({ applicationName: "orders", transport: new InMemoryTransport() });
    expect(() => m.onContractPublished(() => {})).toThrow(UnsupportedTransportCapabilityError);
    expect(() => new Messaging({ applicationName: "orders", transport: new InMemoryTransport(), refreshOnNotification: true })).toThrow(UnsupportedTransportCapabilityError);
  });
});
