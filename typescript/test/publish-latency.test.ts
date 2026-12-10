// PT-402: amqplib leaves Nagle's algorithm on, so with the broker's delayed ACK a confirmed publish of a few KB waits ~40 ms
// (the benchmark harness measured 43 ms against 0.2 ms). The SDK connects with noDelay; this guards it. Needs the Compose stack.
import { randomUUID } from "node:crypto";
import { beforeAll, describe, expect, it } from "vitest";
import { Messaging } from "../src/index.js";

const AMQP = process.env["POLYTRANSIT_AMQP_URL"];
const REGISTRY = process.env["POLYTRANSIT_REGISTRY_URL"];
const CONTRACT = "tests.publish-latency";
const SCHEMA = {
  $schema: "https://json-schema.org/draft/2020-12/schema", type: "object", additionalProperties: false,
  required: ["body"], properties: { body: { type: "string" } },
};

describe.skipIf(!(AMQP && REGISTRY))("publish latency (real RabbitMQ)", () => {
  beforeAll(async () => {
    const r = await fetch(`${REGISTRY}/contracts`, {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: CONTRACT, version: "1.0", schemaType: "json-schema", schemaVersion: "2020-12", schema: SCHEMA }),
    });
    expect([200, 201]).toContain(r.status);
  });

  it("does not wait for a delayed ACK when a larger message is published and confirmed one after another", async () => {
    const m = new Messaging({ applicationName: "pt402-" + randomUUID().slice(0, 6), registryUrl: REGISTRY!, amqpUrl: AMQP! });
    m.publishes(`${CONTRACT}:1.0`);
    await m.start();
    try {
      const body = "x".repeat(16_384);
      await m.publish(CONTRACT, { body });   // warm-up: first use of the channel and the schema
      const started = performance.now();
      for (let i = 0; i < 40; i++) await m.publish(CONTRACT, { body });
      const perPublishMs = (performance.now() - started) / 40;
      // ~1.5 ms with TCP_NODELAY, ~45 ms without: the threshold sits far from both.
      expect(perPublishMs).toBeLessThan(15);
    } finally {
      await m.stop();
    }
  }, 30_000);
});
