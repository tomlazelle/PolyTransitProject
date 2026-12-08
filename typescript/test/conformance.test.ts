// Runs the language-neutral suite in /conformance against this SDK.
import { readdirSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { ConsumerPipeline, ContractIdentity, SchemaValidator } from "../src/index.js";

const root = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const conformance = join(root, "conformance");
const json = (p: string) => JSON.parse(readFileSync(p, "utf8"));
const files = (dir: string) => readdirSync(join(conformance, dir)).filter((f) => f.endsWith(".json")).sort();

const contract = (schemaPath: string, identity: string) => ({
  identity: ContractIdentity.parse(identity),
  hash: "sha256:x",
  validator: new SchemaValidator(json(join(root, schemaPath))),
});

describe("conformance: inbound", () => {
  it("suite is not empty", () => expect(files("inbound").length).toBeGreaterThanOrEqual(30));

  it.each(files("inbound"))("%s", async (file) => {
    const c = json(join(conformance, "inbound", file));
    const body = "bodyText" in c ? c.bodyText : JSON.stringify(c.body);
    let called = 0;
    const pipeline = new ConsumerPipeline(
      contract("contracts/orders/order-submitted/1.0.json", "orders.order-submitted:1.0"),
      async () => {
        called++;
        if (c.handler === "throws") throw new Error("boom");
      },
      c.maxAttempts,
    );
    const result = await pipeline.handle(Buffer.from(body, "utf8"), c.headers);
    expect(result.disposition, `${file}: ${result.reason}`).toBe(c.expect.disposition);
    expect(called > 0).toBe(c.expect.handlerCalled);
    if (c.expect.errorPath) expect(result.errors.some((e) => e.path.includes(c.expect.errorPath))).toBe(true);
  });
});

describe("conformance: payloads", () => {
  it.each(files("payloads"))("%s", (file) => {
    const doc = json(join(conformance, "payloads", file));
    const validator = new SchemaValidator(json(join(root, doc.schema)));
    for (const c of doc.cases) expect(validator.validate(c.payload).length === 0, c.name).toBe(c.valid);
  });
});
