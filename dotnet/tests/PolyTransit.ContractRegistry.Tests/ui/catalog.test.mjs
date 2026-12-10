// Tests of the catalog UI script (PT-403) with node's built-in runner: `node --test dotnet/tests/PolyTransit.ContractRegistry.Tests/ui`.
// The pure functions are tested directly; the page code runs against a minimal fake DOM and a fake fetch, so nothing needs a browser.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import test from "node:test";
import vm from "node:vm";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const file = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "..", "src", "PolyTransit.ContractRegistry.Api", "Catalog", "ui", "catalog.js");
const source = readFileSync(file, "utf8");
const core = createRequire(import.meta.url)(file);

const contract = (name, version, schema = { type: "object" }) => ({ name, version, schemaType: "json-schema", schemaVersion: "2020-12", schema, hash: "sha256:" + name + version });

test("versions beyond 2^53 and malformed references do not break anything", () => {
  assert.ok(core.compareVersions("9007199254740993.0", "9007199254740992.0") > 0);
  assert.doesNotThrow(() => core.fieldRows({ properties: { a: { $ref: "#/$defs/100%" } } }));
});

test("versions sort numerically, not as text", () => {
  assert.ok(core.compareVersions("1.2", "1.10") < 0);
  assert.ok(core.compareVersions("2", "1.99") > 0);
  assert.equal(core.compareVersions("1.0", "1"), 0);
});

test("contracts are grouped by name, names sorted, versions oldest first", () => {
  const groups = core.groupContracts([contract("b.x", "1.0"), contract("a.y", "1.10"), contract("a.y", "1.2")]);
  assert.deepEqual(groups.map((g) => g.name), ["a.y", "b.x"]);
  assert.deepEqual(groups[0].versions.map((c) => c.version), ["1.2", "1.10"]);
});

test("search matches names and versions, and schema text only when asked", () => {
  const c = contract("orders.order-submitted", "1.0", { properties: { orderId: {} } });
  assert.ok(core.matches(c, "", false));
  assert.ok(core.matches(c, "ORDER submitted", false));        // case-insensitive, every term
  assert.ok(core.matches(c, "1.0", false));
  assert.ok(!core.matches(c, "orderid", false));
  assert.ok(core.matches(c, "orderid", true));
  assert.ok(!core.matches(c, "orders refund", true));
});

test("filtering drops versions that do not match and groups left empty", () => {
  const groups = core.groupContracts([contract("a.x", "1.0"), contract("a.x", "2.0"), contract("b.y", "1.0")]);
  const filtered = core.filterGroups(groups, "2.0", false);
  assert.deepEqual(filtered.map((g) => [g.name, g.versions.map((c) => c.version)]), [["a.x", ["2.0"]]]);
});

test("the field table follows nested objects and array items and marks required fields", () => {
  const rows = core.fieldRows({
    required: ["id"],
    properties: {
      id: { type: "string", format: "uuid" },
      total: { type: "number", minimum: 0, description: "in cents" },
      kind: { enum: ["a", "b"] },
      lines: { type: "array", items: { type: "object", required: ["sku"], properties: { sku: { type: "string" } } } },
      address: { type: "object", properties: { zip: { type: "string" } } },
    },
  });
  const byPath = Object.fromEntries(rows.map((r) => [r.path, r]));
  assert.deepEqual(Object.keys(byPath), ["id", "total", "kind", "lines", "lines[].sku", "address", "address.zip"]);
  assert.equal(byPath.id.type, "string (uuid)");
  assert.equal(byPath.id.required, true);
  assert.equal(byPath.total.required, false);
  assert.match(byPath.total.note, /in cents/);
  assert.match(byPath.total.note, /minimum 0/);
  assert.match(byPath.kind.note, /"a", "b"/);
  assert.equal(byPath["lines[].sku"].required, true);
});

test("the field table follows $ref and allOf, and survives a reference cycle", () => {
  const schema = {
    $defs: {
      money: { type: "number", minimum: 1, description: "in cents" },
      base: { type: "object", required: ["id"], properties: { id: { type: "string" } } },
      node: { type: "object", properties: { next: { $ref: "#/$defs/node" }, value: { type: "string" } } },
    },
    allOf: [{ $ref: "#/$defs/base" }, { type: "object", required: ["price"], properties: { price: { $ref: "#/$defs/money" } } }],
    properties: { tree: { $ref: "#/$defs/node" } },
  };
  const byPath = Object.fromEntries(core.fieldRows(schema).map((r) => [r.path, r]));
  assert.ok(byPath.id && byPath.price && byPath.tree);
  assert.equal(byPath.id.required, true);
  assert.equal(byPath.price.required, true);
  assert.equal(byPath.price.type, "number");
  assert.match(byPath.price.note, /minimum 1/);
  assert.match(byPath.price.note, /in cents/);
  assert.ok(byPath["tree.value"]);   // the cycle stops instead of looping
  assert.ok(core.fieldRows({ $ref: "https://example.com/x.json" }).length === 0);   // remote references are not followed
});

test("a malformed address is no selection, not an error", () => {
  assert.deepEqual(core.routeFromHash("#/orders.x%/1.0"), { name: null, version: null });
  assert.deepEqual(core.routeFromHash("#/%E0%A4%A"), { name: null, version: null });
});

test("routes round-trip through the address hash", () => {
  assert.deepEqual(core.routeFromHash(core.hashFor("orders.order-submitted", "1.0")), { name: "orders.order-submitted", version: "1.0" });
  assert.deepEqual(core.routeFromHash(""), { name: null, version: null });
  assert.deepEqual(core.routeFromHash("#/a.b"), { name: "a.b", version: null });
});

test("error text for the API's answers never contains request data", () => {
  assert.match(core.problemText(401, null), /token/i);
  assert.equal(core.problemText(403, { detail: "The token may not read x." }), "The token may not read x.");
  assert.equal(core.problemText(404, { title: "Not Found" }), "Not Found");
  assert.match(core.problemText(500, null), /500/);
});

// ---- the page, against a fake DOM ----------------------------------------------------------------------------------------------------

class FakeNode {
  constructor(tag) { this.tag = tag; this.children = []; this.attrs = {}; this.listeners = {}; this._text = ""; this.hidden = false; this.value = ""; this.checked = true; this.className = ""; }
  set textContent(v) { this._text = String(v); this.children = []; }
  get textContent() { return this._text + this.children.map((c) => (typeof c === "string" ? c : c.textContent)).join(""); }
  append(...nodes) { this.children.push(...nodes); }
  replaceChildren(...nodes) { this.children = nodes; this._text = ""; }
  setAttribute(k, v) { this.attrs[k] = v; }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  focus() {}
  find(pred, out = []) { if (pred(this)) out.push(this); for (const c of this.children) if (c instanceof FakeNode) c.find(pred, out); return out; }
}

function page(responses, hash = "") {
  const ids = {};
  for (const id of ["q", "inSchema", "authState", "authButton", "tokenForm", "token", "tokenClear", "list", "detail"]) ids[id] = new FakeNode(id === "tokenForm" ? "form" : "div");
  ids.tokenForm.hidden = true;
  const requests = [];
  const sandbox = {
    document: { getElementById: (id) => ids[id], createElement: (tag) => new FakeNode(tag) },
    location: { hash },
    window: { addEventListener() {} },
    navigator: { clipboard: { writeText: async () => {} } },
    setTimeout: () => 0,
    fetch: async (path, options) => {
      requests.push({ path, headers: options.headers });
      assert.ok(path.startsWith("../"), "API calls are relative to the page, so a path prefix keeps working");
      const hit = responses[path.slice(2)];
      if (!hit) return { ok: false, status: 404, json: async () => ({ title: "Not Found" }) };
      return { ok: (hit.status ?? 200) < 400, status: hit.status ?? 200, json: async () => hit.body };
    },
    console,
  };
  sandbox.globalThis = sandbox;
  vm.runInNewContext(source, sandbox, { filename: "catalog.js" });
  return { ids, requests, sandbox };
}

const settle = () => new Promise((r) => setTimeout(r, 20));
const links = (list) => list.find((n) => n.tag === "a").map((a) => a.textContent);

const tab = (ids, label) => ids.detail.find((n) => n.tag === "button" && n.textContent === label)[0];

test("the page lists the contracts it may read and shows the selected one with its fields", async () => {
  const responses = { "/contracts": { body: [contract("orders.a", "1.0", { required: ["id"], properties: { id: { type: "string", format: "uuid" } } }), contract("orders.b", "1.0")] } };
  const { ids } = page(responses, "#/orders.a/1.0");
  await settle();
  assert.deepEqual(links(ids.list), ["1.0", "1.0"]);
  assert.match(ids.detail.textContent, /orders\.a:1\.0/);
  assert.match(ids.detail.textContent, /string \(uuid\)/);
  assert.match(ids.detail.textContent, /required/);
});

test("the example tab shows the sample and whether it was verified; the schema tab shows the schema", async () => {
  const schema = { type: "object", properties: { id: { type: "string" } } };
  const responses = {
    "/contracts": { body: [contract("orders.a", "1.0", schema)] },
    "/contracts/orders.a/1.0/example": { body: { example: { id: "abc" }, source: "generated", verified: true } },
  };
  const { ids, requests } = page(responses, "#/orders.a/1.0");
  await settle();
  tab(ids, "Example").listeners.click[0]();
  await settle();
  assert.ok(requests.some((r) => r.path === "../contracts/orders.a/1.0/example"));
  assert.match(ids.detail.textContent, /"id": "abc"/);
  assert.match(ids.detail.textContent, /validates against the schema/);
  tab(ids, "Schema").listeners.click[0]();
  await settle();
  assert.match(ids.detail.textContent, /"type": "object"/);
});

test("the changes tab shows what changed and the compatibility verdict in both directions", async () => {
  const responses = {
    "/contracts": { body: [contract("orders.a", "1.0"), contract("orders.a", "1.1")] },
    "/contracts/orders.a/changes": { body: { name: "orders.a", versions: [
      { version: "1.0", hash: "h0", previous: null, summary: null, compatibility: null },
      { version: "1.1", hash: "h1", previous: "1.0",
        summary: { propertiesAdded: ["total"], propertiesRemoved: [], requiredAdded: ["total"], requiredRemoved: [] },
        compatibility: { mode: "full", against: "1.0", verdict: "incompatible", findings: [{ direction: "backward", path: "/required", code: "required-added", verdict: "incompatible", message: "total is now required" }] } },
    ] } },
  };
  const { ids } = page(responses, "#/orders.a/1.1");
  await settle();
  tab(ids, "Changes").listeners.click[0]();
  await settle();
  const text = ids.detail.textContent;
  assert.match(text, /1\.0 → 1\.1/);
  assert.match(text, /Fields added: total/);
  assert.match(text, /backward: incompatible/);
  assert.match(text, /forward: compatible/);
  assert.match(text, /required-added/);
  assert.match(text, /first version/);
});

test("a 401 shows the token form, and the token is sent only as a header and then cleared from the field", async () => {
  const responses = { "/contracts": { status: 401, body: null } };
  const { ids, requests } = page(responses);
  await settle();
  assert.equal(ids.tokenForm.hidden, false);
  assert.match(ids.list.textContent, /bearer token/i);
  assert.equal(requests[0].headers.Authorization, undefined);

  responses["/contracts"] = { body: [contract("orders.a", "1.0")] };
  ids.token.value = "  secret-token  ";
  ids.tokenForm.listeners.submit[0]({ preventDefault() {} });
  await settle();
  assert.equal(requests.at(-1).headers.Authorization, "Bearer secret-token");
  assert.equal(ids.token.value, "");                                          // never kept in the field
  assert.ok(!ids.list.textContent.includes("secret-token"));
  assert.ok(!ids.authState.textContent.includes("secret-token"));
  assert.equal(ids.tokenForm.hidden, true);

  ids.tokenClear.listeners.click[0]();
  await settle();
  assert.equal(requests.at(-1).headers.Authorization, undefined);
});

test("forgetting the token also forgets what it fetched", async () => {
  const responses = { "/contracts": { body: [contract("orders.secret", "1.0", { properties: { classified: { type: "string" } } })] } };
  const { ids } = page(responses, "#/orders.secret/1.0");
  await settle();
  assert.match(ids.detail.textContent, /classified/);
  responses["/contracts"] = { status: 401, body: null };
  ids.tokenClear.listeners.click[0]();
  await settle();
  assert.ok(!ids.detail.textContent.includes("classified"));
  assert.ok(!ids.list.textContent.includes("orders.secret"));
  ids.q.value = "secret";                       // typing afterwards must not bring the old list back
  ids.q.listeners.input[0]();
  assert.ok(!ids.list.textContent.includes("orders.secret"));
});

test("a 403 is shown as text, not as markup", async () => {
  const { ids } = page({ "/contracts": { status: 403, body: { detail: "<img src=x onerror=alert(1)> may not read" } } });
  await settle();
  const text = ids.list.textContent;
  assert.ok(text.includes("<img src=x onerror=alert(1)>"));                  // shown literally
  assert.equal(ids.list.find((n) => n.tag === "img").length, 0);             // and never became an element
});

test("search narrows the list as the user types", async () => {
  const { ids } = page({ "/contracts": { body: [contract("orders.a", "1.0"), contract("payments.b", "1.0")] } });
  await settle();
  assert.equal(links(ids.list).length, 2);
  ids.q.value = "payments";
  ids.q.listeners.input[0]();
  assert.equal(links(ids.list).length, 1);
  assert.match(ids.list.textContent, /payments\.b/);
  ids.q.value = "nothing-like-this";
  ids.q.listeners.input[0]();
  assert.match(ids.list.textContent, /No contract matches/);
});
