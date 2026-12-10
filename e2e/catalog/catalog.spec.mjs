// PT-403: the contract catalog in a real browser. Registers its own contracts (unique names) in the registry it runs against.
import { expect, test } from "@playwright/test";

const run = Math.random().toString(36).slice(2, 8);
const NAME = `e2e.catalog-${run}`;
const XSS = `e2e.catalog-xss-${run}`;
const schema = (extra = {}, required = ["id"]) => ({
  $schema: "https://json-schema.org/draft/2020-12/schema", type: "object", required,
  properties: { id: { type: "string", format: "uuid", description: "the identifier" }, ...extra },
});

async function register(request, name, version, body) {
  const response = await request.post("/contracts", { data: { name, version, schemaType: "json-schema", schemaVersion: "2020-12", schema: body } });
  expect([200, 201]).toContain(response.status());
}

test.beforeAll(async ({ request }) => {
  await register(request, NAME, "1.0", schema({ note: { type: "string" } }));
  await register(request, NAME, "1.1", schema({ total: { type: "number", minimum: 0 } }, ["id", "total"]));
  await register(request, XSS, "1.0", schema({ evil: { type: "string", description: "<img src=x onerror=\"window.__pwned=1\">" } }));
});

test.beforeEach(async ({ page }) => {
  page.on("pageerror", (error) => { throw error; });
  page.on("console", (message) => { if (message.type() === "error") throw new Error("console error: " + message.text()); });   // includes CSP violations
});

test("the page loads with the token form hidden and lists contracts", async ({ page }) => {
  await page.goto("/catalog/");
  await expect(page.locator("#tokenForm")).toBeHidden();
  await expect(page.locator("#list")).toContainText(NAME);
  await expect(page.locator("#list")).toContainText("orders.order-submitted");
  await page.getByRole("button", { name: "Token" }).click();
  await expect(page.locator("#tokenForm")).toBeVisible();
});

test("search finds contracts by name, and by schema text only when asked to", async ({ page }) => {
  await page.goto("/catalog/");
  await page.locator("#q").fill(NAME);
  await expect(page.locator("#list .group")).toHaveCount(1);
  await page.locator("#q").fill("submittedAt");              // a field of orders.order-submitted
  await expect(page.locator("#list")).toContainText("orders.order-submitted");
  await expect(page.locator("#list")).not.toContainText("coffee.drink-ready");
  await page.locator("#inSchema").uncheck();
  await expect(page.locator("#list")).toContainText("No contract matches");
  await page.locator("#inSchema").check();
  await page.locator("#q").fill("zzz-nothing");
  await expect(page.locator("#list")).toContainText("No contract matches");
});

test("fields, schema and a verified example of the selected version, with copy", async ({ page, context }) => {
  await context.grantPermissions(["clipboard-read", "clipboard-write"]);
  await page.goto(`/catalog/#/${NAME}/1.1`);
  await expect(page.locator("h2")).toHaveText(`${NAME}:1.1`);
  await expect(page.locator("table")).toContainText("total");
  await expect(page.locator("table")).toContainText("string (uuid)");
  await expect(page.locator("table")).toContainText("minimum 0");

  await page.getByRole("button", { name: "Schema" }).click();
  await expect(page.locator("pre")).toContainText('"required"');

  await page.getByRole("button", { name: "Example" }).click();
  await expect(page.getByText("validates against the schema")).toBeVisible();
  await expect(page.locator("pre")).toContainText("3fa85f64-5717-4562-b3fc-2c963f66afa6");
  await page.getByRole("button", { name: "Copy example" }).click();
  const copied = JSON.parse(await page.evaluate(() => navigator.clipboard.readText()));
  expect(copied.total).toBe(0);
  expect(typeof copied.id).toBe("string");
});

test("changes show what differs from the previous version and the compatibility output", async ({ page }) => {
  await page.goto(`/catalog/#/${NAME}/1.1`);
  await page.getByRole("button", { name: "Changes" }).click();
  await expect(page.locator(".change").first()).toContainText("1.0 → 1.1");
  await expect(page.locator(".change").first()).toContainText("Fields added: total");
  await expect(page.locator(".change").first()).toContainText("Fields removed: note");
  await expect(page.locator(".change").first()).toContainText("backward: incompatible");
  await expect(page.locator(".change").first()).toContainText("required-added");
  await expect(page.locator(".change").last()).toContainText("first version");
});

test("version links navigate and the address is shareable", async ({ page }) => {
  await page.goto(`/catalog/#/${NAME}`);
  await expect(page.locator("h2")).toHaveText(`${NAME}:1.1`);   // latest when no version is given
  await page.locator("#list .group", { hasText: NAME }).getByRole("link", { name: "1.0" }).click();
  await expect(page.locator("h2")).toHaveText(`${NAME}:1.0`);
  expect(page.url()).toContain(encodeURIComponent(NAME) + "/1.0");
  expect(page.url()).not.toMatch(/token|bearer/i);
});

test("contract text is shown as text: markup in a description never runs", async ({ page }) => {
  await page.goto(`/catalog/#/${XSS}/1.0`);
  await expect(page.locator("table")).toContainText("<img src=x onerror=");
  expect(await page.locator("table img").count()).toBe(0);
  expect(await page.evaluate(() => window.__pwned)).toBeUndefined();
  await page.getByRole("button", { name: "Schema" }).click();
  expect(await page.locator("pre img").count()).toBe(0);
  expect(await page.evaluate(() => window.__pwned)).toBeUndefined();
});

test("an unknown contract says so", async ({ page }) => {
  await page.goto("/catalog/#/nobody.nothing/1.0");
  await expect(page.locator("#detail")).toContainText("No contract named nobody.nothing");
});
