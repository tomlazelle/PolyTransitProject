#!/usr/bin/env node
import { parseArgs } from "node:util";
import { AdminError, inspect, replay } from "./admin.js";

const usage = `polytransit-admin [--amqp-url URL] inspect <queue> [--limit N] [--show-payload]
polytransit-admin [--amqp-url URL] replay <queue> [--id ID]... [--limit N] [--dry-run]
Broker URL defaults to $POLYTRANSIT_AMQP_URL. <queue> must end in ._error or ._invalid.`;

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    "amqp-url": { type: "string" }, limit: { type: "string" }, id: { type: "string", multiple: true },
    "dry-run": { type: "boolean" }, "show-payload": { type: "boolean" },
  },
});
const [command, queue] = positionals;
const url = values["amqp-url"] ?? process.env["POLYTRANSIT_AMQP_URL"];
if (!url || !queue || (command !== "inspect" && command !== "replay")) {
  console.error(usage);
  process.exit(2);
}
try {
  const limit = values.limit === undefined ? undefined : Number(values.limit);
  if (command === "inspect") {
    console.log(JSON.stringify(await inspect(url, queue, { limit, showPayload: values["show-payload"] }), null, 2));
  } else {
    // Ctrl+C stops between messages: the current transfer settles (publish confirmed, then ack) before the run ends.
    const abort = new AbortController();
    process.once("SIGINT", () => abort.abort());
    const r = await replay(url, queue, { ids: values.id, limit, dryRun: values["dry-run"], signal: abort.signal });
    console.log(JSON.stringify(r, null, 2));
    process.exitCode = r.failed || r.incomplete ? 1 : 0;
  }
} catch (ex) {
  console.error(`error: ${(ex as Error).message}`);
  process.exitCode = ex instanceof AdminError ? 2 : 1;
}
