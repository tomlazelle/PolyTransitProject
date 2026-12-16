// Cross-SDK outbox interop CLI (TypeScript). Test tooling only: nothing here is part of the package.
// Needs `npm ci && node node_modules/typescript/bin/tsc -p tsconfig.build.json` (or `npm run build`) in typescript/ first.
//   node interop/outbox/typescript/cli.mjs write --scope S --contract C --text T   prints `WROTE <message-id>`
//   node interop/outbox/typescript/cli.mjs dispatch --scope S                      prints `READY`, dispatches until SIGTERM/SIGINT
// Environment: POLYTRANSIT_POSTGRES_URL, POLYTRANSIT_TRANSPORT (rabbitmq | azure | aws), POLYTRANSIT_AMQP_URL,
// POLYTRANSIT_ASB_CONNECTION_STRING, AWS_REGION (+ default credential chain), POLYTRANSIT_AWS_NAME_PREFIX (default ptsmoke-),
// POLYTRANSIT_AWS_ENDPOINT_URL or AWS_ENDPOINT_URL (LocalStack). Logs go to stderr; stdout carries only the protocol lines.
import { createRequire } from "node:module";
import { parseArgs } from "node:util";

const dist = (name) => import(new URL(`../../../typescript/dist/${name}.js`, import.meta.url).href);
const core = await dist("index");
const { ContractIdentity, Messaging, OutboxDispatcher, PostgresOutboxStore, PostgresOutboxWriter, RabbitMqTransport, SchemaValidator, TransportProvisioningMode } = core;

const APP = "interop-ts";
const log = (m) => console.error(m);
const logger = { info: log, warn: log, error: log };
const need = (name) => {
  const v = process.env[name];
  if (!v) { console.error(`${name} is required`); process.exit(2); }
  return v;
};

const { positionals, values } = parseArgs({ allowPositionals: true, options: { scope: { type: "string" }, contract: { type: "string" }, text: { type: "string" } } });
const command = positionals[0];
const postgresUrl = need("POLYTRANSIT_POSTGRES_URL");

async function write() {
  const { scope, contract, text } = values;
  if (!scope || !contract || text === undefined) { console.error("write needs --scope, --contract and --text"); process.exit(2); }
  // The lowest-level path: a message prepared by Messaging (headers and envelope exactly as publish() builds them), no registry; the schema is permissive.
  const messaging = new Messaging({ applicationName: APP, registryUrl: "http://unused", amqpUrl: "amqp://unused" });
  const identity = ContractIdentity.parse(`${contract}:1.0`);
  messaging.publishes(`${contract}:1.0`);
  messaging.store.add({ identity, hash: "sha256:interop", validator: new SchemaValidator({ $schema: "https://json-schema.org/draft/2020-12/schema", type: "object" }) });
  const message = messaging.prepareEvent(contract, { text, writer: "typescript" });

  const store = new PostgresOutboxStore(scope, postgresUrl, logger);
  try { await store.createSchema(); } finally { await store.close?.(); }

  const pg = createRequire(new URL("../../../typescript/package.json", import.meta.url))("pg");
  const client = new pg.Client({ connectionString: postgresUrl });
  await client.connect();
  try {
    await client.query("BEGIN");
    await new PostgresOutboxWriter(scope).enqueue(client, message);
    await client.query("COMMIT");
  } catch (e) {
    await client.query("ROLLBACK").catch(() => {});
    throw e;
  } finally {
    await client.end();
  }
  console.log(`WROTE ${message.headers["x-message-id"]}`);
}

async function transportFromEnvironment() {
  const kind = (process.env.POLYTRANSIT_TRANSPORT ?? "rabbitmq").toLowerCase();
  const name = `${APP}-dispatch`;
  if (kind === "rabbitmq") return new RabbitMqTransport({ applicationName: name, amqpUrl: process.env.POLYTRANSIT_AMQP_URL ?? "amqp://guest:guest@localhost:5672/" });
  if (kind === "azure") {
    const { AzureServiceBusTransport } = await dist("azure-servicebus");
    return new AzureServiceBusTransport(name, { connectionString: need("POLYTRANSIT_ASB_CONNECTION_STRING"), provisioningMode: TransportProvisioningMode.CreateIfMissing, useManagementApi: true, logger });
  }
  if (kind === "aws") {
    const { AwsSnsSqsTransport } = await dist("aws-sns-sqs");
    const serviceUrl = process.env.POLYTRANSIT_AWS_ENDPOINT_URL ?? process.env.AWS_ENDPOINT_URL;
    return new AwsSnsSqsTransport(name, {
      region: process.env.AWS_REGION, ...(serviceUrl ? { serviceUrl } : {}), namePrefix: process.env.POLYTRANSIT_AWS_NAME_PREFIX ?? "ptsmoke-",
      provisioningMode: TransportProvisioningMode.CreateIfMissing, logger,
    });
  }
  console.error(`unknown POLYTRANSIT_TRANSPORT '${kind}'`);
  process.exit(2);
}

async function dispatch() {
  const { scope } = values;
  if (!scope) { console.error("dispatch needs --scope"); process.exit(2); }
  const transport = await transportFromEnvironment();
  const store = new PostgresOutboxStore(scope, postgresUrl, logger);
  await store.createSchema();   // idempotent, never destructive
  const dispatcher = new OutboxDispatcher(store, transport, { pollIntervalMs: 200, retryInitialDelayMs: 500, retryMaxDelayMs: 5_000, shutdownTimeoutMs: 10_000 }, logger);
  await dispatcher.start();
  const stop = async () => {
    await dispatcher.stop().catch((e) => log(`stop: ${e?.message ?? e}`));
    await store.close?.().catch(() => {});
    process.exit(0);
  };
  process.on("SIGTERM", stop);
  process.on("SIGINT", stop);
  console.log("READY");
}

if (command === "write") await write();
else if (command === "dispatch") await dispatch();
else { console.error("usage: cli.mjs write --scope S --contract C --text T | dispatch --scope S"); process.exit(2); }
