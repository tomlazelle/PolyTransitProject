// Benchmark program of the TypeScript SDK (PT-402). Driven by bench/run.py; see docs/benchmarks.md. Requires `npm run build`.
//
//   bench.mjs --scenario publish-confirm|consume|concurrency|validation --variant sdk|raw|validate|parse
//             --profile small|full --run-id <id> --workloads bench/workloads.json
//
// Prints one JSON object on the last line of stdout. `raw` variants use amqplib directly (the library the SDK is built on), with the
// same queue type, persistence, publisher confirms and prefetch as the SDK, so the difference is what the SDK adds: contract
// validation, the envelope, headers, tracing and its consumer pipeline.
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import os from "node:os";
import { performance } from "node:perf_hooks";
import amqp from "amqplib";
import { Messaging } from "../dist/index.js";
import { SchemaValidator } from "../dist/contracts.js";

const AMQP = process.env.POLYTRANSIT_AMQP_URL ?? "amqp://guest:guest@localhost:5672/";
const REGISTRY = process.env.POLYTRANSIT_REGISTRY_URL ?? "http://localhost:5050";
const CONTRACT = "bench.event:1.0";
const EXCHANGE = "message.bench.event"; // protocol section 4: message.<contract-name>, durable fanout

const arg = (name) => {
  const i = process.argv.indexOf(`--${name}`);
  if (i < 0 || i + 1 >= process.argv.length) throw new Error(`missing --${name}`);
  return process.argv[i + 1];
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const log = (m) => process.stderr.write(m + "\n");

// ------------------------------------------------------------------------------------------------------------- measuring

/** Nearest-rank percentiles of per-message latencies in milliseconds. */
function percentiles(ms) {
  if (!ms.length) return null;
  const s = Float64Array.from(ms).sort();
  const rank = (p) => s[Math.min(s.length - 1, Math.max(0, Math.ceil((p * s.length) / 100) - 1))];
  const r = (x) => Math.round(x * 1000) / 1000;
  return { p50: r(rank(50)), p95: r(rank(95)), p99: r(rank(99)), max: r(s[s.length - 1]) };
}

const cpuSeconds = () => {
  const u = process.cpuUsage();
  return (u.user + u.system) / 1e6;
};
const peakRssMb = () => Math.round((process.resourceUsage().maxRSS / 1024) * 10) / 10; // kilobytes on Linux

function environment(sdkVersion) {
  return {
    runtime: `Node ${process.versions.node} (V8 ${process.versions.v8}), polytransit ${sdkVersion}, amqplib ${amqpVersion}`,
    os: `${os.type()} ${os.release()}`, cpus: os.cpus().length, memoryMb: Math.round(os.totalmem() / 1048576),
  };
}

function caseResult(params, messages, failures, seconds, cpu, latencies) {
  return {
    params, messages, failures, durationSec: Math.round(seconds * 1e4) / 1e4,
    throughput: seconds > 0 ? Math.round((messages / seconds) * 10) / 10 : 0, latencyMs: percentiles(latencies),
    cpuSec: Math.round(cpu * 1e3) / 1e3, peakRssMb: peakRssMb(),
  };
}

const payloadFor = (seq, size) => ({ id: randomUUID(), seq, body: "x".repeat(size) });
const queueArgs = (queueType) => (queueType === "quorum" ? { "x-queue-type": "quorum" } : {}); // classic = no argument, exactly like the SDK
const split = (total, parts) => Array.from({ length: parts }, (_, i) => Math.floor(total / parts) + (i < total % parts ? 1 : 0));

/** Publish with a broker confirm (amqplib confirm channel). */
const confirmedPublish = (ch, exchange, routingKey, body) =>
  new Promise((resolve, reject) =>
    ch.publish(exchange, routingKey, body, { persistent: true, contentType: "application/json", messageId: randomUUID() }, (err) => (err ? reject(err) : resolve())));

async function queueDepth(conn, name) {
  const ch = await conn.createChannel(); // a passive declare of a missing queue closes its channel
  try {
    return (await ch.checkQueue(name)).messageCount;
  } finally {
    await ch.close().catch(() => {});
  }
}

async function waitDepth(conn, name, expected) {
  const deadline = Date.now() + 120_000;
  let depth = 0;
  while (Date.now() < deadline) {
    depth = await queueDepth(conn, name);
    if (depth >= expected) return;
    await sleep(100);
  }
  throw new Error(`${name} holds ${depth} of the ${expected} messages it should have been filled with`);
}

/** Drop a case's queue so it stops receiving the shared exchange's later traffic. Best effort: run.py also deletes by prefix. */
async function deleteQueue(conn, name) {
  try {
    const ch = await conn.createChannel();
    await ch.deleteQueue(name);
    await ch.close();
  } catch { /* ignored */ }
}

// --------------------------------------------------------------------------------------------------------- publish-confirm

async function publishConfirm(variant, spec, c, name) {
  const { payloadBytes: size, inFlight, queueType } = c;
  const { messages, warmup } = spec;
  const conn = await amqp.connect(AMQP, { noDelay: true });
  const sink = `${name}-sink`;
  let m;
  try {
    const ch = await conn.createChannel();
    await ch.assertQueue(sink, { durable: true, arguments: queueArgs(queueType) });
    let send;
    if (variant === "sdk") {
      await ch.assertExchange(EXCHANGE, "fanout", { durable: true });
      await ch.bindQueue(sink, EXCHANGE, "");
      m = new Messaging({ applicationName: name, registryUrl: REGISTRY, amqpUrl: AMQP });
      m.publishes(CONTRACT);
      await m.start();
      send = (seq) => m.publish("bench.event", payloadFor(seq, size));
    } else {
      await ch.assertExchange(`${name}-x`, "fanout", { durable: true });
      await ch.bindQueue(sink, `${name}-x`, "");
      const pub = await conn.createConfirmChannel();
      send = (seq) => confirmedPublish(pub, `${name}-x`, "", Buffer.from(JSON.stringify(payloadFor(seq, size))));
    }
    try {
      for (let i = 0; i < warmup; i++) await send(i);
      let failures = 0;
      const latencies = [];
      const worker = async (count, offset) => {
        for (let i = 0; i < count; i++) {
          const t = performance.now();
          try {
            await send(offset + i);
            latencies.push(performance.now() - t);
          } catch {
            failures++;
          }
        }
      };
      const counts = split(messages, inFlight);
      const offsets = counts.map((_, i) => counts.slice(0, i).reduce((a, b) => a + b, 0));
      const cpu0 = cpuSeconds(), t0 = performance.now();
      await Promise.all(counts.map((n, i) => worker(n, offsets[i])));
      const seconds = (performance.now() - t0) / 1000, cpu = cpuSeconds() - cpu0;
      return caseResult(c, messages, failures, seconds, cpu, latencies);
    } finally {
      if (m) await m.stop();
    }
  } finally {
    await deleteQueue(conn, sink);
    await conn.close();
  }
}

// ------------------------------------------------------------------------------------------------------ consume, concurrency

async function consume(variant, spec, c, name) {
  const { payloadBytes: size, prefetch, handlerMs, queueType } = c;
  const { messages } = spec;
  const conn = await amqp.connect(AMQP, { noDelay: true });
  const state = { done: 0, first: null, last: null, cpu0: 0, cpu1: 0, failures: 0 };
  let finish;
  const done = new Promise((r) => (finish = r));
  const work = async () => {
    const t = performance.now();
    if (state.first === null) { state.first = t; state.cpu0 = cpuSeconds(); }
    if (handlerMs) await sleep(handlerMs);
    const end = performance.now();
    state.done++;
    state.last = end;
    if (state.done >= messages) { state.cpu1 = cpuSeconds(); finish(); }
  };
  const waitDone = async () => {
    let timer;
    const timeout = new Promise((_, rej) => (timer = setTimeout(() => rej(new Error(`only ${state.done} of ${messages} messages were handled in 120 s`)), 120_000)));
    try { await Promise.race([done, timeout]); } finally { clearTimeout(timer); }
  };
  const queueName = variant === "sdk" ? `${name}.bench.event` : `${name}-q`;
  const exchangeName = variant === "sdk" ? EXCHANGE : `${name}-x`;
  try {
    const ch = await conn.createChannel();
    await ch.assertExchange(exchangeName, "fanout", { durable: true });
    await ch.assertQueue(queueName, { durable: true, arguments: queueArgs(queueType) });
    await ch.bindQueue(queueName, exchangeName, "");

    // Fill the queue first, so the measured window contains only consuming.
    if (variant === "sdk") {
      const pub = new Messaging({ applicationName: `${name}-pub`, registryUrl: REGISTRY, amqpUrl: AMQP });
      pub.publishes(CONTRACT);
      await pub.start();
      try { for (let i = 0; i < messages; i++) await pub.publish("bench.event", payloadFor(i, size)); } finally { await pub.stop(); }
    } else {
      const pub = await conn.createConfirmChannel();
      for (let i = 0; i < messages; i++) await confirmedPublish(pub, exchangeName, "", Buffer.from(JSON.stringify(payloadFor(i, size))));
    }
    await waitDepth(conn, queueName, messages);

    if (variant === "sdk") {
      const m = new Messaging({ applicationName: name, registryUrl: REGISTRY, amqpUrl: AMQP, prefetch, queueType });
      m.consumes(CONTRACT, async () => { await work(); });
      await m.start();
      try { await waitDone(); } finally { await m.stop(); }
    } else {
      const rch = await conn.createChannel();
      await rch.prefetch(prefetch);
      const { consumerTag } = await rch.consume(queueName, async (msg) => {
        if (!msg) return;
        try { await work(); rch.ack(msg); } catch { state.failures++; rch.nack(msg, false, false); }
      });
      try { await waitDone(); } finally { await rch.cancel(consumerTag); }
    }
    // The window runs from the first handler's start to the last handler's end. Per-message latency is not reported: the queue is filled
    // beforehand, so a message's wait is the backlog, and the handler's own time is the configured handlerMs (docs/benchmarks.md).
    const window = state.done ? (state.last - state.first) / 1000 : 0;
    return caseResult(c, messages, state.failures + Math.max(0, messages - state.done), window, state.cpu1 - state.cpu0, []);
  } finally {
    await deleteQueue(conn, queueName);
    await conn.close();
  }
}

// ------------------------------------------------------------------------------------------------------------- validation

function validation(variant, spec, c, wl) {
  const validator = new SchemaValidator(wl.contract.schema);
  const text = JSON.stringify(payloadFor(0, c.payloadBytes));
  const validate = variant === "validate";
  const once = () => {
    const instance = JSON.parse(text); // both variants parse what arrived ...
    return !validate || validator.validate(instance).length === 0; // ... only one validates it
  };
  for (let i = 0; i < spec.warmup; i++) once();
  let failures = 0;
  const latencies = [];
  const cpu0 = cpuSeconds(), t0 = performance.now();
  for (let i = 0; i < spec.messages; i++) {
    const t = performance.now();
    if (!once()) failures++;
    latencies.push(performance.now() - t);
  }
  const seconds = (performance.now() - t0) / 1000, cpu = cpuSeconds() - cpu0;
  return caseResult(c, spec.messages, failures, seconds, cpu, latencies);
}

// ------------------------------------------------------------------------------------------------------------------ main

const expand = (values) => {
  if (typeof values !== "string") return values;
  const [lo, hi] = values.replace("range:", "").split("..").map(Number); // "range:1..200"
  return Array.from({ length: hi - lo + 1 }, (_, i) => lo + i);
};

// `--selftest <fixture>`: percentiles of the shared fixture vectors, one JSON array on stdout (checked by bench/run.py --selftest).
if (process.argv.includes("--selftest")) {
  const vectors = JSON.parse(readFileSync(arg("selftest"), "utf8")).vectors;
  console.log(JSON.stringify(vectors.map((v) => percentiles(expand(v.values)))));
  process.exit(0);
}

const pkg = (p) => JSON.parse(readFileSync(new URL(p, import.meta.url), "utf8")).version;
const amqpVersion = pkg("../node_modules/amqplib/package.json");

const scenario = arg("scenario"), variant = arg("variant"), profile = arg("profile"), runId = arg("run-id");
const wl = JSON.parse(readFileSync(arg("workloads"), "utf8"));
const spec = wl.profiles[profile].scenarios[scenario];
if (!spec.variants.includes(variant)) throw new Error(`variant ${variant} is not part of ${scenario}`);

const cases = [];
for (const [n, c] of spec.cases.entries()) {
  const name = `${runId}-ts-${scenario.slice(0, 4)}-${variant.slice(0, 3)}-${n}`;
  log(`  case ${n + 1}/${spec.cases.length}: ${JSON.stringify(c)}`);
  if (scenario === "publish-confirm") cases.push(await publishConfirm(variant, spec, c, name));
  else if (scenario === "consume" || scenario === "concurrency") cases.push(await consume(variant, spec, c, name));
  else if (scenario === "validation") cases.push(validation(variant, spec, c, wl));
  else throw new Error(`unknown scenario ${scenario}`);
}
console.log(JSON.stringify({ sdk: "typescript", scenario, variant, profile, environment: environment(pkg("../package.json")), cases }));
process.exit(0);
