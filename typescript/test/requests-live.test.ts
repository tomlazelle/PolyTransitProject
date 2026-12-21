// Request/response on a real Service Bus namespace and a real AWS account (#402, #295, docs/live-cloud.md, docs/request-response-cloud-design.md): the TypeScript twin of
// python/tests/test_requests_live.py. Gated by POLYTRANSIT_ASB_REAL_CONNECTION_STRING and POLYTRANSIT_AWS_REAL=1.
import { randomUUID } from "node:crypto";
import { ServiceBusAdministrationClient } from "@azure/service-bus";
import { DeleteQueueCommand, GetQueueUrlCommand, ListQueuesCommand, SQSClient } from "@aws-sdk/client-sqs";
import { describe, expect, it } from "vitest";
import { EndpointNotFoundError, Messaging, RequestFailedError, RequestFailure, TransportProvisioningMode } from "../src/index.js";
import { AzureServiceBusTransport, commandQueueFor as azureCommandQueueFor, replyQueueFor, type AzureServiceBusOptions } from "../src/azure-servicebus.js";
import { AwsSnsSqsTransport, commandQueueFor, parkingQueueFor, type AwsSnsSqsOptions } from "../src/aws-sns-sqs.js";

const AZURE = process.env.POLYTRANSIT_ASB_REAL_CONNECTION_STRING;
const AWS = process.env.POLYTRANSIT_AWS_REAL;
const azureReal = AZURE ? describe : describe.skip;
const awsReal = AWS ? describe : describe.skip;
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));
const names = (stem: string) => {
  const run = randomUUID().replaceAll("-", "").slice(0, 8);
  return { contract: `smoke.${stem}.${[...run].map((c) => String.fromCharCode(97 + Number.parseInt(c, 16))).join("")}`, server: `smoke-${stem}-srv-${run}`, caller: `smoke-${stem}-cal-${run}` };
};
const answer = (ctx: { payload: any }) => {
  if (ctx.payload.reject) throw new RequestFailure("not-allowed", "nope");
  return { doubled: ctx.payload.n * 2 };
};
const bounded = { maxConsumerAttempts: 1, retryInitialDelayMs: 0, retryJitter: false } as any;
const pair = (contract: string, serverApp: string, callerApp: string, make: (app: string) => any) => {
  const responder = new Messaging({ applicationName: serverApp, transport: make(serverApp), ...bounded });
  responder.responds(`${contract}:1.0`, `${contract}.answer:1.0`, answer as any, { validate: false });
  const asker = new Messaging({ applicationName: callerApp, transport: make(callerApp), ...bounded });
  asker.requests(`${contract}:1.0`, `${contract}.answer:1.0`, { validate: false });
  return { responder, asker };
};
/** A just-created command queue is not immediately found by a sender on a real service: retry the first request until it is. */
async function firstRequest(asker: Messaging, contract: string, endpoint: string, payload: object): Promise<any> {
  const t0 = Date.now();
  for (;;) {
    try { return await asker.request(contract, endpoint, payload, { correlationId: "c-ask", timeoutMs: 30_000 } as any); } catch (ex) {
      if (!(ex instanceof EndpointNotFoundError) || Date.now() - t0 > 90_000) throw ex;
      await wait(1000);
    }
  }
}

azureReal("request/response against a real namespace", () => {
  it("a request gets its answer through the caller's reply session", async () => {
    const { contract, server, caller } = names("req");
    const opts = (app: string) => new AzureServiceBusTransport(app, { connectionString: AZURE!, provisioningMode: TransportProvisioningMode.CreateIfMissing, useManagementApi: true } as AzureServiceBusOptions);
    const { responder, asker } = pair(contract, server, caller, opts);
    const management = new ServiceBusAdministrationClient(AZURE!);
    try {
      await responder.start(); await asker.start();
      expect(await firstRequest(asker, contract, server, { n: 21 })).toEqual({ doubled: 42 });
      const failed = await asker.request(contract, server, { n: 1, reject: true }, { timeoutMs: 30_000 } as any).catch((e) => e);   // a deliberate rejection is reported and not retried
      expect(failed).toBeInstanceOf(RequestFailedError);
      expect((failed as RequestFailedError).code).toBe("not-allowed");
      const answers = await Promise.all([1, 2, 3, 4, 5].map((n) => asker.request(contract, server, { n }, { timeoutMs: 60_000 } as any)));
      expect(answers).toEqual([1, 2, 3, 4, 5].map((n) => ({ doubled: n * 2 })));
    } finally {
      await asker.stop().catch(() => {}); await responder.stop().catch(() => {});
      await management.deleteQueue(replyQueueFor(caller)).catch(() => {});
      await management.deleteQueue(azureCommandQueueFor(server, contract)).catch(() => {});
    }
  }, 240_000);
});

awsReal("request/response against a real account", () => {
  it("a request gets its answer and the reply queue lives only while the process runs", async () => {
    const region = process.env.AWS_REGION ?? process.env.AWS_DEFAULT_REGION ?? "us-east-2";
    const prefix = "ptsmoke-";
    const n = names("req");
    const contract = n.contract, server = n.server.replaceAll("-", ""), caller = n.caller.replaceAll("-", "");
    const make = (app: string) => new AwsSnsSqsTransport(app, { region, namePrefix: prefix, provisioningMode: TransportProvisioningMode.CreateIfMissing, waitTimeSeconds: 2, visibilityTimeoutSeconds: 30 } as AwsSnsSqsOptions);
    const { responder, asker } = pair(contract, server, caller, make);
    const sqs = new SQSClient({ region });
    const replyPrefix = `${prefix}${caller}__reply__`;
    // No listing before the first request: a ListQueues by a prefix that matches nothing yet keeps answering empty for over a minute on a real account.
    const replyQueues = async () => ((await sqs.send(new ListQueuesCommand({ QueueNamePrefix: prefix + caller }))).QueueUrls ?? []).filter((u) => u.split("/").pop()!.startsWith(replyPrefix));
    const commandQueue = commandQueueFor(prefix, server, contract);
    let left: string[] = ["?"];
    try {
      await responder.start(); await asker.start();
      expect(await firstRequest(asker, contract, server, { n: 21 })).toEqual({ doubled: 42 });
      let seen = 0;
      for (let i = 0; i < 40 && seen !== 1; i++) { seen = (await replyQueues()).length; if (seen !== 1) await wait(1000); }   // listings are eventually consistent
      expect(seen).toBe(1);
      const failed = await asker.request(contract, server, { n: 1, reject: true }, { timeoutMs: 30_000 } as any).catch((e) => e);
      expect(failed).toBeInstanceOf(RequestFailedError);
      expect((failed as RequestFailedError).code).toBe("not-allowed");
      const answers = await Promise.all([1, 2, 3, 4, 5].map((x) => asker.request(contract, server, { n: x }, { timeoutMs: 60_000 } as any)));
      expect(answers).toEqual([1, 2, 3, 4, 5].map((x) => ({ doubled: x * 2 })));
      await expect(asker.request(contract, "nobodyhome", { n: 1 }, { timeoutMs: 5000 } as any)).rejects.toBeInstanceOf(EndpointNotFoundError);   // reported, never created
    } finally {
      await asker.stop().catch(() => {}); await responder.stop().catch(() => {});
      for (let i = 0; i < 40; i++) { left = await replyQueues(); if (left.length === 0) break; await wait(3000); }   // SQS keeps listing a deleted queue for up to a minute
      for (const q of [commandQueue, parkingQueueFor(commandQueue)]) {
        try { await sqs.send(new DeleteQueueCommand({ QueueUrl: (await sqs.send(new GetQueueUrlCommand({ QueueName: q }))).QueueUrl! })); } catch { /* gone */ }
      }
    }
    expect(left).toEqual([]);   // deleted at a graceful stop
  }, 300_000);
});
