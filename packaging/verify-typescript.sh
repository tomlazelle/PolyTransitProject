#!/usr/bin/env bash
# PT-906: build and pack the npm package, install ONLY the tarball into an empty project, and check the runtime and type surface.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
work="${VERIFY_WORK:-$root/artifacts}/typescript-verify"
rm -rf "$work" && mkdir -p "$work/consumer"
# Build from a copy, so the check never depends on (or pollutes) the working tree's node_modules.
mkdir -p "$work/src" && tar -C "$root/typescript" --exclude=node_modules --exclude=dist -cf - . | tar -C "$work/src" -xf -
cd "$work/src"
npm ci --silent
npm run --silent build
tarball="$(npm pack --silent --pack-destination "$work")"
echo "packed $tarball"
# Only the build output and the documents are published.
unexpected="$(tar -tzf "$work/$tarball" | grep -Ev '^package/(dist/|README\.md$|LICENSE$|package\.json$)' || true)"
[ -z "$unexpected" ] || { echo "::error::unexpected files in the npm tarball:"; echo "$unexpected"; exit 1; }

cd "$work/consumer"
npm init -y --silent > /dev/null
npm pkg set type=module > /dev/null
npm install --silent "$work/$tarball" typescript @types/node
expected="$(node -p "require('$root/typescript/package.json').version")"
cat > check.mjs <<JS
import { Messaging, ContractIdentity, RetrySchedule, InMemoryInboxStore } from "polytransit";
import * as admin from "polytransit/admin";
import * as inbox from "polytransit/inbox";
import * as outbox from "polytransit/outbox";
import { PostgresOutboxWriter, OutboxDispatcher } from "polytransit";
import { readFileSync } from "node:fs";
const pkg = JSON.parse(readFileSync("node_modules/polytransit/package.json", "utf8"));
if (pkg.version !== "$expected") throw new Error("version " + pkg.version);
for (const [name, v] of Object.entries({ Messaging, ContractIdentity, RetrySchedule, InMemoryInboxStore })) if (typeof v !== "function") throw new Error(name + " is not exported");
for (const [name, v] of Object.entries({ PostgresOutboxWriter, OutboxDispatcher })) if (typeof v !== "function") throw new Error(name + " is not exported");
if (typeof outbox.PostgresOutboxStore !== "function") throw new Error("the outbox subpath is empty");
if (Object.keys(admin).length === 0 || Object.keys(inbox).length === 0) throw new Error("a subpath export is empty");
console.log("typescript package ok:", pkg.version);
JS
node check.mjs
cat > types.ts <<'TS'
import { Messaging, ContractIdentity, type MessagingOptions } from "polytransit";
import * as admin from "polytransit/admin";
import * as inbox from "polytransit/inbox";
import * as outbox from "polytransit/outbox";
const id = new ContractIdentity("orders.order-submitted", "1.0");
const options: Partial<MessagingOptions> = {};
void Messaging; void id; void options; void admin; void inbox; void outbox;
TS
npx --no-install tsc --noEmit --strict --module nodenext --moduleResolution nodenext --target es2022 --skipLibCheck types.ts
echo "typescript declarations ok"
# A published type surface must not depend on an optional peer (#331): no declaration imports @opentelemetry, and a consumer without the peer type-checks
# under --strict WITHOUT skipLibCheck.
[ -f node_modules/polytransit/dist/index.d.ts ] || { echo "::error::the package has no dist/index.d.ts"; exit 1; }
if grep -rEn "(from|import\()\s*[\"']@opentelemetry" node_modules/polytransit/dist --include='*.d.ts'; then echo "::error::a declaration file imports the optional peer @opentelemetry/api"; exit 1; fi
npx --no-install tsc --noEmit --strict --module nodenext --moduleResolution nodenext --target es2022 --types node types.ts
echo "typescript declarations ok without skipLibCheck"

# Optional adapters (PT-933): importing the package loads no Azure SDK, the subpath fails naming the missing peer, and with the peer installed it works and declares what it supports.
cat > isolation.mjs <<'JS'
import { createRequire } from "node:module";
import "polytransit";
const require = createRequire(import.meta.url);
for (const name of ["@azure/service-bus", "@azure/identity"]) {
  let found = true;
  try { require.resolve(name); } catch { found = false; }
  if (found) throw new Error(name + " must not be installed with the package alone");
}
try {
  await import("polytransit/azure-servicebus");
  throw new Error("polytransit/azure-servicebus loaded without @azure/service-bus");
} catch (e) {
  if (!String(e.message).includes("@azure/service-bus")) throw e;
}
console.log("typescript azure isolation ok");
JS
node isolation.mjs
npm install --silent @azure/service-bus
cat > azure.mjs <<'JS'
import { TransportCapabilities } from "polytransit";
import { AzureServiceBusTransport } from "polytransit/azure-servicebus";
const t = new AzureServiceBusTransport("app", { connectionString: "Endpoint=sb://x;SharedAccessKeyName=k;SharedAccessKey=v" });
if (t.provider !== "azure-service-bus" || !(t.capabilities & TransportCapabilities.Events) || !(t.capabilities & TransportCapabilities.Commands) || !(t.capabilities & TransportCapabilities.RequestReply) || !(t.capabilities & TransportCapabilities.Notifications)) throw new Error("capabilities");
console.log("typescript azure extra ok");
JS
node azure.mjs

# The AWS adapter (PT-943): the same isolation, then the subpath with the clients installed.
cat > aws-isolation.mjs <<'JS'
import { createRequire } from "node:module";
import "polytransit";
const require = createRequire(import.meta.url);
for (const name of ["@aws-sdk/client-sns", "@aws-sdk/client-sqs", "@aws-sdk/client-sts"]) {
  let found = true;
  try { require.resolve(name); } catch { found = false; }
  if (found) throw new Error(name + " must not be installed with the package alone");
}
try {
  await import("polytransit/aws-sns-sqs");
  throw new Error("polytransit/aws-sns-sqs loaded without the AWS clients");
} catch (e) {
  if (!String(e.message).includes("@aws-sdk/client-")) throw e;
}
console.log("typescript aws isolation ok");
JS
node aws-isolation.mjs
npm install --silent @aws-sdk/client-sns @aws-sdk/client-sqs @aws-sdk/client-sts
cat > aws.mjs <<'JS'
import { TransportCapabilities } from "polytransit";
import { AwsSnsSqsTransport } from "polytransit/aws-sns-sqs";
const t = new AwsSnsSqsTransport("app", { region: "eu-west-1" });
if (t.provider !== "aws-sns-sqs" || !(t.capabilities & TransportCapabilities.Events) || !(t.capabilities & TransportCapabilities.Commands) || !(t.capabilities & TransportCapabilities.RequestReply) || !(t.capabilities & TransportCapabilities.Notifications)) throw new Error("capabilities");
console.log("typescript aws extra ok");
JS
node aws.mjs
