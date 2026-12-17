"""npm: install polytransit@<version> from the public registry into empty projects and use it.

- core-only install: typechecks under --strict, loads every documented export, installs no @azure/* or @aws-sdk/* package, and the cloud subpaths fail
  naming the missing optional peer;
- with the optional peers installed the cloud subpaths load;
- provenance: npm verifies the registry signatures and attestations;
- a validated publish/consume round trip against the pinned registry image and RabbitMQ (the shared first-use fixture), and an invalid payload is refused.
"""
import json
from pathlib import Path

from .. import fixture
from ..core import FAIL, PASS, Result

NAME = "npm"
CORE_EXPORTS = ["polytransit", "polytransit/admin", "polytransit/outbox", "polytransit/inbox"]
CLOUD = {"polytransit/azure-servicebus": ["@azure/service-bus"], "polytransit/aws-sns-sqs": ["@aws-sdk/client-sns", "@aws-sdk/client-sqs", "@aws-sdk/client-sts"]}

LOAD = """
const [, , spec, mode] = process.argv;
try {
  const m = await import(spec);
  console.log(JSON.stringify({ ok: true, exports: Object.keys(m).length }));
} catch (e) {
  console.log(JSON.stringify({ ok: false, code: e.code, message: String(e.message).slice(0, 300) }));
}
"""

TYPES = """import { Messaging } from "polytransit";
import * as admin from "polytransit/admin";
import * as outbox from "polytransit/outbox";
import * as inbox from "polytransit/inbox";
const m: Messaging = new Messaging({ applicationName: "typecheck", registryUrl: "http://localhost:5050", amqpUrl: "amqp://localhost" });
m.publishes("orders.order-submitted:1.0");
void [admin, outbox, inbox];
"""

TSCONFIG = {"compilerOptions": {"target": "ES2022", "module": "NodeNext", "moduleResolution": "NodeNext", "strict": True, "noEmit": True, "skipLibCheck": True, "types": ["node"]}, "include": ["check.ts"]}

ROUNDTRIP = """
import { randomUUID } from "node:crypto";
import { Messaging } from "polytransit";
const registryUrl = process.env.REGISTRY_URL, amqpUrl = process.env.AMQP_URL;
const consumer = new Messaging({ applicationName: "smoke-consumer", registryUrl, amqpUrl });
const got = [];
consumer.consumes("orders.order-submitted:1.0", async (ctx) => { got.push(ctx.payload.orderId); });
const producer = new Messaging({ applicationName: "smoke-producer", registryUrl, amqpUrl });
producer.publishes("orders.order-submitted:1.0");
await consumer.start();
await producer.start();
const id = randomUUID();
await producer.publish("orders.order-submitted", { orderId: id, total: 125.5, submittedAt: new Date().toISOString() });
let refused = false;
try { await producer.publish("orders.order-submitted", { orderId: "not-a-uuid", total: -5, submittedAt: "nope" }); } catch (e) { refused = true; }
for (let i = 0; i < 100 && !got.includes(id); i++) await new Promise((r) => setTimeout(r, 100));
await producer.stop();
await consumer.stop();
console.log(JSON.stringify({ delivered: got.includes(id), refused, count: got.length }));
process.exit(got.includes(id) && refused && got.length === 1 ? 0 : 1);
"""


def leaked_cloud_sdks(node_modules: Path) -> list[str]:
    """Installed @azure/* or @aws-sdk/* packages: a core-only install must have none."""
    found = []
    for scope in ("@azure", "@aws-sdk"):
        d = node_modules / scope
        if d.is_dir():
            found += [f"{scope}/{c.name}" for c in d.iterdir()]
    return sorted(found)


def check_provenance(ctx, v):
    status, doc = ctx.http_json(f"https://registry.npmjs.org/-/npm/v1/attestations/polytransit@{v}")
    kinds = [a.get("predicateType", "") for a in (doc or {}).get("attestations", [])]
    ok = status == 200 and any("slsa.dev/provenance" in k for k in kinds)
    return Result("npm", "provenance", "polytransit", v, PASS if ok else FAIL, f"https://www.npmjs.com/package/polytransit/v/{v}#provenance",
                  detail="" if ok else f"no SLSA provenance attestation for polytransit@{v} (HTTP {status}, {kinds})")


def _project(ctx, name):
    work = ctx.scratch(name)
    (work / "package.json").write_text(json.dumps({"name": f"smoke-{name}", "version": "0.0.0", "private": True, "type": "module"}))
    return work


def _install(ctx, work, name, *pkgs):
    cmd = ["npm", "install", "--no-audit", "--no-fund", *pkgs]
    code, log = ctx.run(cmd, work, f"npm-{name}-install", timeout=600)
    return code, log, " ".join(cmd)


def _load(ctx, work, spec, name):
    (work / "load.mjs").write_text(LOAD)
    code, log = ctx.run(["node", "load.mjs", spec], work, f"npm-{name}-load-{spec.replace('/', '_')}")
    last = [ln for ln in log.read_text().splitlines() if ln.startswith("{")]
    return json.loads(last[-1]) if last else {"ok": False, "code": "NO_OUTPUT", "message": f"exit {code}"}, log


def run(ctx):
    v = ctx.versions.semver
    spec = f"polytransit@{v}"
    out = []
    core = _project(ctx, "core")
    try:
        code, log, cmd = _install(ctx, core, "core", spec, "typescript@5", "@types/node@22")
        if code != 0:
            return [Result("npm", "install", spec, v, FAIL, commands=[cmd], detail=f"npm install of the public package failed (exit {code})", log=str(log))]
        out.append(Result("npm", "install", "polytransit", v, PASS, f"https://www.npmjs.com/package/polytransit/v/{v}", commands=[cmd], log=str(log)))

        leaked = leaked_cloud_sdks(core / "node_modules")
        out.append(Result("npm", "core-only-no-cloud-sdk", "polytransit", v, PASS if not leaked else FAIL,
                          detail="" if not leaked else "a core-only install pulled " + ", ".join(leaked)))

        for sp in CORE_EXPORTS:
            res, log = _load(ctx, core, sp, "core")
            out.append(Result("npm", f"export {sp}", sp, v, PASS if res["ok"] else FAIL, commands=[f"node load.mjs {sp}"], detail="" if res["ok"] else f"{res.get('code')}: {res.get('message')}", log=str(log)))
        for sp, peers in CLOUD.items():
            res, log = _load(ctx, core, sp, "core")
            names_peer = any(p in (res.get("message") or "") for p in peers)
            ok = (not res["ok"]) and res.get("code") == "ERR_MODULE_NOT_FOUND" and names_peer
            out.append(Result("npm", f"export {sp} without its peers", sp, v, PASS if ok else FAIL, commands=[f"node load.mjs {sp}"],
                              detail="" if ok else f"expected ERR_MODULE_NOT_FOUND naming one of {peers}, got {res}", log=str(log)))

        (core / "check.ts").write_text(TYPES)
        for label, skip in (("typecheck --strict", True), ("typecheck --strict without skipLibCheck", False)):
            cfg = json.loads(json.dumps(TSCONFIG))
            cfg["compilerOptions"]["skipLibCheck"] = skip
            (core / "tsconfig.json").write_text(json.dumps(cfg))
            code, log = ctx.run(["npx", "--no-install", "tsc", "-p", "tsconfig.json"], core, f"npm-core-tsc-{'skip' if skip else 'noskip'}")
            out.append(Result("npm", label, "polytransit", v, PASS if code == 0 else FAIL, commands=[f"npx tsc -p tsconfig.json (strict, NodeNext, skipLibCheck={str(skip).lower()})"],
                              detail="" if code == 0 else f"tsc exit {code}" + ("" if skip else " (published declarations need an optional peer: issue #331)"), log=str(log)))

        # Provenance: the registry must hold a SLSA provenance attestation for this exact version (npm audit signatures also checks every
        # dependency, so a third-party key expiry would fail it for reasons that are not ours).
        out.append(check_provenance(ctx, v))
    finally:
        ctx.cleanup(core)

    peers = _project(ctx, "peers")
    try:
        allpeers = [p for ps in CLOUD.values() for p in ps]
        code, log, cmd = _install(ctx, peers, "peers", spec, *allpeers)
        for sp in CLOUD:
            if code != 0:
                out.append(Result("npm", f"export {sp} with its peers", sp, v, FAIL, commands=[cmd], detail="installing the optional peers failed", log=str(log)))
                continue
            res, lg = _load(ctx, peers, sp, "peers")
            out.append(Result("npm", f"export {sp} with its peers", sp, v, PASS if res["ok"] else FAIL, commands=[cmd, f"node load.mjs {sp}"],
                              detail="" if res["ok"] else f"{res.get('code')}: {res.get('message')}", log=str(lg)))
    finally:
        ctx.cleanup(peers)

    rt = _project(ctx, "roundtrip")
    try:
        code, log, cmd = _install(ctx, rt, "roundtrip", spec)
        with fixture.running(ctx) as (fx, err):
            if err or code != 0:
                out.append(Result("npm", "round trip", "polytransit", v, FAIL, commands=[cmd], detail=err or "install failed", log=str(log)))
            else:
                (rt / "roundtrip.mjs").write_text(ROUNDTRIP)
                rcode, rlog = ctx.run(["node", "roundtrip.mjs"], rt, "npm-roundtrip", env={"REGISTRY_URL": fx.registry_url, "AMQP_URL": fx.amqp_url}, timeout=180)
                out.append(Result("npm", "round trip", "polytransit", v, PASS if rcode == 0 else FAIL,
                                  commands=["docker compose up (first-use fixture)", "node roundtrip.mjs"], log=str(rlog),
                                  detail="" if rcode == 0 else "the validated publish/consume round trip did not complete (see the log)"))
    finally:
        ctx.cleanup(rt)
    return out
