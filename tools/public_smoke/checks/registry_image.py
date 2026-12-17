"""The registry image on Docker Hub: pinned tag and latest, both architectures, health, register and read a contract, data survives a restart,
runs as a non-root user, refuses `Auth__Mode=Disabled` outside Development, and enforces JWT (401, 403, publish and cross-namespace refusal).

Everything binds to 127.0.0.1 on free ports with unique container and volume names, and is removed afterwards.
"""
import base64
import hashlib
import hmac
import json
import re
import secrets
import time

from ..core import DOCKER_IMAGE, FAIL, PASS, ROOT, Result
from ..fixture import free_port

NAME = "registry-image"
KEY = "smoke-signing-key-0123456789abcdefghij"  # 38 bytes: HS256 needs at least 32
ISSUER, AUDIENCE = "ptsmoke", "polytransit-registry"
SCHEMA = {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", "properties": {"id": {"type": "string"}}}


def mint_jwt(scope: str, namespaces: str, key: str = KEY, issuer: str = ISSUER, audience: str = AUDIENCE, ttl: int = 600) -> str:
    def b64(b: bytes) -> str:
        return base64.urlsafe_b64encode(b).rstrip(b"=").decode()
    head = b64(json.dumps({"alg": "HS256", "typ": "JWT"}).encode())
    body = b64(json.dumps({"iss": issuer, "aud": audience, "exp": int(time.time()) + ttl, "sub": "smoke", "scope": scope, "namespaces": namespaces}).encode())
    sig = b64(hmac.new(key.encode(), f"{head}.{body}".encode(), hashlib.sha256).digest())
    return f"{head}.{body}.{sig}"


def parse_platforms(text: str) -> set[str]:
    return set(re.findall(r"Platform:\s+(linux/[\w/]+)", text))


def register_body(name: str, version: str = "1.0") -> bytes:
    return json.dumps({"name": name, "version": version, "schemaType": "json-schema", "schemaVersion": "2020-12", "schema": SCHEMA}).encode()


class Container:
    def __init__(self, ctx, image, env, label):
        self.ctx, self.image, self.label = ctx, image, label
        self.name = "ptsmoke-" + secrets.token_hex(3)
        self.volume = self.name + "-data"
        self.port = free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.env = env

    def _docker(self, *args, name):
        return self.ctx.run(["docker", *args], ROOT, f"image-{self.label}-{name}", timeout=300)

    def start(self):
        self._docker("volume", "create", self.volume, name="volume")
        envs = [x for k, v in self.env.items() for x in ("-e", f"{k}={v}")]
        code, log = self._docker("run", "-d", "--name", self.name, "-p", f"127.0.0.1:{self.port}:8080", *envs, "-v", f"{self.volume}:/data", self.image, name="run")
        return code == 0, log

    def healthy(self, seconds=90):
        end = time.time() + seconds
        while time.time() < end:
            if self.ctx.request("GET", self.url + "/health")[0] == 200:
                return True
            time.sleep(1)
        return False

    def restart(self):
        return self._docker("restart", self.name, name="restart")[0] == 0

    def remove(self):
        self._docker("rm", "-f", self.name, name="rm")
        self._docker("volume", "rm", "-f", self.volume, name="volume-rm")


def dev_env():
    return {"ASPNETCORE_ENVIRONMENT": "Development", "Auth__Mode": "Disabled", "Registry__Storage__Provider": "sqlite",
            "Registry__Storage__ConnectionString": "Data Source=/data/contracts.db"}


def jwt_env():
    return {"Auth__Mode": "Jwt", "Auth__Jwt__SymmetricKey": KEY, "Auth__Jwt__Issuer": ISSUER, "Auth__Jwt__Audience": AUDIENCE,
            "Registry__Storage__Provider": "sqlite", "Registry__Storage__ConnectionString": "Data Source=/data/contracts.db"}


def run(ctx):
    v = ctx.versions.semver
    image = f"{DOCKER_IMAGE}:{v}"
    url = f"https://hub.docker.com/r/{DOCKER_IMAGE}/tags"
    out = []

    digests = {}
    for tag in (v, "latest"):
        code, log = ctx.run(["docker", "pull", f"{DOCKER_IMAGE}:{tag}"], ROOT, f"image-pull-{tag}", timeout=600)
        text = log.read_text()
        m = re.search(r"Digest:\s+(sha256:[0-9a-f]{64})", text)
        digests[tag] = m.group(1) if m else ""
        out.append(Result("docker", f"pull {tag}", f"{DOCKER_IMAGE}:{tag}", v, PASS if code == 0 and m else FAIL, url, digest=digests[tag],
                          commands=[f"docker pull {DOCKER_IMAGE}:{tag}"], detail="" if code == 0 and m else f"docker pull failed (exit {code})", log=str(log)))
    code, log = ctx.run(["docker", "buildx", "imagetools", "inspect", image], ROOT, "image-manifest")
    platforms = parse_platforms(log.read_text())
    want = {"linux/amd64", "linux/arm64"}
    out.append(Result("docker", "manifest platforms", image, v, PASS if want <= platforms else FAIL, url, commands=[f"docker buildx imagetools inspect {image}"],
                      detail="" if want <= platforms else f"platforms {sorted(platforms)}, need {sorted(want)}", log=str(log)))
    if out[0].outcome == FAIL:
        return out

    dev = Container(ctx, image, dev_env(), "dev")
    try:
        ok, log = dev.start()
        up = ok and dev.healthy()
        out.append(Result("docker", "starts with the documented settings and /health is ok", image, v, PASS if up else FAIL, url,
                          commands=[f"docker run -d -p 127.0.0.1:PORT:8080 -e ASPNETCORE_ENVIRONMENT=Development -e Auth__Mode=Disabled ... {image}"],
                          detail="" if up else "the container did not report healthy within 90 s", log=str(log)))
        if up:
            status, body = ctx.request("POST", dev.url + "/contracts", {"Content-Type": "application/json"}, register_body("smoke.test"))
            reg = status in (200, 201)
            out.append(Result("docker", "registers a contract", image, v, PASS if reg else FAIL, detail="" if reg else f"POST /contracts answered {status}: {body[:200]!r}"))
            status, body = ctx.request("GET", dev.url + "/contracts/smoke.test/1.0")
            out.append(Result("docker", "reads the contract back", image, v, PASS if status == 200 and b"smoke.test" in body else FAIL, detail="" if status == 200 else f"GET answered {status}"))
            restarted = dev.restart() and dev.healthy()
            status, body = ctx.request("GET", dev.url + "/contracts/smoke.test/1.0") if restarted else (0, b"")
            out.append(Result("docker", "data survives a restart", image, v, PASS if status == 200 and b"smoke.test" in body else FAIL, commands=["docker restart (same volume)"],
                              detail="" if status == 200 else f"after the restart GET answered {status}"))
            ecode, elog = ctx.run(["docker", "exec", dev.name, "id", "-u"], ROOT, "image-uid")
            last = elog.read_text().strip().splitlines()[-1] if elog.read_text().strip() else ""
            uid = int(last) if ecode == 0 and last.isdigit() else None
            out.append(Result("docker", "runs as a non-root user", image, v, PASS if uid not in (None, 0) else FAIL, commands=["docker exec <container> id -u"],
                              detail="" if uid not in (None, 0) else f"could not show a non-root uid (exit {ecode}, output '{last}')", log=str(elog)))
    finally:
        dev.remove()

    probe = "ptsmoke-" + secrets.token_hex(3)
    try:
        ctx.run(["docker", "run", "-d", "--name", probe, "-e", "Auth__Mode=Disabled", "-e", "Registry__Storage__Provider=sqlite",
                 "-e", "Registry__Storage__ConnectionString=Data Source=/tmp/probe.db", image], ROOT, "image-disabled-start", timeout=120)
        exit_code, state = None, ""
        for _ in range(60):
            c, slog = ctx.run(["docker", "inspect", "-f", "{{.State.Status}} {{.State.ExitCode}}", probe], ROOT, "image-disabled-state")
            last = slog.read_text().strip().splitlines()[-1] if slog.read_text().strip() else ""
            parts = last.split()
            if c == 0 and len(parts) == 2 and parts[0] == "exited":
                exit_code, state = int(parts[1]), parts[0]
                break
            time.sleep(1)
        _, log = ctx.run(["docker", "logs", probe], ROOT, "image-disabled-logs")
        refused = state == "exited" and exit_code not in (None, 0) and "development-only bypass" in log.read_text()
        out.append(Result("docker", "refuses Auth__Mode=Disabled outside Development", image, v, PASS if refused else FAIL,
                          commands=[f"docker run -d -e Auth__Mode=Disabled {image}"],
                          detail="" if refused else f"expected the container to exit non-zero naming the development-only bypass (state '{state}', exit {exit_code})", log=str(log)))
    finally:
        ctx.run(["docker", "rm", "-f", probe], ROOT, "image-disabled-rm")

    sec = Container(ctx, image, jwt_env(), "jwt")
    try:
        ok, log = sec.start()
        if not (ok and sec.healthy()):
            out.append(Result("docker", "JWT scenario starts", image, v, FAIL, detail="the JWT-protected container did not become healthy", log=str(log)))
        else:
            hdr = lambda tok: {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}
            full = mint_jwt("contracts:read contracts:publish", "smoke")
            publish_only = mint_jwt("contracts:publish", "smoke")
            wrong_audience = mint_jwt("contracts:read", "smoke", audience="another-service")
            def status(method, path, token=None, body=None):
                return ctx.request(method, sec.url + path, hdr(token) if token else {"Content-Type": "application/json"}, body)[0]
            first = status("POST", "/contracts", full, register_body("smoke.test"))
            cases = [
                ("no token is 401", status("GET", "/contracts/smoke.test/1.0"), 401),
                ("a token for another audience is 401", status("GET", "/contracts/smoke.test/1.0", wrong_audience), 401),
                ("a token without the read scope is 403", status("GET", "/contracts/smoke.test/1.0", publish_only), 403),
                ("publishing in an owned namespace works", first, 201 if first == 201 else 200),
                ("a correct token reads it", status("GET", "/contracts/smoke.test/1.0", full), 200),
                ("publishing to another namespace is 403", status("POST", "/contracts", full, register_body("other.thing")), 403),
                ("publishing different content under a published version is 409", status("POST", "/contracts", full, register_body("smoke.test").replace(b'"object"', b'"array"')), 409),
            ]
            for label, got, want in cases:
                out.append(Result("docker", f"JWT: {label}", image, v, PASS if got == want else FAIL, detail="" if got == want else f"expected {want}, got {got}"))
    finally:
        sec.remove()
    return out
