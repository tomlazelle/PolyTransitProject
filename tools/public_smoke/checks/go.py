"""Go: `go get` the core module and both cloud adapter modules at the pinned tag from the public module proxy, outside the repository.

Uses the host `go` when there is one, otherwise a golang container (Docker is needed for the fixture anyway). No `replace`, no workspace, no vendor directory.
"""
import re
import shutil
import textwrap

from .. import fixture
from ..core import FAIL, PASS, Result, go_proxy_escape

NAME = "go"
CORE = "github.com/tomlazelle/PolyTransitProject/go"
AZURE = CORE + "/azureservicebus"
AWS = CORE + "/awssnssqs"
IMAGE = "golang:1.26"
PROXY = "https://proxy.golang.org"

MAIN = f"""package main

import (
	polytransit "{CORE}"
	"{AZURE}"
	"{AWS}"
)

func main() {{
	_ = polytransit.Config{{ApplicationName: "smoke"}}
	_ = azureservicebus.Options{{}}
	_ = awssnssqs.Options{{}}
}}
"""

ROUNDTRIP = f"""package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"sync"
	"time"

	polytransit "{CORE}"
)

type OrderSubmitted struct {{
	OrderID     string    `json:"orderId"`
	Total       float64   `json:"total"`
	SubmittedAt time.Time `json:"submittedAt"`
}}

func uuid() string {{
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6], b[8] = (b[6]&0x0f)|0x40, (b[8]&0x3f)|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}}

func must(err error) {{
	if err != nil {{
		fmt.Println("ERROR", err)
		os.Exit(1)
	}}
}}

func main() {{
	ctx := context.Background()
	registry, amqp := os.Getenv("REGISTRY_URL"), os.Getenv("AMQP_URL")
	var mu sync.Mutex
	var got []string
	consumer, err := polytransit.New(polytransit.Config{{ApplicationName: "smoke-consumer", RegistryURL: registry, AMQPURL: amqp}})
	must(err)
	must(consumer.Consumes("orders.order-submitted:1.0", func(ctx context.Context, msg *polytransit.Message) error {{
		var o OrderSubmitted
		if err := msg.Decode(&o); err != nil {{
			return err
		}}
		mu.Lock()
		got = append(got, o.OrderID)
		mu.Unlock()
		return nil
	}}))
	producer, err := polytransit.New(polytransit.Config{{ApplicationName: "smoke-producer", RegistryURL: registry, AMQPURL: amqp}})
	must(err)
	must(producer.Publishes("orders.order-submitted:1.0"))
	must(consumer.Start(ctx))
	must(producer.Start(ctx))
	id := uuid()
	_, err = producer.Publish(ctx, "orders.order-submitted", OrderSubmitted{{OrderID: id, Total: 125.5, SubmittedAt: time.Now().UTC()}})
	must(err)
	_, refusedErr := producer.Publish(ctx, "orders.order-submitted", map[string]any{{"orderId": "not-a-uuid", "total": -5, "submittedAt": "nope"}})
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {{
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n > 0 {{
			break
		}}
		time.Sleep(100 * time.Millisecond)
	}}
	_ = producer.Stop(ctx)
	_ = consumer.Stop(ctx)
	mu.Lock()
	defer mu.Unlock()
	fmt.Println("RESULT", len(got) == 1 && got[0] == id, refusedErr != nil, len(got))
	if len(got) != 1 || got[0] != id || refusedErr == nil {{
		os.Exit(1)
	}}
}}
"""

GO_ENV = {"GOFLAGS": "-mod=mod", "GOPROXY": PROXY, "GOWORK": "off", "GONOSUMDB": "", "GOTOOLCHAIN": "local"}


def go_argv(work, args, env_names):
    """Run `go <args>` in work: on the host when go exists, else in a golang container on the host network."""
    if shutil.which("go"):
        return ["go", *args], GO_ENV
    mounts = ["-v", f"{work}:/work", "-w", "/work", "--network", "host", "-v", "ptsmoke-gomod:/go/pkg/mod"]
    envs = [x for k in env_names for x in ("-e", k)]
    return ["docker", "run", "--rm", *mounts, *envs, IMAGE, "go", *args], {**GO_ENV, **{k: "" for k in env_names if k not in GO_ENV}}


def parse_mod(text):
    """(requires, replaces) of a go.mod text."""
    requires = re.findall(r"^\s*(?:require\s+)?([\w.\-/]+\.[\w.\-/]+)\s+v[\w.\-+]+", text, flags=re.M)
    replaces = re.findall(r"^\s*replace\b", text, flags=re.M)
    return requires, replaces


def check_published_mods(ctx):
    v = ctx.versions.go
    out = []
    for mod in (CORE, AZURE, AWS):
        status, body = ctx.http(f"{PROXY}/{go_proxy_escape(mod)}/@v/{v}.mod")
        text = (body or b"").decode(errors="replace")
        requires, replaces = parse_mod(text)
        problems = []
        if status != 200:
            problems.append(f"{PROXY} did not serve the go.mod (HTTP {status})")
        if replaces:
            problems.append("the published go.mod has a replace directive")
        if mod == CORE and any(r.startswith(("github.com/Azure/", "github.com/aws/")) for r in requires):
            problems.append("the core go.mod requires a cloud SDK: " + ", ".join(r for r in requires if r.startswith(("github.com/Azure/", "github.com/aws/"))))
        out.append(Result("go", "published go.mod", mod, v, PASS if not problems else FAIL, f"https://pkg.go.dev/{mod}@{v}?tab=versions", detail="; ".join(problems)))
    return out


def run(ctx):
    v = ctx.versions.go
    out = check_published_mods(ctx)
    work = ctx.scratch("go")
    try:
        (work / "main.go").write_text(MAIN)
        steps = [("mod init", ["mod", "init", "smoke"]), ("get core", ["get", f"{CORE}@{v}"]), ("get azure adapter", ["get", f"{AZURE}@{v}"]),
                 ("get aws adapter", ["get", f"{AWS}@{v}"]), ("mod tidy", ["mod", "tidy"]), ("vet", ["vet", "./..."]), ("build", ["build", "./..."])]
        cmds, failed = [], None
        for label, args in steps:
            argv, env = go_argv(work, args, [])
            cmds.append("go " + " ".join(args))
            code, log = ctx.run(argv, work, f"go-{label.replace(' ', '-')}", env=env, timeout=900)
            if code != 0:
                failed = (label, code, log)
                break
        if failed:
            out.append(Result("go", "go get, tidy, vet and build", "core + both adapters", v, FAIL, commands=cmds, detail=f"`go {failed[0]}` failed (exit {failed[1]})", log=str(failed[2])))
        else:
            gomod = (work / "go.mod").read_text()
            problems = ["go.mod has a replace directive"] if parse_mod(gomod)[1] else []
            out.append(Result("go", "go get, tidy, vet and build", "core + both adapters", v, PASS if not problems else FAIL, commands=cmds, detail="; ".join(problems)))
    finally:
        ctx.cleanup(work)

    work = ctx.scratch("go-roundtrip")
    try:
        (work / "main.go").write_text(ROUNDTRIP)
        for label, args in [("mod init", ["mod", "init", "smoke"]), ("get core", ["get", f"{CORE}@{v}"]), ("mod tidy", ["mod", "tidy"])]:
            argv, env = go_argv(work, args, [])
            code, log = ctx.run(argv, work, f"go-rt-{label.replace(' ', '-')}", env=env, timeout=900)
            if code != 0:
                out.append(Result("go", "round trip", CORE, v, FAIL, detail=f"`go {label}` failed (exit {code})", log=str(log)))
                return out
        with fixture.running(ctx) as (fx, err):
            if err:
                out.append(Result("go", "round trip", CORE, v, FAIL, detail=err))
            else:
                argv, env = go_argv(work, ["run", "."], ["REGISTRY_URL", "AMQP_URL"])
                env = {**env, "REGISTRY_URL": fx.registry_url, "AMQP_URL": fx.amqp_url}
                code, log = ctx.run(argv, work, "go-roundtrip", env=env, timeout=300)
                out.append(Result("go", "round trip", CORE, v, PASS if code == 0 else FAIL, commands=["docker compose up (first-use fixture)", "go run ."], log=str(log),
                                  detail="" if code == 0 else "the validated publish/consume round trip did not complete (see the log)"))
    finally:
        ctx.cleanup(work)
    return out
