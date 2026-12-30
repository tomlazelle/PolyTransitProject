# First-use fixture

RabbitMQ and the Contract Registry from **published images**, with the sample contract `orders.order-submitted:1.0` already registered.
The language samples and the public-feed smoke checks share it, so the registry setup exists once. Nothing here builds the PolyTransit repository.

```sh
docker compose -f examples/first-use/compose.yaml up -d --wait
# Registry:  http://127.0.0.1:5050   (contract catalog at /catalog/)
# RabbitMQ:  amqp://guest:guest@127.0.0.1:5672/   (management UI http://127.0.0.1:15672)
docker compose -f examples/first-use/compose.yaml down -v     # teardown, deletes the data
```

| Variable | Default | Meaning |
| --- | --- | --- |
| `POLYTRANSIT_VERSION` | `0.1.0-alpha.4` | The registry image tag. Pin the release your SDK packages come from. Only `0.1.0-alpha.4` and later are on `thomaslazelle/polytransit-registry`; earlier tags are in `tomlazellegmail/polytransit-registry`. |
| `POLYTRANSIT_REGISTRY_PORT` | `5050` | Host port of the registry (loopback only). |
| `POLYTRANSIT_AMQP_PORT`, `POLYTRANSIT_RABBITMQ_UI_PORT` | `5672`, `15672` | Host ports of RabbitMQ (loopback only). |

**Development only.** The registry runs with `Auth__Mode=Disabled` (the registry refuses that outside the `Development` environment) and RabbitMQ keeps its
default `guest` account, so every port is bound to `127.0.0.1`. Never expose this configuration. For a shared deployment use `Auth__Mode=Jwt` behind TLS
and a RabbitMQ user of your own ([registry security](../../docs/registry-security.md), [running the registry](../../docs/registry-docker.md)).

To add a contract, put `<domain>/<name>/<version>.json` under `contracts/` and restart the registry (`docker compose ... restart registry`). A published
version is immutable: changing an existing version file makes the registry refuse to start, so add a new version file, or `down -v` to start from empty data.

`bash examples/first-use/check.sh` starts a separate copy of the fixture (its own project name and ports, so it never touches yours), proves it is healthy and
seeded, and tears it down. `tools/tests/test_first_use_fixture.py` keeps `contracts/orders/order-submitted/1.0.json` identical to the repository contract and the
default image tag equal to the current release version.

## Samples

Each sample uses only the **published** packages (no project references, no repository sources), so it also runs from a copy that keeps this layout: `compose.yaml`, `contracts/` and the sample folder side by side.

| Sample | Run | Shows |
| --- | --- | --- |
| [`dotnet/`](dotnet/) | `bash examples/first-use/dotnet/run.sh` (Docker, bash and the .NET 10 SDK) | A validated publish (the broker's confirmation), the consumer processing it (a separate line), and a payload that breaks the contract refused before it is sent. `run.sh` starts its own copy of the fixture on free ports, asserts the three lines and tears it down. |
| [`python/`](python/) | `bash examples/first-use/python/run.sh` (Docker, bash and Python 3.11+) | The same three outcomes with the published `polytransit` package from PyPI, installed into a throwaway virtual environment. |
| [`ts/`](ts/) | `bash examples/first-use/ts/run.sh` (Docker, bash, Node 20+ and npm) | The same three outcomes in TypeScript with the published `polytransit` npm package: `run.sh` installs it into a throwaway copy of the folder, compiles `app.ts` with `tsc` and runs it. The sample sets `skipLibCheck` because the alpha.2 declarations import an optional peer (fixed after alpha.2; the setting is kept so the sample also compiles against that release) ([#331](https://github.com/tomlazelle/PolyTransitProject/issues/331)). |
| [`go/`](go/) | `bash examples/first-use/go/run.sh` (Docker and bash; Go 1.26+ on the host, or the `golang` image when there is none or it is older; the image path needs a Linux Docker engine) | The same three outcomes in Go with the published module `github.com/tomlazelle/PolyTransitProject/go`, pinned in `go.mod`; `run.sh` resolves it from the public module proxy in a throwaway copy of the folder. |
