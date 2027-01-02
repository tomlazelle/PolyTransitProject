# Run the PolyTransit operations dashboard with Docker

The dashboard (`docs/dashboard-api.md`, `docs/dashboard-web.md`) ships as one container image: the API host and the React app it serves from the same origin. The image has **no configuration in it**: who may sign in, which brokers and destinations to show and where the audit log lives are parameters, and the host refuses to start without them (its message names each missing setting, never a value).

## Quickstart (development only)

`docker-compose.dashboard.yml` starts everything the host needs to run, so you can try it on your machine:

```bash
docker compose -f docker-compose.dashboard.yml up -d --build --wait
dashboard/dev/seed-failed-message.sh      # puts one failed message in RabbitMQ so there is something to look at
# then open https://localhost:8443 and accept the certificate warning
```

You are signed in as "Dev Operator" with every role. The stack is:

| Service | What it is for |
| --- | --- |
| `dashboard` | The image built from `dotnet/src/PolyTransit.Dashboard.Api/Dockerfile`, with one environment (`dev`) on one RabbitMQ failure queue (`billing.OrderPlaced._error`, replay allowed, `$.card.number` redacted) |
| `caddy` | The TLS terminator on `https://localhost:8443`. The host only works over TLS (its cookies are `Secure`), so something must terminate it; Caddy uses a throwaway local certificate authority, hence the browser warning. The dashboard is reachable only through it |
| `mock-idp` | A mock OpenID Connect provider ([mock-oauth2-server](https://github.com/navikt/mock-oauth2-server)) that approves anybody as an operator with all six groups (`dashboard/dev/mock-idp.json`). It is `idp.localhost`, which a browser resolves to your machine |
| `postgres` | The audit store. The schema is `docs/dashboard-audit-postgres.sql`, applied once on an empty volume, followed by the two logins of `dashboard/dev/audit-logins.sql` |
| `rabbitmq` | The broker whose failure queue is shown (management API on `127.0.0.1:15672`, `guest`/`guest`) |

The stack uses the fixed network 172.29.80.0/24 (Caddy is 172.29.80.10, the one address the dashboard trusts for forwarded headers). If that range clashes with a VPN or another network on your machine, change the subnet, Caddy's `ipv4_address` and `Dashboard__TrustedProxies__0` together. The images other than the mock provider are not pinned to exact versions, as in the other compose files.

**This is not a deployment.** The sign-in provider approves everyone, every credential is public, and the ports are bound to loopback. `docker compose -f docker-compose.dashboard.yml down -v` removes it, including the audit data.

## Pull the published image (Docker Hub)

From the next release on, each release publishes the image for linux/amd64 and linux/arm64 as `thomaslazelle/polytransit-dashboard` (tags: the version, for example `0.1.0-alpha.4`, and `latest`), signed with Cosign and carrying SLSA provenance and an SBOM:

```bash
docker pull thomaslazelle/polytransit-dashboard:0.1.0-alpha.4
```

Use that name in place of `polytransit-dashboard` in the `docker run` command below. Pin the digest in anything you deploy (`thomaslazelle/polytransit-dashboard@sha256:<digest>`; `latest` moves), and verify the signature with the `cosign verify` command for the dashboard image in [releasing.md](releasing.md).

> The first image, `0.1.0-alpha.4` (digest `sha256:b8cf7fbfed72b5a1a1ce201fc1552aa305ae76ed2fb014485d7a4ed73ba56348`), was published on its own by running the workflow from `main` after the alpha.4 release; the alpha.4 GitHub Release notes list it as an addition made afterwards. The dashboard is distributed only as this image: it is not in any NuGet, PyPI or npm package. Its OCI revision label names the commit it was built from.

## Build and run without Compose

Build from the repository root (the build needs Docker only: Node and the .NET SDK run inside it):

```bash
docker build -f dotnet/src/PolyTransit.Dashboard.Api/Dockerfile -t polytransit-dashboard .
# optional OCI labels: --build-arg VERSION=0.1.0 --build-arg REVISION=$(git rev-parse HEAD) --build-arg CREATED=$(date -u +%FT%TZ)
```

The image listens on plain HTTP on port 8080 (`ASPNETCORE_HTTP_PORTS`), runs as an unprivileged user, and has a health check on `/health` (anonymous, answers 200 once the host has started). It needs every setting of `docs/dashboard-api.md` (sign-in, environments) and `docs/dashboard-audit.md` (the audit store), as environment variables with `__` for `:`, or one file per setting under a directory named by `DASHBOARD_SECRETS_DIR`:

```bash
docker run -d -p 127.0.0.1:8080:8080 \
  -e Dashboard__Auth__Authority=https://login.example.com \
  -e Dashboard__Auth__ClientId=polytransit-dashboard \
  -e Dashboard__Auth__RoleClaim=groups \
  -e Dashboard__Auth__RoleMap__viewer__0=ops-viewers \
  -e Dashboard__Environments__0__Name=prod \
  -e Dashboard__Environments__0__Providers__0__Type=rabbitmq \
  -e Dashboard__Environments__0__Providers__0__Destinations__0__Id=billing-error \
  -e Dashboard__Environments__0__Providers__0__Destinations__0__Kind=event \
  -e Dashboard__Environments__0__Providers__0__Destinations__0__Queue=billing.OrderPlaced._error \
  -e Dashboard__Auth__ClientSecret -e Dashboard__Environments__0__Providers__0__AmqpUri \
  -e Dashboard__Audit__ConnectionString -e Dashboard__Audit__RetentionConnectionString -e Dashboard__Audit__RetentionDays=365 \
  -e Dashboard__Audit__CurrentKeyId=k1 -e Dashboard__Audit__Keys__k1 \
  polytransit-dashboard
```

(`-e NAME` with no value passes the variable from your shell, so a secret never appears in the command.) Start it without parameters to see the list of what is missing.

## Production

- **TLS is not in the image.** Put it behind a TLS-terminating proxy or ingress and set `Dashboard__TrustForwardedHeaders=true` with `Dashboard__TrustedProxies__0=<the proxy's IP address>` (each proxy, by address). Without that the host sees plain HTTP, and its Secure cookies and anti-forgery tokens do not work (sign-in and `/api/session` fail). The proxy must forward the original `Host`.
- **One instance.** Sessions, replay runs and repair idempotency keys live in the process's memory (see `docs/dashboard-api.md`): run one replica, and expect a restart to sign everyone out.
- **Secrets** (client secret, broker credentials, audit connection strings and keys) come from the environment or a mounted secret directory, never from a file in an image or a repository. Prefer workload identity for the cloud brokers (the default Azure and AWS credential chains work in the container).
- **The audit database** is prepared by a migration you run with a privileged role (`docs/dashboard-audit-postgres.sql`, then two different logins); the host never creates tables.
- **Network reach.** The container needs to reach the sign-in provider, each configured broker, the audit database and, if configured, each environment's Contract Registry and metric sources, and nothing else.

## Checks

CI builds the image on every run and checks it (`packaging/verify-dashboard-image.sh`, job `dashboard-image`): the OCI labels carry the build arguments, the process is not root, a start with no parameters fails fast and names the missing settings, a start with only documented parameters becomes healthy by its own health check, serves the web app with its content-security policy and refuses an anonymous `/api/session`. The job `dashboard-image-scan` writes an SBOM and fails on a fixable CRITICAL vulnerability on `main` (as for the registry image). The full browser journey against the host is `dotnet/tests/PolyTransit.Dashboard.E2ETests` (job `dashboard-e2e`).

The workflow `publish-dashboard-image.yml` publishes this image on a release (see [releasing.md](releasing.md)); the checks a release carries are listed there under "Supply chain".
