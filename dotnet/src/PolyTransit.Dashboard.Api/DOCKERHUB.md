# PolyTransit operations dashboard

The operations dashboard is the web application operators use to look at [PolyTransit](https://github.com/tomlazelle/PolyTransitProject) failed messages and act on them. One container holds the API host and the React app it serves from the same origin. Operators sign in through your OpenID Connect provider, roles are enforced on the server, and the host reaches brokers only through PolyTransit's failed-message tooling.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); the interfaces can still change before 1.0.

**The image has no configuration in it.** There is no default for who may sign in, which brokers and destinations to show, or where the audit trail is kept. Start it with no parameters and it exits at once and names every setting it lacks.

## Properties

- Listens on plain HTTP on port 8080; put a TLS-terminating proxy in front (its cookies are `Secure`).
- Runs as an unprivileged user, with a health check on `/health`.
- Linux `amd64` and `arm64`, signed with Cosign, with SLSA provenance and an SBOM.
- Run one replica: sessions and replay runs live in the process.

## Tags

- The version, for example `0.1.0-alpha.5`
- `latest`, the newest release

## Configure and run

Every setting, the sign-in and role mapping, the environments and the audit store are described in the guide: [Run the dashboard with Docker](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/dashboard-docker.md). A development stack with a mock sign-in provider (not a deployment) is in the same guide.

## Links

- Source and documentation: https://github.com/tomlazelle/PolyTransitProject
- Security settings: [docs/dashboard-api.md](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/dashboard-api.md)
