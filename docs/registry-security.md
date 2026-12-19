# Registry security

The Contract Registry decides what the contracts of your system are, so who may publish them matters more than who may read
them. The registry authenticates callers with standard **JWT bearer tokens**, authorizes by **scope** and **namespace**, and is
**secure by default**: it will not start until you have chosen how it authenticates.

Runtime message validation is unaffected: SDKs fetch their contracts once at startup, and nothing calls the registry per message.

## Identity

Callers present `Authorization: Bearer <JWT>`. Tokens are validated for signature, issuer (symmetric key mode), **audience**,
and lifetime (`exp` is required; 30 seconds of clock skew). Use your identity provider (any OIDC provider that issues JWT access
tokens for service identities, such as client credentials) or, for a small deployment, a shared signing key.

| Setting | Meaning |
| --- | --- |
| `Auth:Mode` | **Required, no default.** `Jwt` or `Disabled` (development only, see below) |
| `Auth:Jwt:Audience` | **Required** with `Jwt`: tokens issued for another service are rejected |
| `Auth:Jwt:Authority` | OIDC issuer URL; keys come from its discovery document and rotate with it. Use this in production |
| `Auth:Jwt:SymmetricKey` | Alternative to `Authority`: an HS256 key of at least 32 bytes. Needs `Auth:Jwt:Issuer`. Exactly one of the two |
| `Auth:Jwt:RequireHttpsMetadata` | Default `true`: the authority's metadata must be fetched over HTTPS |

```json
{ "Auth": { "Mode": "Jwt", "Jwt": { "Authority": "https://login.example.com/", "Audience": "polytransit-registry" } } }
```

Invalid or missing settings fail startup with a message naming the setting.

## Permissions and namespaces

Scopes come from the `scope` claim (space-separated, as OAuth 2 defines it; `scp` is also read).

| Scope | Allows |
| --- | --- |
| `contracts:read` | `GET /contracts`, `GET /contracts/{name}/{version}`, `GET /contracts/{name}/{version}/example`, `GET /contracts/{name}/changes`, `POST /contracts/{name}/compatibility` |
| `contracts:publish` | `POST /contracts` (including `?dryRun=true`). Does **not** imply read |
| `contracts:manage` | Everything, in every namespace |

**Ownership is by namespace.** The namespace of a contract is the part of its name before the first dot: `orders.order-submitted`
belongs to namespace `orders`. The `namespaces` claim (space-separated) lists the namespaces a token may use; `*` means all. A token
that may publish to `orders` cannot register, or dry-run, `payments.anything`. Lists only show contracts in the caller's
namespaces. Contract versions stay immutable for everyone.

| Situation | Response |
| --- | --- |
| No token, malformed, expired, wrong signature or wrong audience | `401` with `WWW-Authenticate: Bearer` |
| Valid token, missing scope or namespace | `403` with `{"code": "forbidden", ...}` |
| `GET /health` | always anonymous |
| `/catalog/` static files (only when `Catalog:Enabled`) | anonymous: they contain no data; the data they request is authorized per request ([catalog.md](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Catalog)) |

The decision table is in [`conformance/registry-auth/decisions.json`](../conformance/registry-auth/decisions.json), which the
registry's tests run.

Seeding (`Seeding:Directory`) is a server-local bootstrap and is not subject to token checks: only people who can configure the
registry process can use it.

## Development bypass

`Auth:Mode=Disabled` turns authentication off so a laptop registry needs no identity provider. It is explicit, logged as a
warning at startup, and **refused when `ASPNETCORE_ENVIRONMENT` is `Production`** (the default for a deployed ASP.NET container).
The repository's `docker-compose.yml` sets `Development` and `Disabled` for the local demo; do not copy that to anything shared.

## Clients

| Client | How to give it a token |
| --- | --- |
| .NET SDK | `Messaging:ContractRegistry:Token` (configuration or environment), or `options.ContractRegistryToken`, or `options.UseContractRegistryTokenProvider(ct => ...)` |
| Python | `Messaging(..., registry_token="..." or a callable / async callable)` |
| TypeScript | `new Messaging({ ..., registryToken: "..." or () => token })` |
| `polytransit-contracts` | environment `POLYTRANSIT_REGISTRY_TOKEN`, or `--token-file PATH`. There is deliberately no `--token` option |

Surrounding whitespace (a mounted secret's trailing newline) is trimmed; a token with interior whitespace or non-ASCII characters is rejected with a message that never contains it.
A provider or callable is asked before **every** request, so a rotated token is used without restarting the service. An SDK service
needs only `contracts:read` for the namespaces it uses. A CI job that publishes needs `contracts:publish` (and `contracts:read` for
`compatibility`) for its namespaces. A `401` or `403` at startup fails with a clear, non-retried error that never contains the token.

## Request limits

Schemas are untrusted input. Measured on 2026-12-19 with the in-process registry (`Auth:Mode=Disabled`, in-memory store; the numbers show orders of magnitude, not a benchmark), before limits were added:

| Input | Observed before | Now |
| --- | --- | --- |
| Body of 1, 5, 25 and 40 MB (one long description) | accepted (Kestrel's own default is 30 MB; the test server had none) | `413` above `Registry__Limits__MaxBodyBytes` (default 1 MiB) |
| 50,000 properties (1.3 MB) | accepted after about 4.7 s of CPU in the meta-schema validation | `400` above `Registry__Limits__MaxSchemaNodes` (default 20,000 JSON values), before validation runs |
| `enum` of 100,000 numbers | accepted, about 0.3 s | `400` (over the node limit) |
| Nesting of 60 levels or more | `400` (System.Text.Json's maximum depth of 64) | unchanged |
| `$ref` to itself, a chain of 2,000 `$ref`s, a remote `$ref`, a catastrophic `pattern` | accepted, about 0 to 0.1 s: the registry validates a schema against the meta-schema and never follows references or evaluates a pattern | unchanged. A consumer's own validator may follow a remote `$ref`; contracts should not use one |
| Name of 100,000 characters | accepted | `400` above 200 characters (versions: 50), when registering |
| Name with `..`, `/`, `\`, a NUL or capitals | `400` (the name pattern is `^[a-z][a-z0-9-]*(\.[a-z][a-z0-9-]*)+$`) | unchanged; a name is never used as a file name |
| 200 concurrent registrations | all `201`, about 25 ms (registrations are serialized by one lock) | unchanged |

Settings: `Registry__Limits__MaxBodyBytes` and `Registry__Limits__MaxSchemaNodes` (positive integers; an invalid value fails startup). The body limit is checked from `Content-Length` before the body is read and, for a chunked body, by the server's own limit. The tests are `RegistryLimitsTests` in `dotnet/tests/PolyTransit.ContractRegistry.Tests`; run them with `dotnet test dotnet/tests/PolyTransit.ContractRegistry.Tests --filter RegistryLimitsTests`. Not measured: a real Kestrel under many parallel large bodies (put a proxy with its own limit and rate limiting in front, as the secure deployment list says).

## Secure deployment

* **TLS.** The registry speaks plain HTTP and expects TLS to be terminated in front of it (reverse proxy, ingress or service mesh).
  Never send tokens over plain HTTP outside a loopback or a private mesh. Keep `RequireHttpsMetadata` on.
* **Short-lived tokens, rotation.** Issue access tokens that live minutes to an hour from your identity provider and let SDKs fetch
  a fresh one through a provider. With `Authority`, signing keys rotate through the provider. With a `SymmetricKey`, rotate by
  deploying a new key and re-issuing tokens, and expect a brief window where old tokens fail with `401`.
* **Least privilege.** Services read only; only the pipeline that releases a namespace's contracts holds `contracts:publish` for it;
  `contracts:manage` is for break-glass administration.
* **Secrets.** Keep keys and tokens in your platform's secret store, not in images, source control or `appsettings` files committed
  to the repository. Prefer environment variables (`Auth__Jwt__SymmetricKey`) or mounted secrets.
* **Redaction.** The registry and the SDKs never log or return tokens or the `Authorization` header, and error responses never echo
  them. Keep your own proxy and CI logging from recording request headers.
* **Network.** Even with authentication, do not expose the registry to the internet; put it behind your private network or gateway.
* **Persistence and scale.** The registry stores contracts in SQLite and serializes registrations in one process; run a single
  instance.
