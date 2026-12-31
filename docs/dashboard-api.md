# Operations dashboard API: configuration and security

`dotnet/src/PolyTransit.Dashboard.Api` is the host behind the operations dashboard (US-008). It signs operators in through your OpenID Connect provider, enforces roles on the server, and reaches brokers only through the failed-message facade (`PolyTransit.Dashboard.Providers`). The browser holds one opaque cookie: no access token, no ID token, no broker credential. It is an application, not a published package.

This page covers what exists today: sign-in, roles, environment scoping and request protection. The audit store (US-009) is in `docs/dashboard-audit.md`. The browser app and the Overview endpoint (US-010) are in `docs/dashboard-web.md`. The failed-message list, replay, repair and contract endpoints are later stories.

## Start-up is fail-closed

There is no default for anything that decides who may do what. A missing or malformed setting stops the host and the message **names the setting, never its value**. A destination that does not fit its provider (for example a RabbitMQ queue that does not end in `._error` or `._invalid`) stops it too. No broker is contacted at start-up.

Secrets come from environment variables or mounted secret files, never from files in the repository. Setting `DASHBOARD_SECRETS_DIR` adds a folder of one-file-per-setting secrets (file name = setting name with `__` for `:`).

## Settings

| Setting | Meaning |
| --- | --- |
| `Dashboard:Auth:Authority` | **Required.** The OIDC issuer URL. Must be `https` unless `RequireHttpsMetadata` is `false` (local development only) |
| `Dashboard:Auth:ClientId`, `ClientSecret` | **Required.** The confidential client registered for the dashboard (authorization code with PKCE) |
| `Dashboard:Auth:RoleClaim` | **Required, no default.** The claim that carries the user's groups or roles (for example `groups`), read from the ID token or, if absent there, from user info |
| `Dashboard:Auth:RoleMap:<role>` | **Required.** A list of provider values that grant each dashboard role. Exact, case-sensitive match |
| `Dashboard:Auth:Scopes` | Default `openid profile`; must include `openid`. Add `offline_access` if your provider needs it to issue a refresh token |
| `Dashboard:Auth:SessionLifetime` | Default `08:00:00` (5 minutes to 24 hours). An absolute lifetime: activity does not extend it |
| `Dashboard:Auth:RoleRefreshInterval` | Default `00:05:00` (1 second to 1 hour). How often roles are re-read from the provider |
| `Dashboard:Limits:MaxBodyBytes` | Default 65536. Larger requests get 413 before anything else runs |
| `Dashboard:Limits:RequestsPerMinute` | Default 120 per signed-in user (per client address before sign-in). Over it: 429 |
| `Dashboard:TrustForwardedHeaders` | Default `false`. Set `true` only behind a TLS-terminating proxy; then `Dashboard:TrustedProxies` is required and `X-Forwarded-For`/`X-Forwarded-Proto` are honoured from those addresses only |
| `Dashboard:TrustedProxies:0…` | IP addresses of the proxies to trust. Required when `TrustForwardedHeaders` is `true`; each must be a valid IP address |
| `Dashboard:Audit:*` | **Required.** The audit store: two database logins, a retention period and encryption keys. See `docs/dashboard-audit.md` |
| `Dashboard:Environments:<n>:Name` | **Required.** Lower-case letters, digits and hyphens |
| `Dashboard:Environments:<n>:Roles` | Optional list of dashboard roles that may see the environment. Empty: every reader |
| `Dashboard:Environments:<n>:Providers:<m>:Type` | `rabbitmq`, `azureservicebus` or `awssnssqs` |
| `...:AllowReplay` | Default `false`: a read-only identity. Set `true` only for an environment whose broker identity may replay |
| `...:Destinations:<k>` | The allowlist: `Id`, `Kind` (`event` or `command`), `Source` (default `consumerParking`), and `Queue` (RabbitMQ) or `Contract` and `Application` (cloud) |
| `Dashboard:Environments:<n>:Registry:BaseUrl` | Optional. The Contract Registry for this environment (US-011), an `https` URL with no credentials, query or fragment. Without it the environment has no contract views |
| `...:Registry:Token` | The dashboard's own registry credential, a bearer token (a JWT with the scopes `contracts:read` and, to publish, `contracts:publish`, and the namespaces needed). A secret: from the environment or a mounted secret, never from a file in the repository. Sent only to `BaseUrl`; redirects are never followed |
| `...:Registry:AllowInsecureHttp` | Default `false`. `http` addresses are refused because the token travels with every request; `true` is for local development only |
| `...:Registry:Timeout` | Default `00:00:15` (1 second to 2 minutes), for each call to the registry |
| `Dashboard:Environments:<n>:RedactPaths:<k>` | Optional list of JSON paths whose values are replaced by `[redacted]` in a revealed payload (US-012), such as `$.card.number` or `$.items[*].secret`. A property name (matched without regard to case), `*` (any property or array element) and `[*]`; a name reaching an array applies to each element. **None by default**: nothing is assumed to be sensitive, so list your own. A property name may hold any character except `.`, `[`, `]`, `*` and control characters (so `$.card number` and `$.$secret` work); `$[*].x` is for a payload whose root is an array. Anything else (`$..x`, `a[0]`, an empty segment) fails start-up naming the setting, so a rule that would not match is never silently accepted |
| `...:AmqpUri` / `ConnectionString` or `FullyQualifiedNamespace` / `Region`, `ServiceUrl`, `NamePrefix`, `SubscriptionDeadLetterQueue` | The provider's connection. Azure uses the connection string or, with a namespace, the default Azure credential. AWS uses the default credential chain |

```json
{
  "Dashboard": {
    "Auth": {
      "Authority": "https://login.example.com",
      "ClientId": "polytransit-dashboard",
      "RoleClaim": "groups",
      "RoleMap": { "viewer": ["ops-viewers"], "replayer": ["ops-replayers"], "contract-publisher": ["ops-publishers"] }
    },
    "Environments": [
      { "Name": "prod", "Providers": [ { "Type": "rabbitmq", "Destinations": [ { "Id": "billing-error", "Kind": "event", "Queue": "billing.OrderPlaced._error" } ] } ] }
    ]
  }
}
```

`ClientSecret` and `AmqpUri` come from the environment (`Dashboard__Auth__ClientSecret`, ...), not from this file.

## Contracts and the registry (US-011)

`GET /api/environments/{environment}/contracts` (list, `?q=` name or version, `?namespace=`), `.../contracts/{name}/{version}`, `.../contracts/{name}/changes` need the `read` policy. `POST .../contracts/preview` and `POST .../contracts` need `contract-publisher`, which no other role implies, and a refusal is recorded as a denied `contract-publish`. Publishing first records its intent in the audit store (no record, no publish: 503), re-runs the registry's checks, compares the hash with the preview, then writes once. The audit record names the actor, the environment, `name:version` and the result (`accepted`, `rejected`, `failed` or `unknown`) with a fixed code, never the registry's words. A write whose answer never arrives is `unknown`, never `failed`, and is not cancelled when the browser goes away.

The host calls the registry with the environment's own token. Names and versions are validated against the contract-identity rules before they are placed in a request path; answers are read within 16 MiB and the configured timeout; a registry 401 is reported to the browser as 502 (a 401 would sign the user out), a 403 as the dashboard's own limit, and an answer for a different contract than the one asked for is not believed.

## Failed messages (US-012)

`GET /api/environments/{environment}/failed` (`read`) looks at the configured failure destinations and returns a page of messages with no payload field, a `nextToken`, and a `scan` object: how many messages were examined, whether the list may be incomplete, and per destination what was found or why it could not be read (a destination the identity may not read is reported beside the ones that loaded; the words are the dashboard's, never the broker's). Filters: `provider`, `destination`, `application`, `contract`, `stage` (`consumerProcessing`, `validation`, `forwarding`, `publishToSubscription`, `unknown`), `source`, `messageId` (an exact lookup inside this environment's configured destinations only), `pageSize` (1 to 200, default 50).

- **Bounded.** One look examines at most 200 messages per destination and 500 in all; destinations after that are reported as not examined, never as empty. The admin libraries have no paging token, so the host keeps the result of a look (headers only, never a payload) for two minutes, per user, at most four per user and 200 in all, and `nextToken` is a cursor into it. Later pages read that snapshot and do not touch the brokers again. A cursor that is expired, made up, another user's or another environment's is the same `400 snapshot-expired`.
- **Looking has a side effect on two brokers**: SQS has no peek (messages are received and released: the receive count rises and they are hidden for a moment) and RabbitMQ has none either (messages are fetched and requeued). Azure peeks. Inspection never deletes or settles anything. The web app asks the operator to acknowledge this before the first look in a session; that prompt is a browser-side courtesy, and the API itself does not require it (any authenticated reader can call it). Use a rate limit at the gateway if that matters.
- `GET .../failed/{provider}/{destination}?messageId=` (`read`) is one message, still without its payload, with whether its contract version is registered in the environment's registry (`registered`, `not-registered`, `unknown`, `registry-not-configured` or `no-contract`). A message that is no longer there (replayed by someone else) is 404.
- `POST .../failed/{provider}/{destination}/reveal?messageId=` needs **`payload-reader`** (no other role implies it; a refusal is recorded as a denied `payload-reveal`). The intent is recorded first (no record, no read: 503); then that one message's payload is read, redacted, and the outcome recorded **before** the payload is sent (if the outcome cannot be recorded, nothing is sent). The audit record names the message and the number of values redacted, never any content. A payload that cannot be redacted with confidence is **withheld** (`409 payload-withheld`) rather than shown raw: with any `RedactPaths` configured, that means text that is not JSON, JSON nested deeper than 64 levels, or a payload with a repeated property name. A payload over 1 MiB is refused, not cut. Without `RedactPaths` the payload is shown as it was sent, and the answer says so.
- A message id is sent in the query (`?messageId=`), not the path, because an id may hold a slash.
- **Redaction is on the server**, so the browser never receives the original. It is applied to the payload and to diagnostics that are one JSON document. **Free text is for `payload-reader` only:** the reason, the description and any diagnostics that are not a single JSON document (for example `Handler failed: {...}`) can quote message content and JSON paths cannot describe them, so a reader without `payload-reader` gets `null` for them and `textWithheld: true` (in the list and in the detail). A `payload-reader` sees them as the consumer wrote them, not redacted and not audited; consumers should still not put secrets in exception messages. Reasons and diagnostics longer than a few thousand characters are cut (and marked).
- No payload is written to a log, a list response or the browser's cache; every `/api` answer is `no-store`.

## Roles

`viewer`, `payload-reader`, `replayer`, `repairer`, `contract-publisher`, `audit-reader`. **No role implies another.** The policy `read` (list, count and inspect without payloads) is met by `viewer`, `payload-reader`, `replayer` or `repairer`; contract publishing and audit reading do not imply it. A user who signs in with no mapped role gets a session and 403 everywhere.

## What the browser can and cannot do

- `GET /auth/login?returnUrl=/path` starts sign-in. Only a path on this host is followed afterwards; anything else becomes `/`. A failed or denied sign-in creates no session and redirects to `/?signin=failed` without saying why.
- The session cookie is `__Host-dashboard-session`: `HttpOnly`, `Secure`, `SameSite=Strict`, no domain. It holds a random key. The ticket (identity, roles, tokens) lives on the server.
- An unauthenticated request to `/api` is a plain **401**; the page decides where to go. An endpoint with no explicit policy still needs a signed-in user.
- `GET /api/session` returns the user, roles, the environments the user may see, what each provider allows, and a CSRF token. Every state-changing request must send that token in `X-CSRF-TOKEN`, or it gets 403. The token is bound to the signed-in subject, not to the roles, so a role change at a refresh does not invalidate it.
- `POST /auth/logout` ends the dashboard session. The provider's own session is not touched (single sign-out is later).
- An environment or destination that is not configured, has an invalid name or is not visible to the caller is **404** with an empty body, so existence is not revealed.
- Every response carries a Content-Security-Policy without inline script or eval, `frame-ancestors 'none'`, `nosniff`, `X-Frame-Options: DENY` and `Referrer-Policy: no-referrer`; `/api` and `/auth` are `no-store`. There is no CORS.

## Roles stay current, and fail closed

Every `RoleRefreshInterval` the host asks the provider (user info, using the session's access token, renewed with the refresh token when it is about to expire) who this is and what they hold. If user info does not carry the role claim, the host reads it from the ID token that the refresh grant returns; if neither has it, the session ends rather than carrying on with no roles. Concurrent requests share one refresh per session (providers that rotate refresh tokens accept each one once). A refresh never extends the session: `SessionLifetime` is absolute, counted from sign-in. A role taken away stops working at the next refresh. **If the roles cannot be confirmed (the provider is unreachable, the token was revoked, the subject changed, no refresh token exists) the session ends** and the user signs in again. A provider outage therefore signs everyone out at their next refresh; that is deliberate.

## Limits of this release

- **Sessions are in memory, for one instance.** A restart signs everyone out and a second instance does not share sessions. Run one instance until a shared store exists.
- ASP.NET Core data protection keys are not persisted by this host. Persist them (a shared key ring) if you run more than one instance or want cookies and CSRF tokens to survive a restart.
- The host must be served over HTTPS (the cookies are `Secure`). Behind a TLS-terminating proxy set `Dashboard:TrustForwardedHeaders` and `Dashboard:TrustedProxies` so the sign-in callback address is `https`.
- The audit store (US-009) is in place (`docs/dashboard-audit.md`). Contract publishes (US-011) and payload reveals (US-012) write to it; replay and repair (US-013, US-014) will.
- A look at the failure destinations is not cached beyond its snapshot, and an operator can start many: the per-user rate limit is what bounds that. On SQS each look hides messages briefly, so keep the operators who may reveal and replay few.
- The browser-side checks (what is in local and session storage) are not covered by an automated browser test; the tests check cookies, headers and bodies.

Tests: `dotnet/tests/PolyTransit.Dashboard.Api.Tests`. They run the real sign-in flow (authorization code with PKCE, token exchange, user info, refresh) against a small in-process identity provider; no external service is needed.
