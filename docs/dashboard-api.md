# Operations dashboard API: configuration and security

`dotnet/src/PolyTransit.Dashboard.Api` is the host behind the operations dashboard (US-008). It signs operators in through your OpenID Connect provider, enforces roles on the server, and reaches brokers only through the failed-message facade (`PolyTransit.Dashboard.Providers`). The browser holds one opaque cookie: no access token, no ID token, no broker credential. It is an application, not a published package.

To run it in a container (the image, a development stack and the production notes) see `docs/dashboard-docker.md`. This page covers what exists today: sign-in, roles, environment scoping and request protection. The audit store (US-009) is in `docs/dashboard-audit.md`. The browser app and the Overview endpoint (US-010) are in `docs/dashboard-web.md`. The failed-message list, replay, repair and contract endpoints are later stories.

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
| `Dashboard:Environments:<n>:ReplayBatchLimit` | The most messages one replay request may name (US-013): a whole number from 1 to 200, **default 50**. A request over it is refused as a whole (400 `batch-too-large`) and nothing is replayed or previewed. Anything else fails start-up naming the setting |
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

## Replay (US-013)

Only **`replayer`** may preview or replay (a `viewer` or `payload-reader` gets 403, recorded as a denied `replay-dry-run` or `replay-execute`). The request names ids, never an address: the destination is a configured destination id in the path, and anything else (a queue name, a topic, an URL) is `400 invalid-destination`. Providers' own admin operations do the work (to the failed consumer only, the message id kept, the original settled only after the copy was accepted, replay metadata appended): the dashboard adds no replay logic of its own.

- `POST /api/environments/{env}/failed/{provider}/{destination}/replay/preview` with `{ "messageIds": [...] }`: a dry run. It lists every id with what would happen, where it would go (the exact target) and warnings, and settles nothing. Audited as `replay-dry-run` (result `dry-run`).
- `POST .../replay` with `{ "messageIds": [...], "acknowledgeValidation": true|false }`: a live replay. It answers `202` with a `runId` at once and runs in the background. Audited as `replay-execute`.
- `GET /api/environments/{env}/replay-runs/{runId}` (`replayer`): `state` `running` or `finished`; when finished, one item per id with an `outcome`, the fixed-wording `detail` and `warnings`, plus `incomplete`, `cancelled`, `auditRecorded` and a `duplicateWarning` when any send is `unknown`. A run is found only by the person who started it, in the environment it ran in (anything else is an empty 404). The provider reports at the end of the batch, so a running replay has no items yet.
- `POST .../replay-runs/{runId}/cancel` (`replayer`): stops the run **between messages**; a send that has started is never interrupted. Messages already replayed stay replayed; the rest are `incomplete`. Cancelling a finished run changes nothing.

Rules, in the order they are applied:
1. The whole request is checked first: at least one id, no more than `ReplayBatchLimit`, each id plain text of at most 256 characters, none repeated, a configured destination. A failure is a 400 and nothing is recorded or read.
2. A destination whose replay capability is not allowed (for instance a failure source that is not a consumer parking queue, or a missing permission) is `409 replay-not-available` with the reason, before any broker call.
3. The intent goes on the audit trail before the first broker call. If it cannot be recorded, nothing is read or replayed (503).
4. The failure stage of each id is read (no payloads). A message that failed at the **validation** stage will fail again: a live replay that includes one is refused with `409 acknowledgement-required` (naming the ids, audited `rejected`) unless the request says `acknowledgeValidation: true`. The preview reports `requiresAcknowledgement` and the warning on each such message. **Only an id this check found is ever sent** (in a preview or a live replay): one it did not return (gone, or held by another reader at that moment) is reported `incomplete` ("not found when the failure destination was checked") and left alone, so a message cannot be sent without its stage, and so its warning, being known.
5. One person has at most one live replay per destination at a time (`409 replay-in-progress`), and the process at most 20 (`503 replay-busy`). Two operators replaying the same message rely on the broker's own lock: one is `replayed`, the other `skippedLocked` or `notFound`, and it is replayed at most once.

Outcomes, per message: `replayed`, `skippedLocked` (held by someone else), `notFound` (no longer there: perhaps already replayed), `unreplayable`, `failed` (the broker refused the copy; the original is still where it was), `incomplete` (not reached, or cancelled) and `unknown` (the send timed out: the original was **not** settled and a duplicate is possible, consumers deduplicate by message id). Words are fixed by the host; broker text never reaches a response. A refused permission or unsupported operation stops the batch before anything changes and shows as `failed` for every id.

The audit record is one action per request: actor, environment, provider, destination, the ids, and one outcome per id (a request refused as a whole records `not-attempted` for each id, and `acknowledgement-required` for the validation ones). Its result is the worst outcome first: `unknown`, then `failed`, then `accepted` (at least one replayed), otherwise `rejected`; a run that stopped on a failure is `failed` even if it replayed some messages first. A send that timed out is `unknown` with every provider (RabbitMQ, Azure Service Bus and AWS SNS/SQS), and the admin reports name the message whose copy was not accepted (`FailedMessageId`, `OutcomeUnknown`). A cancelled run says so in its detail. If the outcome cannot be written after the replay ran, the run says `auditRecorded: false` and the intent stays on the trail without a result.

**Runs live in this process's memory** (15 minutes after they finish, at most 200 kept). A restart forgets them: the audit trail and the failure destination are the record. They also mean one host instance, as sessions do.

## Repair and repost (US-014)

A `payload-reader` who is also a **`repairer`** may repair one message: correct its payload and send it again as a **new message**. **Both roles are required** (policy `repair`; either alone is 403, recorded as a denied `repair` or `payload-reveal`), because the operator reads the payload and the host reads it again to build the copy. No other role implies it.

- `POST /api/environments/{env}/failed/{provider}/{destination}/repair/check` with `{ "originalMessageId", "contractVersion", "payload" }`: validates the edited payload and changes nothing. Audited as a `payload-reveal` ("repair-check") because it reads the original.
- `POST .../repair` with the same body plus `"idempotencyKey"` (8 to 128 characters): sends. Audited as `repair` before the first broker call, with the SHA-256 of the original and of the final payload and the **diff, stored encrypted** (read it through `GET /api/audit/{id}?includeRepairDiff=true`, which is itself recorded).

What the host decides, not the browser:
- The **contract name is the original's**; the operator chooses only the **version**, and there is no default. The schema comes from the Contract Registry (`409 repair-needs-registry` when none is configured for the environment). The final payload must satisfy that schema (`422 payload-invalid-for-contract` with `validationErrors [{path, message}]`). A payload identical to the original is `422 no-change`.
- The host reads the original with its payload itself and **restores any `[redacted]` value the operator left alone** (from `RedactPaths`), so redaction never corrupts a repair. A value is restored only where the original was redacted at the same property or the same position of a list **of the same length**; a `[redacted]` marker anywhere else (an item moved, added or removed in a list, a marker typed by hand) is refused (`422 redaction-misplaced`) because the host cannot know what it stood for. A validation message that would quote a restored value is replaced by fixed wording, so the check cannot be used to read a value the operator may not see. The payload is taken as the text the browser sent, so a number keeps its digits. The diff shown to the operator compares the redacted original with the edit; the diff in the audit compares the true original with the final payload.
- The copy has a new `x-message-id` (derived from the idempotency key), the chosen `x-contract-version`, the original's correlation, causation, trace and source, and **no replay metadata**. It goes to the consumer that failed only (the same target a replay uses: the Azure target-application property, the AWS source queue, or RabbitMQ `x-original-queue`), and the original is **settled only after the copy was accepted**.
- **Idempotency.** The same key with the same content, repeated after a lost answer, returns the first answer (`Idempotent-Replay: true`) and sends once; a concurrent duplicate waits for it; the same key with different content is `409 idempotency-key-reused`. A key whose send was refused before anything was sent, or whose copy the broker rejected (the original is where it was), is freed for a retry. The ledger lives in this process's memory (at most 1000 entries, kept for an hour), so after a restart a key is new; the new id stays the same for the same key, and the broker-side message id deduplication of consumers is the backstop.

A failure that may come after the send started (the provider call failed for any reason other than a refused permission, a missing entity or an unsupported operation, or a request cancelled by something other than the browser leaving) is reported as `unknown` and **keeps the key**: the copy may exist. If the copy was accepted but the broker did not confirm that the original was removed, the result is `accepted` with `originalSettled: false` and a duplicate warning. The copy never carries the original's replay history (`x-replay-count`, `x-replayed-at`, `x-replayed-from`). For RabbitMQ the target shown is the queue the message names in `x-original-queue`, which is where the send goes.

Result of a send (`200`): `outcome` `accepted`, `rejected` (the broker refused the copy; the original is where it was) or `unknown` (a timeout: the original was **not** settled and a duplicate is possible), with `newMessageId`, `target`, fixed-wording `detail`, `originalSettled`, `duplicateWarning` and `auditRecorded`.

Refusals (fixed wording, nothing sent): `400` `invalid-message-id`, `contract-version-required`, `invalid-contract-version`, `payload-required`, `payload-invalid`, `idempotency-key-required`, `invalid-destination`; `413 payload-too-large` (an edited payload is limited to 56 KiB, inside the request body limit of 64 KiB by default; the web app says so before it asks); `409` `repair-not-available` (the destination does not support it: as with replay, only consumer parking queues do), `repair-needs-registry`, `original-not-found`, `payload-unavailable`, `payload-withheld`, `payload-not-json` (only JSON payloads can be repaired), `contract-unknown`, `contract-version-not-found`, `schema-type-unsupported`, `contract-schema-unusable`, `idempotency-key-reused`; `422` above and `redaction-misplaced`; `502 registry-unavailable`; `503` `repair-busy` or audit unavailable.

## Queue metrics (US-015)

Optional, advisory figures about the failure queues from the broker's own monitoring, next to (never merged with) the exact failed-message counts. `GET /api/environments/{env}/metrics` (any reader; `?refresh=true` is honoured after 10 seconds) answers one entry per configured source: `name`, `type`, `status` (`ok` or `unavailable`), `freshnessLimitSeconds`, the oldest `asOf`, a fixed-wording `error` when unavailable, and one `metrics` entry per failure destination with `depth`, `inFlight`, `ratePerSecond` (each `null` when the source does not give it: there is no zero to show), `asOf` (the time of the data point, not of the request; for RabbitMQ the time it was read) and `stale` (older than the source's freshness limit). An environment with no source has `sources: []`: the page says "not configured". The answer is shared for 30 seconds, each source is bounded by its own timeout and contained (one that fails or is slow shows as unavailable and touches nothing else), and a failure never blocks, gates or changes a failed-message operation. The metric request reads no message.

Sources are configured per environment under `Dashboard:Environments:N:Metrics:M` (at most 8, a unique `Name` each). Each has its **own read-only identity**, separate from anything that replays or repairs; the settings never reach a response or a log.

| Type | Settings | Default freshness limit | Permissions the identity needs (and nothing else) |
|---|---|---|---|
| `rabbitmqmanagement` | `BaseUrl` (https), `Username`, `Password`, `Vhost` (default `/`) | 1 minute | A user with the `monitoring` tag and **read** permission on the queues. No configure or write permission. The API is called with `GET /api/queues/{vhost}/{queue}`. |
| `azuremonitor` | `ResourceId` of the Service Bus namespace; `BaseUrl` only for a sovereign cloud | 5 minutes | The built-in **Monitoring Reader** role on the namespace. It is a control-plane read role: it carries no Service Bus data role, so it cannot send, receive or delete. Uses the host's `DefaultAzureCredential` (a managed identity in Azure). |
| `cloudwatch` | `Region` (or `ServiceUrl` for a test endpoint) | 5 minutes | `cloudwatch:GetMetricData` only (not `sqs:*`). Uses the AWS default credential chain of the host. |

`FreshnessLimit` (10 seconds to 1 day) and `Timeout` (1 to 60 seconds, default 10) can be set per source. Azure Monitor and CloudWatch publish with a delay of a minute or more, so their limit is 5 minutes; a figure older than its limit is marked stale, and the age is always that of the data point. What each source reports: RabbitMQ the messages ready (`depth`), unacknowledged (`inFlight`) and the published rate; Azure Monitor `DeadletteredMessages` of the queue, or of the subscription (filtered by the `EntityName` value `topic|subscription`, so an application that subscribes to several topics gets a figure per topic; `depth` only; a transfer dead-letter queue has no separate metric and gets no figure). The Azure `EntityName` format and the token audience were written from Azure's documentation and have **not been checked against a live namespace**: if the figures are missing in your environment, check the dimension values in Azure Monitor first. The audience of the token follows `BaseUrl` (so a sovereign cloud works). A RabbitMQ figure's time is the time it was read, because the management API gives no sample time; a single queue that cannot be read makes that source unavailable rather than showing a partial list; CloudWatch `ApproximateNumberOfMessagesVisible` (`depth`) and `...NotVisible` (`inFlight`) of the parking queues.

Certificates are always validated, and a credential is never sent over plain http (`AllowInsecureHttp` is for local development only, and a redirect is never followed). An untrusted certificate is reported as `certificateNotTrusted` with its own wording, never skipped. Limits: a response over 1 MiB is refused, at most 100 queues are read per source (50 for Azure Monitor, one request each).

## Roles

`viewer`, `payload-reader`, `replayer`, `repairer`, `contract-publisher`, `audit-reader`. **No role implies another.** The policy `read` (list, count and inspect without payloads) is met by `viewer`, `payload-reader`, `replayer` or `repairer`; contract publishing and audit reading do not imply it. Repairing a message needs **both** `repairer` and `payload-reader`. A user who signs in with no mapped role gets a session and 403 everywhere.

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
- The audit store (US-009) is in place (`docs/dashboard-audit.md`). Contract publishes (US-011), payload reveals (US-012) and replays (US-013) write to it; repair (US-014) will.
- A look at the failure destinations is not cached beyond its snapshot, and an operator can start many: the per-user rate limit is what bounds that. On SQS each look hides messages briefly, so keep the operators who may reveal and replay few.
- The browser-side checks are covered by one end-to-end test in a real browser (`dotnet/tests/PolyTransit.Dashboard.E2ETests`, US-016): after a sign-in, a payload reveal and a replay, local and session storage are empty and the session cookie is `HttpOnly`, `Secure` and `SameSite=Strict`. The other tests check cookies, headers and bodies.

Tests: `dotnet/tests/PolyTransit.Dashboard.Api.Tests`. They run the real sign-in flow (authorization code with PKCE, token exchange, user info, refresh) against a small in-process identity provider; no external service is needed.

Browser end-to-end test (US-016): `dotnet/tests/PolyTransit.Dashboard.E2ETests` drives Chromium (Playwright) through sign-in, Overview, failed-message detail, payload reveal, replay and sign-out against the real host and a real RabbitMQ. It is not in `PolyTransit.slnx` because it needs the built web app and a browser; CI job `dashboard-e2e` builds the web app, installs the browser and runs it. Locally: `npm ci && npm run build` in `dashboard/web`, then `dotnet build` the project, install the browser with `./.playwright/node/linux-x64/node ./.playwright/package/cli.js install chromium` from its `bin/<Configuration>/net10.0` folder, and `dotnet test` it.

Cross-transport behaviour of the facade (US-016) is tested in `dotnet/tests/PolyTransit.IntegrationTests/DashboardConformanceTests.cs` against a real RabbitMQ, LocalStack and the Service Bus emulator (see `docs/failed-messages-design.md`). No payload text reaches the logs through a reveal, a repair check, a refused edit or a repair send (`FailedMessageTests`, `RepairTests`). CI also scans the repository history for secrets and the host's NuGet packages for known vulnerabilities (job `dashboard-security-scans`; fixtures that look like credentials on purpose are listed with a reason in `.gitleaks.toml`).
