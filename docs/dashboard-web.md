# Operations dashboard web app

`dashboard/web` is the browser app of the operations dashboard (US-010): React, TypeScript and Tailwind, built with Vite. It is not a separate server. The build writes into the web root of `PolyTransit.Dashboard.Api` (`dotnet/src/PolyTransit.Dashboard.Api/wwwroot`, ignored by git) and the host serves it from the same origin as the API, so there is no CORS and the session cookie stays host-only. The host, sign-in and settings are in `docs/dashboard-api.md`.

## What it shows

After sign-in the **Overview** shows, for the selected environment, one card per configured provider (RabbitMQ, Azure Service Bus, AWS SNS/SQS):

- **Health** of the provider: healthy, degraded (some stage could not be read), unavailable (none could) or not checked. It means "the count calls answered"; there is no separate broker ping.
- **Three failure stages, never merged:** consumer parking queues, Azure transfer dead letters, and SNS subscription-delivery DLQs. Each is a count, **not supported here** (with the provider's reason), **none configured**, or **could not be read**. A stage with no number is never shown as zero.
- **Every count carries its quality**, in the same place: *Exact* (the broker's own number), *Approximate* (a broker estimate, such as SQS attributes) or *Bounded scan (at least)*, shown as "at least 9". Hover, keyboard focus or a click shows the method and the time it was sampled; Escape closes it.
- **When the figures were taken**, and a Refresh button. The server shares one answer per environment for 15 seconds, so many readers do not multiply broker calls; the page refreshes itself every 30 seconds. The Refresh button asks for new figures (`?refresh=true`), which the host honours when the shared answer is more than five seconds old, so a stream of refreshes still cannot multiply broker calls; the time shown is when the figures were taken.

The oldest failure is not shown: finding it means reading messages, which the Overview does not do.

The environment switcher lists only the environments `/api/session` returns. An address for any other environment is "not available to you" and the app does not ask the API about it.

## Contracts (US-011)

**Contracts** shows the environment's Contract Registry, read through the registry's own HTTP API with the dashboard's credential (never the signed-in user's, and never the registry's storage).

- **List:** every contract with its versions in numeric order (1.9 before 1.10), searchable by name or version and filterable by namespace (the part of the name before the first dot). The list carries no schemas.
- **A version:** its schema and an example built from it (as text), schema type and version, content hash, what changed since the version before, and the registry's **compatibility result against that version** with every finding, in words (Compatible, Incompatible, Could not be decided), not colour alone. A link leads to the failed messages for the contract. The registry reports no publisher or publication date, so none is shown.
- **Publish a new version** (role `contract-publisher`, offered only to it; the host refuses everyone else with 403 and records the refusal). Name, version and a schema (pasted or loaded from a file). **Check with the registry** runs everything the registry would check with nothing stored: validity, immutability and the compatibility with the highest earlier version. Only then is **Confirm and publish** offered, and it sends the content hash of the check, so what is published is exactly what was checked; changing any field discards the check. An incompatible schema, a version number that exists with other content, or an invalid schema shows the reasons and offers no way to publish. The dashboard blocks on an **incompatible** result **even when the registry itself is set to `none`** (its default), because the operator should be told before they confirm; to publish a deliberately breaking change use the registry's own API. A contract identical to a published one is "already published": nothing to do. If the registry never answers a publish, the page says the outcome is **not known** and to check the catalog before trying again.
- **Inert text:** schemas, examples and the registry's messages are rendered as text in `<pre>` and list items. Markup in them is characters on screen.
- **A registry that cannot be reached** shows an error and none of what was shown before. A registry that answers 401 to the dashboard's own token shows "renew the credential", never a sign-out: the user's session is fine.

An environment with no `Registry` section shows "no contract registry is configured" and offers nothing.

## Failed messages (US-012)

**Failed messages** looks at the environment's configured failure destinations (consumer parking queues, Azure transfer dead letters, SNS subscription-delivery DLQs) and shows them in one shape, with the failure stage and source in words (a stage that cannot be told is **Unknown**, never guessed) and **Not reported** for anything the broker did not give.

- **Looking is a deliberate act.** The page does nothing until you press **Search** (and on first opening), because on SQS and RabbitMQ looking touches the messages. Before the first look at either in a session a notice says what it does (SQS receives and releases, raising the receive count and hiding the message briefly; RabbitMQ takes the message and puts it back) and asks you to continue. It is remembered in memory for the session, so a reload asks again. The page never looks again by itself, not even when the window gets focus.
- **Filters:** provider, destination, failure stage, contract, application and an exact message id (searched only in this environment's destinations). They are kept in the address, so a link or a reload opens the same search; the link from a contract page opens it filtered by that contract. **Load more** continues the same look.
- **A list that is not the whole story says so:** how many messages were examined, that the scan stopped at its limit (200 per destination, 500 in all), which destination could not be read and why (it does not hide the others), and which were not reached.
- **One message** shows what failed, the diagnostics, the contract (linked to the catalog when that version is registered, with a plain sentence when it is not or there is no registry), the correlation ids, the replay history and where it is. A message that was replayed by someone else meanwhile is "no longer in the failure destination", not an error.
- **The payload is hidden.** Only a `payload-reader` is offered **Reveal payload**; everyone else is told the role is needed. Revealing is its own request, recorded in the audit log with the person's name and the message id, for that one message; the sensitive values the environment configures (`RedactPaths`) are replaced on the server. The payload exists only in that view's state: it is not in the query cache, not in storage, and gone when you hide it or leave. It is shown as text: markup in a payload, a reason or diagnostics is characters on the screen.

## Replay (US-013)

A user with the **replayer** role sees a checkbox on each row of the failed-message list. Choose messages of **one destination** (a checkbox is disabled for another destination, for a destination that cannot be replayed, and for a message with no id), then:

1. **Preview replay** shows, for each message, what would happen and where it would go, with a warning on any message that failed validation. It sends and changes nothing.
2. A message that failed at the **validation** stage will fail again until the source or the contract is fixed, so **Replay** stays disabled until you tick the acknowledgement.
3. **Replay** starts the replay in the background. The panel says it is running and offers **Cancel replay**, which stops it between messages (a send already under way finishes). The results appear when it ends: a table with one result per message (replayed, skipped, not found, cannot be replayed, failed, not done, or **unknown**) and a plain warning when a duplicate is possible. If the outcome could not be recorded in the audit trail the panel says so.
4. **Done** closes the panel. The list is not looked at again by itself (looking touches messages on SQS and RabbitMQ): it says it is out of date, and you search again.

The selection and the panel live only in the page. Nothing is stored in the browser, and the panel shows ids, targets and the host's fixed notes as text, never a payload. A batch over the environment's limit (50 unless configured) is refused by the host with its own wording.

## Repair and repost (US-014)

A user who is both a **payload-reader** and a **repairer** sees **Repair and repost…** under a revealed payload, for a destination that supports it. The panel:

1. Fills an editor with the revealed payload (sensitive values as `[redacted]`: they are kept as they are unless you type over them). Choose the **contract version** to check against; there is no default and the contract itself is the message's own.
2. **Check the edit** asks the host to validate the payload against that version. It shows the errors with their JSON paths, or the table of what changed (path, change, before, after), where the new message would go, and nothing is sent.
3. After a valid, changed check you tick the confirmation and **Send repaired message**. Changing the text or the version discards the check and the confirmation. The result is **Accepted**, **Rejected** or **Unknown: it may have been sent**, with the new message id. The editor is read-only once sent.

A lost answer can be resent: the panel keeps one key per submission, so the host sends it once. Nothing is stored in the browser; text is shown as text.

## Queue metrics (US-015)

Under the provider cards the Overview has a separate, visibly different panel, **Queue metrics (advisory, from monitoring)**. Per configured source it lists, per failure queue, what is waiting, what is in flight and the published rate, with **the source's name and type, the time of each figure and the source's freshness limit**; a figure older than that limit carries a **Stale** mark. A value the source does not give reads "Not reported" (a genuine zero reads 0). With no source configured the panel says "Not configured"; a source that fails, is refused or is slow shows "Unavailable" with the host's fixed wording, and if the request itself fails the panel says so. None of this changes the provider cards or any failed-message action, and the metrics are never added to the exact counts above them. They refresh every minute. The permissions each source needs and the default freshness limits are in `docs/dashboard-api.md`.

## The API the app uses

| Request | Used for |
| --- | --- |
| `GET /api/session` | Who is signed in, their roles, which environments they can see (and whether each has a registry), and the CSRF token (kept in memory only) |
| `GET /api/environments/{environment}/overview` | The Overview (below) |
| `GET /api/environments/{environment}/contracts?q=&namespace=` | The contract list (`read`) |
| `GET …/contracts/{name}/{version}` | A version: schema, example, metadata (`read`) |
| `GET …/contracts/{name}/changes` | Every version with its change summary and compatibility with the one before (`read`) |
| `POST …/contracts/preview` | The registry's checks with nothing stored (`contract-publisher`) |
| `POST …/contracts` | Publishes what was previewed; the body carries the previewed `expectedHash` (`contract-publisher`, audited) |
| `GET /api/environments/{environment}/destinations` | The configured destinations and what looking at each does (no broker is asked) (`read`) |
| `GET …/failed?provider=&destination=&application=&contract=&stage=&messageId=&token=` | A page of failed messages, no payloads (`read`); the first call looks, `token` continues it |
| `GET …/failed/{provider}/{destination}?messageId=` | One message without its payload (`read`) |
| `POST …/failed/{provider}/{destination}/reveal?messageId=` | One message's payload, redacted (`payload-reader`, audited) |
| `POST …/failed/{provider}/{destination}/replay/preview` | What a replay of the chosen ids would do (`replayer`, audited) |
| `POST …/failed/{provider}/{destination}/replay` | Starts the replay in the background: answers with a run id (`replayer`, audited) |
| `GET …/replay-runs/{runId}` | A run's progress and, when finished, its results (`replayer`); polled every 1.5 seconds |
| `POST …/replay-runs/{runId}/cancel` | Stops a running replay between messages (`replayer`) |
| `POST /auth/logout` | Sign out, with the CSRF token in `X-CSRF-TOKEN` |
| `GET /auth/login?returnUrl=…` | Sign-in (the app goes there whenever the API answers 401) |

`GET /api/environments/{environment}/overview` needs the `read` policy and answers an empty 404 for an environment that is unknown or not visible to the caller. It returns `providers[]`, each with `provider`, `health` and `stages[]`; a stage has `source`, `status` (`ok`, `unsupported`, `notConfigured` or `error`), `destinationCount`, and one of `failed` (`value`, `quality`, `method`, `sampledAt`), `reason` or `error` (`kind`, `message`). Per stage the figure is the sum over its destinations, with the **weakest quality** of its parts and the **oldest** sample time. If any destination of a stage cannot be counted the stage is an error: a partial sum is never shown. Each count is bounded to 10 seconds once it has started, and at most 4 per provider run at once (a stage with many destinations is allowed the queueing time it needs, so a healthy provider is not called slow). A build that is still running is shared by everyone who asks. A count that is still running after its timeout keeps its slot until it really ends, so a hung broker is not sent a growing pile of calls and shows as a timeout until it recovers; a provider that cannot even list its destinations is shown as unavailable. Either way the others answer. Error text is fixed wording (`timeout`, `permission-denied`, `resource-missing`, `unavailable`), never a broker's own words.

## Security baseline

- The app holds no broker address, credential or token. The session is one opaque `HttpOnly` cookie the script cannot read. Nothing is written to `localStorage` or `sessionStorage`.
- Every answer is parsed against a strict schema (zod) before anything renders. An answer that does not fit shows one generic message and none of its content. Text from the API is always rendered as text.
- A 401 anywhere drops every cached answer first and then leaves for sign-in, so nothing stays on screen.
- It runs under the host's content-security policy (`script-src 'self'; style-src 'self'`): no inline script, no inline style, no third-party origin.
- **Lint bans** `dangerouslySetInnerHTML`, `innerHTML`, `eval`, `javascript:` URLs, `document.write` and browser storage, and `npm run build` runs lint first, so it fails on any of them. `scripts/scan-bundle.mjs` then scans the **built** bundle for broker addresses (AMQP, Service Bus, SQS/SNS), AWS keys, JWTs, bearer tokens, private keys, client secrets, passwords and connection strings, checks the page for inline script, handlers and style, and scans the source for the banned constructs again (a lint comment cannot switch the rule off).
- Dependencies are pinned to exact versions (`.npmrc` `save-exact`) and CI runs `npm audit --audit-level=high`.

## Build and run

Node 22 or later.

```bash
cd dashboard/web
npm ci
npm run build     # lint, types, production build into the host's wwwroot, then the bundle scan
npm test          # components, accessibility (axe), the API contract
npm run test:scan # the scanner itself
```

The host serves `index.html` with `Cache-Control: no-cache` and the content-hashed files under `/assets` as immutable, so a new build is picked up on the next load.

**Build the app before building or publishing the host.** ASP.NET Core records the files of `wwwroot` when the host is built; a host built before the web app existed will not serve the assets until it is built again. With no `wwwroot`, the host starts and serves only the API.

For development, `npm run dev` serves the app with hot reload and proxies `/api` and `/auth` to a running host (`DASHBOARD_API_URL`, default `https://localhost:5001`). The proxy target is not part of the bundle.

On the exFAT drive, install with `npm install --no-bin-links` and run the tools with `node node_modules/<package>/<entry>` (`.bin` links cannot exist there). CI is a normal Linux filesystem.

## Limits

- Publishing needs the registry to accept the dashboard's token with the `contracts:publish` scope (and read for checks), for the namespaces concerned. The token is one configured secret per environment: it is not refreshed, so use a long-lived service token or renew it with the deployment.
- The contract list reads every contract the registry holds (schemas included) to build the summary and is capped at 16 MiB; a registry whose list is larger than that shows an error rather than a partial list. Every search reads the registry again (the answer is not cached, so what is shown is never older than the request); the per-user rate limit and the search box's short pause are what keep that cheap.
- The Overview needs the host's providers to answer counts; it reads no messages.
- Reasons, descriptions and free-text diagnostics are sent only to a `payload-reader`; other readers see "Restricted to payload readers" (the host sets `textWithheld`). Redaction covers the payload and JSON diagnostics (see `docs/dashboard-api.md`).
- The failed-message list shows what one look found, up to the scan limit; it does not say how many messages a destination holds beyond that (the Overview has the counts). A replay can be previewed and run for one destination at a time. Repair edits JSON payloads of one message at a time; a message with no contract, or a contract the registry does not hold, cannot be repaired.
- A replay's report appears when the provider finishes the batch: there is no per-message progress while it runs, and the host forgets a run on restart (the audit trail stays).
- Contrast is checked by the palette choice and a check in a real browser; the automated axe run in jsdom cannot measure it.
- There is no end-to-end browser test in CI yet: the host and the app are tested separately (the host serves the real files, the app runs against a scripted API), and the full path was exercised by hand in a browser.
