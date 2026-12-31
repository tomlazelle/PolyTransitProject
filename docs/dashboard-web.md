# Operations dashboard web app

`dashboard/web` is the browser app of the operations dashboard (US-010): React, TypeScript and Tailwind, built with Vite. It is not a separate server. The build writes into the web root of `PolyTransit.Dashboard.Api` (`dotnet/src/PolyTransit.Dashboard.Api/wwwroot`, ignored by git) and the host serves it from the same origin as the API, so there is no CORS and the session cookie stays host-only. The host, sign-in and settings are in `docs/dashboard-api.md`.

## What it shows

After sign-in the **Overview** shows, for the selected environment, one card per configured provider (RabbitMQ, Azure Service Bus, AWS SNS/SQS):

- **Health** of the provider: healthy, degraded (some stage could not be read), unavailable (none could) or not checked. It means "the count calls answered"; there is no separate broker ping.
- **Three failure stages, never merged:** consumer parking queues, Azure transfer dead letters, and SNS subscription-delivery DLQs. Each is a count, **not supported here** (with the provider's reason), **none configured**, or **could not be read**. A stage with no number is never shown as zero.
- **Every count carries its quality**, in the same place: *Exact* (the broker's own number), *Approximate* (a broker estimate, such as SQS attributes) or *Bounded scan (at least)*, shown as "at least 9". Hover, keyboard focus or a click shows the method and the time it was sampled; Escape closes it.
- **When the figures were taken**, and a Refresh button. The server shares one answer per environment for 15 seconds, so many readers do not multiply broker calls; the page refreshes itself every 30 seconds. The Refresh button asks for new figures (`?refresh=true`), which the host honours when the shared answer is more than five seconds old, so a stream of refreshes still cannot multiply broker calls; the time shown is when the figures were taken.

The oldest failure is not shown: finding it means reading messages, which the Overview does not do. The Contracts and Failed messages entries in the navigation are placeholders until US-011 and US-012.

The environment switcher lists only the environments `/api/session` returns. An address for any other environment is "not available to you" and the app does not ask the API about it.

## The API the app uses

| Request | Used for |
| --- | --- |
| `GET /api/session` | Who is signed in, which environments they can see, and the CSRF token (kept in memory only) |
| `GET /api/environments/{environment}/overview` | The Overview (below) |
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

- The Overview needs the host's providers to answer counts; it reads no messages.
- Contrast is checked by the palette choice and a check in a real browser; the automated axe run in jsdom cannot measure it.
- There is no end-to-end browser test in CI yet: the host and the app are tested separately (the host serves the real files, the app runs against a scripted API), and the full path was exercised by hand in a browser.
