# Augmentia project instructions

## Augmentia routing (delivery-first)

Requirements are Markdown under `BR/`, `PR/`, `Stories/` and `Artifacts/`, managed with `sdlc`. The default is a verified vertical slice with only the documents it needs. Route by what the user is asking for, not by keywords:

| The user wants | Use |
|---|---|
| Working software built, added, changed or fixed | `build-feature` (lean: one slice, one authorization, real tests) |
| A specific document written or revised | `create-brd`, `create-prd`, `create-stories` (new), `refine-stories` (existing), `create-design`, `plan-implementation`, `create-test-plan` |
| A business case, funding, sponsorship or approval documents | `create-brd` (then `create-prd` if needed) in the **business-case** profile, only when asked; documents only |
| To implement, review or verify one existing Story | `implement-story`, `review-implementation`, `verify-story` |
| To see what exists, its status or its validity | `sdlc-explore`, `sdlc-status`, `sdlc-validate`; publishing: `publish-stories` |

A question, an explanation or a request for a document is not a build request: do not use `build-feature` for every message that mentions a feature.

- Profile: **lean** unless the user explicitly asks for **thorough** or **business-case**; never escalate by inference. BRD, PRD, Design and Plan are optional when unnecessary.
- Before changing code, show one slice brief and get the user's explicit slice authorization. A business case, an Approved document or "looks good" does not authorize code; nothing authorizes publishing, commits or high-risk actions.
- Only the user sets `Approved` (a material edit to an Approved document goes to `In Review` under the Skill's revision rules). Only `implement-story` sets `Implemented` and only `verify-story` sets `Verified`, from tests that were actually run and recorded.
- If you cannot invoke a Skill, read its `SKILL.md`. Skills cite `../../shared/<file>.md`: read it at `.claude/shared/` (Claude Code) or `.agents/shared/` (Codex), the link beside `skills/`. If it is missing, re-run `sdlc-install-claude-code` or `sdlc-install-codex`.
- IDs only from `sdlc allocate-id`; after changes run `sdlc update-map` then `sdlc validate`; never edit a `map.md` generated region or `.sdlc/`. Publish Stories only through `publish-stories`, after explicit confirmation of its preview.

## Transactional outbox (Python, TypeScript, Go and .NET share one table)

Guide: `docs/outbox-python.md` (Python), `docs/outbox-typescript.md` (TypeScript), `docs/outbox-go.md` (Go), `docs/outbox.md` (.NET). Code: `python/src/polytransit/outbox.py`, `dotnet/src/PolyTransit.Outbox.Postgres/`.

- **One table, four SDKs.** Python, TypeScript and Go use the .NET table `polytransit_outbox` (`docs/outbox-postgres.sql`); never reintroduce an SDK-specific table. `SCHEMA` in `outbox.py`, `typescript/src/outbox-sql.ts` and `go/outbox_sql.go` must stay identical to the .NET store's schema and to the docs SQL (tests compare them): change the schema in the .NET store and the docs first, then Python, TypeScript and Go (`typescript/src/outbox-sql.ts` and `go/outbox_sql.go` are generated from the two `docs/` files).
- **Rows are separated by scope (`owner`).** Python requires a non-empty scope (the .NET default scope `''` is not used by Python writers). Never give a .NET service and a Python service the same scope name: nothing detects the overlap, and either worker would publish the other's rows.
- **Python claims with the .NET rule**, including ordering keys: a keyed row waits while an earlier row of its key is not `sent`, and a poison row blocks its key. .NET writers set an ordering key on every row. Do not simplify the claim query. Python writers do not set ordering keys.
- **The `contract` column holds the contract name only** (as .NET writes it); the version is in the `x-contract-version` header. Do not store `name:version` there: a .NET worker and the cross-SDK test depend on it.
- **Message ids are unique table-wide** (`UNIQUE (message_id)`): the same id with different content, or under another scope, raises `OutboxMessageConflictError`; an identical retry is a no-op.
- **Enqueue joins the caller's asyncpg transaction** and refuses to run outside one; there is no HTTP enqueue. Messages with `ttl_seconds` or `persistent=False` are refused (the table cannot store them). The writer role needs only `EXECUTE` on `polytransit_outbox_enqueue_v1` and the worker only `EXECUTE` on the dispatcher functions (no table privileges). Schema creation is explicit (`create_schema()` or `docs/outbox-postgres.sql` then `docs/outbox-postgres-functions.sql` as migrations).
- **Python calls versioned stored functions** (`docs/outbox-postgres-functions.sql`, ADR 018, `FUNCTIONS` in `outbox.py`; a test keeps them identical) and carries no SQL of its own against the table. Change a rule in the function, never in one SDK; an incompatible change is a new `_v2` function. The .NET `PostgresOutboxStore` calls the same functions (its `Functions` constant is tested against the file) and its dispatcher passes the not-sent outcome (`IOutboxStore.MarkNotSentAsync`), so a broker outage is not charged against `MaxAttempts` there either; the SQL Server, MongoDB and RavenDB stores keep the default (charged). TypeScript calls the same functions (`typescript/src/outbox-sql.ts` embeds both scripts; a test keeps them identical to `docs/` and to Python's copy); Go calls them too (`go/outbox_sql.go`, same tests).
- **Failure accounting is one rule for Python and the .NET PostgreSQL store.** A not-sent failure (broker unreachable, `TransportUnavailable` but not an unknown outcome, and not a missing broker resource, which is charged) is not charged against `max_attempts` and its delay grows with the row's age (the function's `not_sent` flag, ADR 018); every other failure counts. The other .NET stores (SQL Server, MongoDB, RavenDB) still charge an outage. If you change this, say so in `docs/outbox-python.md` and the changelog.
- **Validation is mandatory.** `enqueue_event`/`enqueue_command` refuse a contract declared `validate=False` or undeclared (`OutboxContractNotValidatedError`), because the worker does not re-validate and several publishers can share a scope. Only `writer.enqueue()` with a message you prepared yourself bypasses it. The end-to-end tests therefore register contracts with the registry.
- **At-least-once only.** The dispatcher republishes the stored bytes and message id; consumers deduplicate with the inbox. Python has no ordering keys, request/reply through the outbox, or automatic poison replay.
- TypeScript (`typescript/src/outbox.ts`) follows the same rules as Python (non-empty scope, no ordering keys written, mandatory validation, enqueue only on the caller's `pg` client inside a transaction and never a `Pool`); its tests are `typescript/test/outbox.test.ts` (PostgreSQL, RabbitMQ, registry).
- Go (`go/outbox.go`) follows the same rules on `database/sql` (the writer takes an `OutboxTx`, adapted from the caller's `*sql.Tx` with `SQLTx`; its tests are `go/outbox_test.go`).
- Python tests: `python/tests/test_outbox.py` (PostgreSQL and RabbitMQ; no registry needed) and `python/tests/test_outbox_dotnet.py` (needs the compose `outbox` profile). Run the full Python suite with the service environment variables from `.github/workflows/ci.yml`; skipped tests are not evidence.

## Azure Service Bus in Python (events)

Guide: `docs/azure-service-bus-python.md`. Code: `python/src/polytransit/azure_servicebus.py` (optional extra `polytransit[azure]`); tests: `python/tests/test_azure_servicebus.py` (emulator: `docker-compose.servicebus.yml`, entities in `conformance/servicebus/emulator-config.json`).

- **Isolation.** Nothing in `polytransit/__init__.py` or the core may import `azure.*` or `polytransit.azure_servicebus`; `packaging/verify-python.sh` checks that `import polytransit` loads no Azure SDK.
- **Same wire as .NET.** Topic = contract name, subscription = application name, broker `MessageId` = `x-message-id`, headers = application properties, retry copies carry `x-target-application`. Change entity names or properties in `docs/azure-service-bus.md` and the .NET adapter first, then Python.
- **Events, commands and requests.** Notifications and scheduling raise `UnsupportedTransportCapabilityError`; never degrade a command to an event. A command goes to the queue `<endpoint>/<contract>._command` and a missing queue is `EndpointNotFoundError`, never created by a sender. A missing topic is *not sent* (`TransportResourceMissingError`), a timeout *unknown*. A request is a command whose reply comes through the session-enabled queue `<application>._reply`, one session per process (`docs/request-response-cloud-design.md`); the requesting application creates or verifies that queue, a responder never creates it, and the SDK sends one message at a time per queue or topic (overlapping sends break its link).

## Failed messages in Python (Azure Service Bus and AWS SNS/SQS)

Design: `docs/failed-messages-design.md`. Code: `python/src/polytransit/failed_messages.py` (the neutral record, no cloud import), `azure_servicebus_admin.py`, `aws_sns_sqs_admin.py` (optional extras); tests: `python/tests/test_azure_servicebus_admin.py`, `test_aws_sns_sqs_admin.py`.

- **Same semantics as .NET** (`AzureFailedMessageAdmin`, `AwsFailedMessageAdmin`): inspect, count, replay; purge is reserved and never implemented. Change a rule in the design and .NET first. Each provider defines its own `ReplayOptions`/`ReplayReport`; only the record and count are shared.
- **Never invent data**: a field a broker does not give is `None`. Azure diagnostics are read from the .NET properties *and* from the Python description `key=value` pairs. SQS has no peek: inspect receives and releases, so `ApproximateReceiveCount` is a diagnostic, never `attempts`.
- **Replay settles the original only after the copy was accepted**; AWS replays to the source queue, never the topic; a refused permission raises `UnsupportedTransportCapabilityError` naming the capability, bad credentials are not reported as a missing permission.

## Failed messages in TypeScript (Azure Service Bus and AWS SNS/SQS)

Code: `typescript/src/failed-messages.ts` (the neutral record, no cloud import), `azure-servicebus-admin.ts` and `aws-sns-sqs-admin.ts` (exported from the `polytransit/azure-servicebus` and `polytransit/aws-sns-sqs` entry points); tests: `typescript/test/azure-servicebus-admin.test.ts` (emulator topics `conf.az30`..; run on a fresh emulator) and `aws-sns-sqs-admin.test.ts`. The rules are the Python ones above, ported: same semantics as .NET, absent means `null`, replay settles only after the copy was accepted, never the SNS topic. The Azure admin opens a fresh `ServiceBusClient` per operation because the SDK remembers the last peeked sequence number per entity on a client.

## Failed messages in Go (Azure Service Bus and AWS SNS/SQS)

Code: `go/failed_messages.go` (the neutral record and helpers, no cloud import), `go/azureservicebus/admin.go` and `go/awssnssqs/admin.go` (`FailedMessageAdmin`, one per adapter module); tests: `go/azureservicebus/admin_test.go` (fakes plus one emulator test; the emulator has no management API so the count is by peek) and `go/awssnssqs/admin_test.go` (fakes plus one LocalStack test). The rules are the Python and TypeScript ones, ported: same semantics as .NET, absent means `nil`, replay settles only after the copy was accepted, never the SNS topic, a bad credential is not a missing permission. The Azure SDK for Go has no transfer dead-letter sub-queue: that source is refused except for its management-API count. The admin types take small interfaces (`receiverAPI`, `senderAPI`, `connection`, `sqsAPI`) so tests use fakes.

## AWS SNS/SQS in Python (events and commands)

Guide: `docs/aws-sns-sqs-python.md`. Code: `python/src/polytransit/aws_sns_sqs.py` (optional extra `polytransit[aws]`); tests: `python/tests/test_aws_sns_sqs.py` (LocalStack 4.4, `POLYTRANSIT_AWS_ENDPOINT_URL`).

- **Isolation.** Nothing in `polytransit/__init__.py` or the core may import `aioboto3`/`botocore` or `polytransit.aws_sns_sqs`; `packaging/verify-python.sh` checks that `import polytransit` loads no AWS SDK.
- **Same wire as .NET.** Names `pt-` + escaped contract / `pt-<app>__<contract>` (+ `__dlq` parking queue), raw message delivery, every header in the one `polytransit-headers` attribute, parked messages carry `polytransit-parked-reason`. Change names or attributes in `docs/aws-sns-sqs.md` and the .NET adapter first, then Python.
- **Events, commands and reliability.** Tests: `python/tests/test_aws_sns_sqs_reliability.py` (also PostgreSQL for the outbox). Retry/defer copies keep `x-message-id`; `max_receive_count` redrive lands in the parking queue without a reason attribute. Notifications and scheduling raise `UnsupportedTransportCapabilityError`; never degrade a command to an event. A command goes straight to the SQS queue `<prefix><endpoint>__<contract>__cmd` (no SNS) and a missing queue is `EndpointNotFoundError`, never created by a sender. A missing topic is *not sent* (`TransportResourceMissingError`), a timeout *unknown*; an existing queue is never altered, with one exception: a requesting process creates its own short-lived reply queue `<prefix><application>__reply__<32 hex>` (`docs/request-response-cloud-design.md`), even under `VERIFY_EXISTING`.

## Azure Service Bus in TypeScript (events and commands)

Guide: `docs/azure-service-bus-typescript.md`. Code: `typescript/src/azure-servicebus.ts` (entry point `polytransit/azure-servicebus`, optional peer `@azure/service-bus`); tests: `typescript/test/azure-servicebus.test.ts` and `azure-servicebus-reliability.test.ts` (also PostgreSQL for the outbox; run the files one at a time, the unknown-outcome test pauses the emulator; emulator: `docker-compose.servicebus.yml`, entities in `conformance/servicebus/emulator-config.json`).

- **Isolation.** Nothing in `typescript/src/index.ts` or the core may import `@azure/*` or `./azure-servicebus.js`; `packaging/verify-typescript.sh` checks that the package loads no Azure SDK and the subpath works with the peer installed.
- **Same wire as .NET and Python.** Topic = contract name, subscription = application name, broker `MessageId` = `x-message-id`, headers = application properties, retry copies carry `x-target-application`; dead-letter diagnostics are properties. Change names or properties in `docs/azure-service-bus.md` and the .NET adapter first.
- **Events, commands and requests.** Notifications and scheduling throw `UnsupportedTransportCapabilityError`; never degrade a command to an event. A command goes to the queue `<endpoint>/<contract>._command` and a missing queue is `EndpointNotFoundError`, never created by a sender (the receiving application creates or verifies it). A missing topic is *not sent* (`TransportResourceMissingError`), a timeout *unknown*. A request's reply comes through the session-enabled queue `<application>._reply`, one session per process (`docs/request-response-cloud-design.md`); the requesting application creates or verifies that queue and a responder never creates it.

## AWS SNS/SQS in TypeScript (events and commands)

Guide: `docs/aws-sns-sqs-typescript.md`. Code: `typescript/src/aws-sns-sqs.ts` (entry point `polytransit/aws-sns-sqs`, optional peers `@aws-sdk/client-sns`, `client-sqs`, `client-sts`); tests: `typescript/test/aws-sns-sqs.test.ts` and `aws-sns-sqs-reliability.test.ts` (LocalStack 4.4, `POLYTRANSIT_AWS_ENDPOINT_URL`; the reliability file also needs PostgreSQL for the outbox and pauses LocalStack, so run the files one at a time). The AWS SDK's request timeout only warns unless `throwOnRequestTimeout` is set: keep it set.

- **Isolation.** Nothing in `typescript/src/index.ts` or the core may import `@aws-sdk/*` or `./aws-sns-sqs.js`; `packaging/verify-typescript.sh` checks that the package loads no AWS SDK and the subpath works with the peers installed.
- **Same wire as .NET and Python.** Names `pt-` + escaped contract / `pt-<app>__<contract>` (+ `__dlq` parking queue), raw message delivery, every header in the one `polytransit-headers` attribute, parked messages carry `polytransit-parked-reason`. Change names or attributes in `docs/aws-sns-sqs.md` and the .NET adapter first.
- **Events, commands and requests.** Notifications and scheduling throw `UnsupportedTransportCapabilityError`; never degrade a command to an event. A command goes straight to the SQS queue `<prefix><endpoint>__<contract>__cmd` (no SNS) and a missing queue is `EndpointNotFoundError`, never created by a sender. A missing topic is *not sent* (`TransportResourceMissingError`), a timeout *unknown*; an existing queue is never altered, with one exception: a requesting process creates its own short-lived reply queue `<prefix><application>__reply__<32 hex>` (`docs/request-response-cloud-design.md`), even under `verify-existing`.

## Azure Service Bus in Go (events and commands)

Guide: `docs/azure-service-bus-go.md`. Code: `go/azureservicebus/` (**its own Go module**, `go.mod` with a `replace` to `../` while developed here; the Azure SDK stays out of `go/go.mod`); tests: `go/azureservicebus/transport_test.go` and `reliability_test.go` (the latter also needs PostgreSQL for the outbox and pause commands run on the host; emulator: `docker-compose.servicebus.yml`, entities in `conformance/servicebus/emulator-config.json`; each emulator topic is used once, so start a fresh emulator per run). The core exports what an adapter module needs in `go/transport_adapter.go` (header names, `RetryCount`, `ProvisioningMode`, `ResourceMissingError`).

- **Isolation.** Nothing in the core module (`go/*.go`) may import `github.com/Azure/*` or `polytransit/go/azureservicebus`; `packaging/verify-go.sh` checks that `go/go.mod` and `go.sum` list no Azure module.
- **Same wire as .NET, Python and TypeScript.** Topic = contract name, subscription = application name, broker `MessageId` = `x-message-id`, headers = application properties, retry copies carry `x-target-application`; dead-letter diagnostics are properties. Change names or properties in `docs/azure-service-bus.md` and the .NET adapter first.
- **Events, commands and requests.** Notifications and scheduling return `UnsupportedCapabilityError`; never degrade a command to an event. A command goes to the queue `<endpoint>/<contract>._command` and a missing queue is `EndpointNotFoundError`, never created by a sender (the receiving application creates or verifies it). A missing topic is *not sent* (`ResourceMissingError`), a timeout *unknown*. A request's reply comes through the session-enabled queue `<application>._reply`, one session per process (`docs/request-response-cloud-design.md`); the requesting application creates or verifies that queue and a responder never creates it. The Go SDK renews no locks: the transport does.

## AWS SNS/SQS in Go (events, commands and reliability)

Guide: `docs/aws-sns-sqs-go.md`. Code: `go/awssnssqs/` (**its own Go module**, `go.mod` with a `replace` to `../` while developed here; the AWS SDK stays out of `go/go.mod`); tests: `go/awssnssqs/transport_test.go`, `commands_test.go` and `reliability_test.go` (LocalStack 4.4, `POLYTRANSIT_AWS_ENDPOINT_URL`; the reliability file also needs PostgreSQL for the outbox and its pause tests run from a host-executed test binary with `POLYTRANSIT_AWS_PAUSE_CMD`/`UNPAUSE_CMD`; real account only with `POLYTRANSIT_AWS_REAL=1`).

- **Isolation.** Nothing in the core module (`go/*.go`) may import `github.com/aws/*` or `polytransit/go/awssnssqs`; `packaging/verify-go.sh` checks that `go/go.mod` and `go.sum` list no AWS module.
- **Same wire as .NET, Python and TypeScript.** Names `pt-` + escaped contract / `pt-<app>__<contract>` (+ `__dlq` parking queue), raw message delivery, every header in the one `polytransit-headers` attribute, parked messages carry `polytransit-parked-reason`. Change names or attributes in `docs/aws-sns-sqs.md` and the .NET adapter first.
- **Events, commands and requests.** Notifications, scheduling and FIFO return `UnsupportedCapabilityError`; never degrade a command to an event. A command goes straight to the SQS queue `<prefix><endpoint>__<contract>__cmd` (no SNS) and a missing queue is `EndpointNotFoundError`, never created by a sender. A missing topic is *not sent* (`ResourceMissingError`), a timeout *unknown*, a missing permission *rejected*, never "missing"; an existing queue is never altered, with one exception: a requesting process creates its own short-lived reply queue `<prefix><application>__reply__<32 hex>` (`docs/request-response-cloud-design.md`), even under `VerifyExisting`.

## Documentation sets

Two sets, kept apart. `docs/` is the implementation documentation (protocol, transport mappings, conformance). Architecture decision records (ADR NNN in code comments) are kept privately by the maintainer in `docs/adr/` (git-ignored, not in the repository) and changes with the code. `website/` (VitePress, `website/AUTHORING.md`) is the developer documentation for people who use the SDKs. Every API name and snippet there must come from the repository; per-language gaps are stated, backed by `docs/feature-matrix.json`. Install with `npm install --no-bin-links` on the exFAT drive; `npm run build` fails on dead links.
