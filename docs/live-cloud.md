# Live cloud smoke tests (Azure Service Bus and AWS SNS/SQS)

Emulator conformance (`ci.yml`) proves the adapters' behaviour. It cannot prove IAM, queue policies, real latency or SDK behaviour against the real service. The
`live-cloud` workflow (`.github/workflows/live-cloud.yml`) runs a small, opt-in set of tests against real cloud accounts so emulator success is never mistaken for cloud readiness.

**It never runs on pull requests and ordinary CI needs no credentials.** The gated tests skip themselves when their variable is unset.

## What is tested

| Area | Azure Service Bus (`AzureServiceBusRealNamespaceTests`) | AWS SNS/SQS (`AwsSnsSqsRealAwsTests`) |
| --- | --- | --- |
| Create-if-missing, publish and consume | topic, subscription and an event end to end | topic, queue, subscription, parking queue and an event end to end |
| Commands and a missing destination | command queue, `EndpointNotFoundException` before it exists | command queue, `EndpointNotFoundException` before it exists |
| Fault parking | dead-letter reason `fault` with the original message id | parking queue and the depth gauge |
| Identity and tracing, standalone outbox | outbox dispatch (with a death before "sent") keeps message id, correlation id and `traceparent`; redelivery under the same id | the same |
| Access control the emulator cannot prove | (enforced by the namespace's own SAS rights) | the queue policy admits only the contract's own topic; a foreign topic subscribed to the queue is not delivered |
| Retry and redrive, duplicates | emulator suite and reliability tests only | emulator suite and reliability tests only |

### Python, TypeScript and Go (PT-957)

Each of these SDKs has gated real-cloud tests for both clouds, run by its own job in the workflow (`python-azure`, `python-aws`, `typescript-azure`, `typescript-aws`, `go-azure`, `go-aws`):

| Coverage | Azure Service Bus | AWS SNS/SQS |
| --- | --- | --- |
| Gate | `POLYTRANSIT_ASB_REAL_CONNECTION_STRING` (the workflow sets it from the same secret) | `POLYTRANSIT_AWS_REAL=1`, the default credential chain and `AWS_REGION` |
| Create-if-missing, an event between two independent applications | yes (Python and TypeScript also check the `polytransit-target` rule and that a second start alters nothing) | yes |
| A command: `EndpointNotFound` before the receiver starts, success after | yes | yes |
| Fault parking: an always-failing command handler (one attempt) ends in the dead-letter queue (Azure) or parking queue (AWS) with reason `fault` and the original message id | yes | yes |
| Names the sweep removes | contracts `smoke.*`, applications `smoke-*` | name prefix `ptsmoke-` |
| Cleanup | topics and command queues deleted in a `finally` | topics, queues, `__dlq` and `__cmd` queues deleted in a `finally` |

Reliability (every SDK, both clouds): a handler that fails twice is redelivered under the same message id and then succeeds (retry counts 0, 1, 2); a message that always fails ends in the parking or dead-letter queue with the original message id; the same message id published twice runs the handler's effect once with an inbox; and an outbox row whose dispatcher died after publishing goes out again under the same id and ends `sent` (Python, TypeScript and Go use the PostgreSQL outbox, so those jobs start a PostgreSQL container; .NET uses its in-memory store). TypeScript, Go and .NET also drive the broker's own redrive limit (`maxReceiveCount` / max delivery count). Not covered: the AWS queue-policy check outside .NET, the paused-broker scenarios (a cloud cannot be paused) (the cross-SDK outbox interop runs below cover the standalone .NET worker against every SDK). The AWS tests were run against LocalStack and later against a real account; the Azure tests need the management API the emulator lacks.

### Outbox interop jobs (`outbox-azure`, `outbox-aws`)
Besides the per-SDK jobs, each cloud has one job that runs `interop/outbox/run.py`: every SDK's outbox writer against every SDK's dispatcher (16 pairs, the .NET dispatcher being the real `Outbox.Worker` sample), each pair on a fresh scope and contract, passing only if a Python consumer receives the same message id and the row ends `sent`. The job fails unless exactly 16 pairs passed. It needs the same secret or variable as the other jobs and a PostgreSQL container, runs whenever its cloud is selected (the `sdks` input does not narrow it, because it needs all four), and its entities fall under the same sweep.

### What the first real Azure run found (PT-957, 2026-12-16)

The first run against a real Service Bus namespace (not an emulator) exposed two things the emulator could not:

* **A missing queue or topic is not always reported as "not found".** On a real namespace the Python SDK reports a send to a missing command queue as an authentication error (`amqp:client-error`). The Python adapter therefore reported `PublishRejectedError` instead of `EndpointNotFoundError`. It now asks the management API whether the entity exists before calling the error a refusal (`_entity_missing`); without the management API or without rights to ask, the classification stays as before. The .NET, TypeScript and Go adapters already classified it correctly.
* **A just-created queue is not immediately sendable.** After the receiving application creates its command queue, a sender that had already been refused for that queue can keep getting "not found" for a while: 9 s in Go and 13 s in .NET were measured from a developer machine (Python and TypeScript were quicker). This is the service, not the SDKs. The live tests retry the first command for up to 60 s and print the delay; an application sees it as `EndpointNotFound` for that long after a worker first provisions its queue, which is the documented meaning of the error. The AWS tests retry the same way: from a developer machine an SQS queue was visible about 1 s after creation (an unrecorded local observation; no workflow run against AWS is recorded yet).

* **A retry copy must not be given a TTL the message never had (Go Azure adapter).** On a real namespace a message sent without a TTL reports `TimeToLive` 0 and an expiry equal to its enqueue time; the adapter copied that as a 1 ms TTL, so every retry copy expired at once and the retry was silently lost. It now carries only an explicit TTL (`copyTTL`, with a unit test); the TypeScript adapter has the same guard on the expiry. The other adapters never copied an expiry.

Local runs against a disposable namespace passed all three real tests in each SDK; the workflow runs recorded below are the evidence.

Not covered live, by decision: retry/redrive timing (minutes of real waiting for little extra proof) and the broker-pause scenarios (a cloud cannot be paused). Those stay in the emulator suites.

## Opting in

1. Create the GitHub environment **`live-cloud`**. Add **required reviewers**, so every run waits for a human, and restrict deployment branches to `main`.
2. **Azure**: a dedicated, disposable **Standard-tier** namespace (topics need Standard). Add the secret `POLYTRANSIT_ASB_CONNECTION_STRING` to the environment, using a policy with Manage rights **on that namespace only**.
3. **AWS**: a dedicated, disposable account (or at least one with nothing else in it). Create an IAM role trusted by GitHub's OIDC provider for the token subject `<prefix>:environment:live-cloud`, where the prefix is `repo:<owner>/<repo>` or, if the repository uses immutable identifiers, the value of `gh api repos/<owner>/<repo>/actions/oidc/customization/sub --jq .sub_claim_prefix` (`aws-up.sh` asks for it),
   attach the policy below, and add the environment variables `POLYTRANSIT_AWS_ROLE_ARN` and `AWS_REGION`. No long-lived AWS keys are stored anywhere.
4. Run **Actions → Live cloud smoke → Run workflow** (choose Azure, AWS or both, and which SDKs: `dotnet,python,typescript,go`). Every job waits for the `live-cloud` environment's reviewer; they can all be approved at once. For a weekly run, also set the repository variable `POLYTRANSIT_LIVE_CLOUD_SCHEDULED=true`.

### Create and delete the accounts' resources with scripts

`tools/live-cloud/` creates and removes everything the workflow needs, so the infrastructure can be rebuilt from nothing for every test campaign and deleted afterwards (the intended routine: nothing stays running between campaigns).

| Script | Does |
| --- | --- |
| `azure-up.sh` | resource group `polytransit-live`, a Standard-tier namespace, a Manage/Send/Listen rule, a monthly budget with e-mail alerts, and the secret `POLYTRANSIT_ASB_CONNECTION_STRING` in the `live-cloud` environment (the connection string is never printed) |
| `azure-down.sh` | deletes the resource group (namespace and budget with it) and the secret |
| `aws-up.sh` | GitHub's OIDC provider, the role `polytransit-live-smoke` (assumable only by the `live-cloud` environment of this repository) with the policy below, a monthly budget, and the variables `POLYTRANSIT_AWS_ROLE_ARN` and `AWS_REGION` |
| `aws-down.sh` | deletes leftover `ptsmoke-` queues and topics, the role, the budget, the OIDC provider (only if `aws-up.sh` created it) and the variables |

```bash
az login && aws sso login          # you sign in; the scripts use whatever the CLIs are signed in as
BUDGET_EMAIL=you@example.com tools/live-cloud/azure-up.sh
BUDGET_EMAIL=you@example.com AWS_REGION=us-east-2 tools/live-cloud/aws-up.sh
# Actions -> Live cloud smoke -> Run workflow (approve the jobs), then:
tools/live-cloud/azure-down.sh && AWS_REGION=us-east-2 tools/live-cloud/aws-down.sh
```

Use accounts that hold nothing else. Standard Service Bus costs about $0.0134 an hour, so a campaign costs cents; the AWS resources are free until messages flow. Both down-scripts are safe to run twice.

Least-privilege AWS policy (resources limited to the `ptsmoke-` prefix the tests use; `<region>` and `<account>` are yours):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow",
      "Action": ["sqs:CreateQueue","sqs:TagQueue","sqs:DeleteQueue","sqs:GetQueueUrl","sqs:GetQueueAttributes","sqs:SetQueueAttributes","sqs:SendMessage","sqs:ReceiveMessage","sqs:DeleteMessage","sqs:ChangeMessageVisibility","sqs:ListQueues"],
      "Resource": "arn:aws:sqs:<region>:<account>:ptsmoke-*" },
    { "Effect": "Allow",
      "Action": ["sns:CreateTopic","sns:DeleteTopic","sns:GetTopicAttributes","sns:Subscribe","sns:Unsubscribe","sns:ListSubscriptionsByTopic","sns:Publish"],
      "Resource": "arn:aws:sns:<region>:<account>:ptsmoke-*" },
    { "Effect": "Allow", "Action": ["sns:ListTopics","sqs:ListQueues"], "Resource": "*" }
  ]
}
```

## Cost, runtime and cleanup

* Each test job has a 25 minute timeout and each sweep 15 and the workflow's concurrency group never overlaps runs. Messages are a handful per test; the cost is in cents. Add a budget alarm to the account or namespace anyway.
* Every test generates unique `smoke...` names and deletes what it created in a `finally`. The jobs run in parallel and share the account, so the sweep is two separate jobs (`sweep-azure`, `sweep-aws`) that run once after every test job, and remove anything an interrupted run left behind (and fails if a delete is refused): Azure entities named `smoke.*` and `smoke-*` (the Azure sweep runs the .NET sweep test, which only runs with `POLYTRANSIT_LIVE_SWEEP=1`, which the workflow sets), AWS queues and topics prefixed `ptsmoke-`. **Use accounts and namespaces where nothing else has those names.**
* Credentials are only in the step environment (a masked secret, and an OIDC role for AWS); the tests never print a connection string or key.

## Evidence

Each job writes a summary (result, finish time in UTC, commit) to the run page and uploads its results as an artifact for 90 days (`live-<cloud>-<sdk>-results`).
A final `summary` job lists every job's outcome: **only `passed (evidence)` means the tests ran against that cloud and succeeded.** A job whose credentials are absent skips its tests with a warning and reports `nothing ran (not configured)`; a job that was not selected reports `not selected`. A test job also fails if any live test was skipped, because a skipped test passes silently. A manual run in which no job passed is failed on purpose (the weekly schedule without the opt-in variable, a branch run or every job unconfigured only warns). So cite a run only for the jobs that show `passed (evidence)`, with the run URL and date.
There is deliberately no status badge: a skipped run would look green.

**What the feature matrix records per run.** Each real-cloud run in `docs/feature-matrix.json` carries its URL, date, full commit, the features it actually exercised and a `cleanup` result (`swept` = that run's post-run sweep job passed; `manual` = leftovers were removed by hand; `not-recorded`). Only a `native` cell can be exercised, and the generated matrix marks a cell `live YYYY-MM-DD` only when a recorded run covers it: no marker means no real-cloud run, however much emulator coverage the cell has. `tools/check_feature_matrix.py` rejects a run that lists a feature twice, one whose cell is not native, or one without a known cleanup result.

**Recorded runs (2026-12-16).** Run 1, Azure Service Bus ([49862018507](https://github.com/tomlazelle/PolyTransitProject/actions/runs/49862018507), commit `b7a8ffdda96c6b798d725b2648165f82157ea9da`) and AWS SNS/SQS ([49904207601](https://github.com/tomlazelle/PolyTransitProject/actions/runs/49904207601), commit `ce6558393ed2e0b714ca13b1e81528378b4870a8`): all four SDKs passed the smoke set (events, commands including the missing-endpoint error, fault parking; in .NET the outbox message-id identity and, on AWS, the queue-policy check), AWS with only the least-privilege role above. Run 2 ([49916154018](https://github.com/tomlazelle/PolyTransitProject/actions/runs/49916154018), commit `ede557e7606dfe60905393f392f1a4401fc89da5`): both clouds, all four SDKs and every job `passed (evidence)`, now also covering retry, poison/redrive, inbox duplicates and outbox redelivery under the same id. They are recorded as `real_cloud: passed` in the feature matrix for pubsub, commands, inbox and outbox. Not covered by any real run: the paused-broker scenarios (a cloud cannot be paused), request/reply (all four SDKs on Azure Service Bus and AWS SNS/SQS are tested on the emulator and LocalStack only) and the scheduling gateway dispatching to either cloud (tested only on the emulator and LocalStack so far), and the sample `Outbox.Worker` against the Go adapters' rows: that worker publishes over RabbitMQ only, so it can only be run against a cloud after the sample gains a transport choice (restated caveat of PT-938 and PT-948). Run 3 ([49928091889](https://github.com/tomlazelle/PolyTransitProject/actions/runs/49928091889), commit `8a8777742b02113b1e1f23b5ebf11155f13fa88c`): the cross-SDK outbox interop jobs on both clouds, every writer against every dispatcher, 16 of 16 pairs on Azure Service Bus and 16 of 16 on AWS SNS/SQS (a Python consumer received each row under the id written, and the row ended `sent`); the per-SDK jobs passed again in the same run. Both clouds were deleted afterwards.

**Run 4 (2026-12-20, [50692734452](https://github.com/tomlazelle/PolyTransitProject/actions/runs/50692734452), commit `2624cdaa58afcef830ad7231ba78ed2de6b9fc24`, #295).** Both clouds, all four SDKs, every job and both sweeps passed (after a re-run of the four AWS SDK jobs, see below). New in this run, on a real namespace and a real account: the contract-notification listeners of all four SDKs (a subscription or queue per process, announcement received, resync, removed at stop) and Python's failed-message scenarios (dead-letter and parking counts, inspect, replay, SQS redrive after `maxReceiveCount`, a bad SNS subscription redriven to `<queue>__sdl`; a real SNS adds no `ERROR_CODE`/`ERROR_MESSAGE`). The first AWS attempt failed because the least-privilege role lacked `sqs:TagQueue`, which the listener needs to tag its queue; the policy above and `aws-up.sh` now include it, and the re-run passed. Still only emulator-tested: request/reply and the scheduling gateway on either cloud, and the failed-message admins of TypeScript, Go and .NET. Both clouds were deleted afterwards.

**Run 5 (2026-12-21 UTC, [50723821632](https://github.com/tomlazelle/PolyTransitProject/actions/runs/50723821632), commit `3cd5f43a25243a100f3f324aac9a820f3161fa37`, #402, #403, #404).** Both clouds, all four SDKs, every job and both sweeps passed. New in this run, on a real namespace and a real account: request/response in all four SDKs (#402), the failed-message admins of TypeScript, Go and .NET (#404), and the scheduling gateway dispatching to Azure Service Bus and AWS SNS/SQS with a Python client (#403; the matrix cannot carry it because the Python, TypeScript and Go scheduling cells are `gateway`, not native). Two earlier attempts at the run failed and were fixed (#409): the gateway jobs started the gateway before the registry listened, a .NET SQS redrive test raced a long poll the stopped consumer still had open, and a Go test read SQS's approximate count at once; one job was re-run after a Docker Hub pull timeout. The TypeScript and Go scheduling clients remain emulator-only. Both clouds were deleted afterwards.

**Run 6 (2026-12-24, [51629468022](https://github.com/tomlazelle/PolyTransitProject/actions/runs/51629468022), commit `5268bdd2827ddf1efe031c402793ae73e588f9c4`, `0.1.0-alpha.4`).** Both clouds, all four SDKs, every job, both sweeps and the summary passed. New in this run on a real namespace and a real account: the destination-name span change of the Azure Service Bus and AWS SNS/SQS adapters (#440). Both clouds were deleted afterwards.

### Local real-cloud runs, notifications and failed messages (2026-12-20, #295)

Run by hand from a developer machine against a disposable Standard Service Bus namespace and a real AWS account; run 4 below repeats them through the workflow, which is the recorded evidence. All passed, and the namespace's topics and queues and every `ptsmoke-` queue and topic were gone afterwards:

* **Python contract notifications** (`python/tests/test_notifications_live.py`): on Service Bus two processes each got their own `ntf-` subscription (Manage on the topic), both received the announcement, the resync ran, and stopping removed both subscriptions; the listener never creates the topic `polytransit.contracts` (infrastructure does). On AWS two processes each got a `__contracts__` queue and SNS subscription, both received the announcement and stopping removed both. SQS keeps listing a deleted queue for up to a minute, so the test polls.
* **Python failed messages** (`python/tests/test_failed_messages_live.py`): Azure event and command faults dead-lettered with reason `fault`, counted through the management API (`management-api`, exact), inspected and replayed to the failing application; a broker dead-letter (max delivery count 1) reports the broker's own `MaxDeliveryCountExceeded` with no failure stage. AWS command fault parked, counted, inspected and replayed; a message received past `max_receive_count` is redriven to the parking queue (no reason attribute); a subscription with no queue policy sends the undeliverable message to `<queue>__sdl`.
* **Finding:** a real SNS adds no `ERROR_CODE`/`ERROR_MESSAGE` to messages in a subscription dead-letter queue (with or without raw delivery); the emulators' tests had assumed it. The adapters read those attributes when present and otherwise report no reason, which is what "absent means null" requires; the guides now say so.
* **TypeScript, Go and .NET notification listeners** (`typescript/test/notifications-live.test.ts`, `go/azureservicebus/notifications_live_test.go`, `go/awssnssqs/notifications_live_test.go`, `ContractNotificationsLiveTests` in .NET) passed the same scenario on both clouds. The failed-message admins of TypeScript, Go and .NET have live tests too (`typescript/test/failed-messages-live.test.ts`, `go/azureservicebus/failed_messages_live_test.go`, `go/awssnssqs/failed_messages_live_test.go`, `FailedMessagesLiveTests` in .NET), run locally on 2026-12-20 and wired into the workflow; they were recorded in run 5. The notification tests of every SDK run side by side: each uses its own application name (and on AWS its own name prefix, so its own topic); the Azure topic `polytransit.contracts` is shared, created if missing and left for the namespace's deletion (the sweep matches only `smoke.*`). The Python Azure SDK drops a subscription's `user_metadata` when `auto_delete_on_idle` is set, so the Python test tracks its own subscription names instead.

### Request/response (2026-12-20, #402)

Each SDK has a live request/response test per cloud (`python/tests/test_requests_live.py`, `typescript/test/requests-live.test.ts`, `go/azureservicebus/requests_live_test.go`, `go/awssnssqs/requests_live_test.go`, `RequestResponseLiveTests`), run locally on a real namespace and a real account and wired into the workflow; recorded in run 5. On Service Bus the caller creates its session-enabled `<app>._reply` queue and gets typed answers, a rejection (`code`/`reason`) and five concurrent answers. On AWS the requesting process creates its own reply queue, a request to an unknown endpoint is `EndpointNotFound` (nothing created), and the reply queue is deleted at a graceful stop. A just-created command queue is not sendable at once on a real account, so the tests retry the first request for up to 90 s.

### Scheduling gateway (2026-12-20, #403)

The gateway was run locally from `dotnet run` against a real Service Bus namespace (`Gateway__Transport=azureservicebus`, `CreateIfMissing`) and a real AWS account (`awssnssqs`, `VerifyExisting` with the topic made first, prefix `ptsmoke-`), with the registry and PostgreSQL local, and the Python scheduling client tests (`python/tests/test_scheduling_azure_live.py`, `test_scheduling_aws_live.py`) passed against both: the gateway reports its transport, a scheduled event arrives on the real topic with the scheduled message id and the correlation id, a cancel before the due time publishes nothing, and a client expecting another transport refuses to start. On a real account the test makes the subscribed queue with the queue policy SNS needs (LocalStack does not check it) and removes its entities. The jobs `gateway-azure` and `gateway-aws` of the workflow repeat this on the runner (registry, gateway and PostgreSQL started there); recorded in run 5. The TypeScript and Go scheduling clients are only tested against the emulators: the gateway's HTTP contract is the same, so the Python client stands for them.

## Running manually

```bash
# Azure
export POLYTRANSIT_ASB_CONNECTION_STRING='Endpoint=sb://<your-namespace>...'
dotnet test dotnet/tests/PolyTransit.IntegrationTests --filter "FullyQualifiedName~AzureServiceBusRealNamespaceTests&Category!=LiveSweep"
# AWS (default credential chain and region)
export POLYTRANSIT_AWS_SMOKE=1 AWS_REGION=<region>
dotnet test dotnet/tests/PolyTransit.IntegrationTests --filter "FullyQualifiedName~AwsSnsSqsRealAwsTests"
```
