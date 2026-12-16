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

Not in these tests: the outbox redelivery message-id identity (the .NET set has it; the other SDKs' outbox tests need PostgreSQL, which these jobs do not provide, and are covered against the emulators), the AWS queue-policy check, and retry/redrive timing. The AWS tests were run against LocalStack (`AWS_ENDPOINT_URL`) and left nothing behind; the Azure tests need the management API the emulator lacks, so they were only compiled and type-checked. **No run against a real account is recorded for any SDK.**

Not covered live, by decision: retry/redrive timing (minutes of real waiting for little extra proof) and the broker-pause scenarios (a cloud cannot be paused). Those stay in the emulator suites.

## Opting in

1. Create the GitHub environment **`live-cloud`**. Add **required reviewers**, so every run waits for a human, and restrict deployment branches to `main`.
2. **Azure**: a dedicated, disposable **Standard-tier** namespace (topics need Standard). Add the secret `POLYTRANSIT_ASB_CONNECTION_STRING` to the environment, using a policy with Manage rights **on that namespace only**.
3. **AWS**: a dedicated, disposable account (or at least one with nothing else in it). Create an IAM role trusted by GitHub's OIDC provider for `repo:<owner>/<repo>:environment:live-cloud`,
   attach the policy below, and add the environment variables `POLYTRANSIT_AWS_ROLE_ARN` and `AWS_REGION`. No long-lived AWS keys are stored anywhere.
4. Run **Actions → Live cloud smoke → Run workflow** (choose Azure, AWS or both, and which SDKs: `dotnet,python,typescript,go`). Every job waits for the `live-cloud` environment's reviewer; they can all be approved at once. For a weekly run, also set the repository variable `POLYTRANSIT_LIVE_CLOUD_SCHEDULED=true`.

Least-privilege AWS policy (resources limited to the `ptsmoke-` prefix the tests use; `<region>` and `<account>` are yours):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow",
      "Action": ["sqs:CreateQueue","sqs:DeleteQueue","sqs:GetQueueUrl","sqs:GetQueueAttributes","sqs:SetQueueAttributes","sqs:SendMessage","sqs:ReceiveMessage","sqs:DeleteMessage","sqs:ChangeMessageVisibility","sqs:ListQueues"],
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

The tests have **not yet been run against real accounts** by the project maintainers; until a run with `success` exists, treat the cloud transports as emulator-verified only.

## Running manually

```bash
# Azure
export POLYTRANSIT_ASB_CONNECTION_STRING='Endpoint=sb://<your-namespace>...'
dotnet test dotnet/tests/PolyTransit.IntegrationTests --filter "FullyQualifiedName~AzureServiceBusRealNamespaceTests&Category!=LiveSweep"
# AWS (default credential chain and region)
export POLYTRANSIT_AWS_SMOKE=1 AWS_REGION=<region>
dotnet test dotnet/tests/PolyTransit.IntegrationTests --filter "FullyQualifiedName~AwsSnsSqsRealAwsTests"
```
