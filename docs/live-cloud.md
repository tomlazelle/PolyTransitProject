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

The Python AWS adapter has a gated test too (`test_real_aws_create_if_missing_then_events_flow_between_independent_subscribers` in `python/tests/test_aws_sns_sqs.py`, `POLYTRANSIT_AWS_REAL=1`, the default AWS credential chain and `AWS_REGION`): `CREATE_IF_MISSING` and an event fanned out to two applications; it is not part of the workflow yet, and no real run is recorded.

The Go AWS adapter has one too (`TestRealAWSCreateIfMissingRoundTrip` in `go/awssnssqs/transport_test.go`; `cd go/awssnssqs && POLYTRANSIT_AWS_REAL=1 AWS_REGION=<region> go test -run TestRealAWS ./...`, default credential chain): `CreateIfMissing`, an event between independent applications and a command to one of them. It uses the default `pt-` prefix, does **not** delete what it creates (topic `pt-conf_paw<random>`, its queues, and the command queue `pt-awreal1__conf_paw<random>__cmd` with its `__dlq`; remove them by hand), is not part of the workflow, and no real run is recorded.

The Python Azure adapter has one gated test of its own (`test_real_namespace_create_if_missing_then_events_flow_and_stay_unaltered` in `python/tests/test_azure_servicebus.py`, `POLYTRANSIT_ASB_REAL_CONNECTION_STRING`): `CREATE_IF_MISSING`, an event and a command end to end, the target rule, and a second start altering nothing. It is not part of the workflow yet, and no real run is recorded.

Not covered live, by decision: retry/redrive timing (minutes of real waiting for little extra proof) and the broker-pause scenarios (a cloud cannot be paused). Those stay in the emulator suites.

## Opting in

1. Create the GitHub environment **`live-cloud`**. Add **required reviewers**, so every run waits for a human, and restrict deployment branches to `main`.
2. **Azure**: a dedicated, disposable **Standard-tier** namespace (topics need Standard). Add the secret `POLYTRANSIT_ASB_CONNECTION_STRING` to the environment, using a policy with Manage rights **on that namespace only**.
3. **AWS**: a dedicated, disposable account (or at least one with nothing else in it). Create an IAM role trusted by GitHub's OIDC provider for `repo:<owner>/<repo>:environment:live-cloud`,
   attach the policy below, and add the environment variables `POLYTRANSIT_AWS_ROLE_ARN` and `AWS_REGION`. No long-lived AWS keys are stored anywhere.
4. Run **Actions → Live cloud smoke → Run workflow** (choose Azure, AWS or both). For a weekly run, also set the repository variable `POLYTRANSIT_LIVE_CLOUD_SCHEDULED=true`.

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

* Each job has a 20 minute timeout and the workflow's concurrency group never overlaps runs. Messages are a handful per test; the cost is in cents. Add a budget alarm to the account or namespace anyway.
* Every test generates unique `smoke...` names and deletes what it created in a `finally`. An always-run sweep step then removes anything an interrupted run left behind (and fails if a delete is refused): Azure entities named `smoke.*` and `smoke-*` (the Azure sweep test only runs with `POLYTRANSIT_LIVE_SWEEP=1`, which the workflow sets), AWS queues and topics prefixed `ptsmoke-`. **Use accounts and namespaces where nothing else has those names.**
* Credentials are only in the step environment (a masked secret, and an OIDC role for AWS); the tests never print a connection string or key.

## Evidence

Each run writes a summary (result, finish time in UTC, commit) to the run page and uploads the TRX results as an artifact for 90 days (`live-azure-results`, `live-aws-results`).
A final `summary` job lists each cloud's result: **`skipped` means nothing ran against that cloud, and only `success` is evidence.** (The weekly schedule without the opt-in variable, a run on a branch, or a manual run with
both boxes cleared all skip every cloud job; the manual one is failed on purpose.) So cite a run only when its summary shows `success`, with the run URL and date.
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
