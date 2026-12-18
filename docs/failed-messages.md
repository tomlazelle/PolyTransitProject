# Failed messages: what each transport does today

An audit, not a design. It records where a message goes when it cannot be processed, on each cloud transport in each SDK, what diagnostics are written, and which RabbitMQ behaviours have no cloud equivalent yet. Nothing here changes behaviour, and the [feature matrix](feature-matrix.md) `admin` cells are unchanged (still `unsupported` on both clouds).

Audited on 2026-12-17 against the head of `main` (after the `0.1.0-alpha.2` release). References are to files, functions and test names rather than line numbers, which drift. Tests marked *emulator* run against the Service Bus emulator or LocalStack; only the runs recorded in the [feature matrix](feature-matrix.md) (`live`) ran against a real cloud, and the matrix says which features they exercised.

**The reference is RabbitMQ.** A capability is marked `native` on a cloud only when it passes the same behavioural tests as RabbitMQ and the matrix and its generated Markdown are updated in the same change. Where a cloud cannot match, the refusal is explicit (`UnsupportedTransportCapabilityError` or the SDK's equivalent) and documented, never a quiet downgrade.

## The shared shape

The consumer pipeline is the same in all four SDKs: it decides a disposition (`Ack`, `Retry`, `Defer`, `Invalid`, `Fault`, `Discard`) and the adapter maps it onto the broker.

| Disposition | Azure Service Bus | AWS SNS/SQS | RabbitMQ (reference) |
| --- | --- | --- | --- |
| `Invalid` | dead-letter, reason `invalid` | send to the `__dlq` parking queue, `polytransit-parked-reason=invalid`, then delete | publish to `<queue>._invalid` with `x-invalid-*` headers |
| `Fault` (attempts exhausted) | dead-letter, reason `fault` | parking queue, reason `fault` | publish to `<queue>._error` with `x-error-*` headers |
| `Retry` | scheduled copy (fresh broker id, same `x-message-id`, `x-retry-count`/`-reason`/`-timestamp`), then complete the original | delayed copy (`DelaySeconds`, at most 900) with the same headers, then delete the original | delayed retry (see the RabbitMQ transport doc) |
| `Defer` | same copy, only `x-retry-reason` (the attempt is not spent) | same | same idea |
| Handler exception escapes, or a settle fails | abandon after 1 s; broker dead-letters at `MaxDeliveryCount` (reason `MaxDeliveryCountExceeded`, written by Azure) | abandon after 1 s (`ChangeMessageVisibility(0)`); SQS redrives to the parking queue at `maxReceiveCount`, **with no PolyTransit reason attribute** | n/a (the connection drops; the broker requeues) |

`MaxDeliveryCount` (Azure) and the redrive policy (AWS, default 10) are configured by the SDK only on entities it creates (`CreateIfMissing`); it never alters an existing queue or subscription.

Two destinations on AWS are easy to confuse: **SNS delivery failure** (SNS cannot deliver to a subscribed queue) and **SQS consumer failure** (a consumer keeps failing on a queue message). By default the SDK configures only the second (the SQS source-queue redrive policy); **.NET can also provision and read a subscription DLQ** when `SubscriptionDeadLetterQueue` is on ([aws-sns-sqs.md](aws-sns-sqs.md), #290), and no other SDK configures one, so there an SNS-to-SQS delivery failure (for example a broken queue policy) is not captured anywhere by PolyTransit. On Azure the SDK works only with the dead-letter queue of the subscription or command queue it consumes.

## Azure Service Bus

Events dead-letter on the subscription, commands on the queue `<endpoint>/<contract>._command`. Identity (`x-message-id`) survives every path. Code: `dotnet/src/PolyTransit.AzureServiceBus/AzureServiceBusTransport.cs`, `python/src/polytransit/azure_servicebus.py`, `typescript/src/azure-servicebus.ts`, `go/azureservicebus/transport.go` (look for the settle step that maps a disposition, and the publish error translation).

| Situation | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- |
| `Invalid` | reason `invalid`; properties `x-invalid-errors`, `-timestamp`, `-consumer` | reason `invalid`; diagnostics only in the description (`reason; x-invalid-errors=…`, 4096 chars), because that SDK cannot set properties | reason `invalid`; description plus the same properties | reason `invalid`; description plus properties |
| `Fault` | reason `fault`; `x-error-timestamp`, `x-error-consumer` | reason `fault`; diagnostics in the description | reason `fault`; properties | reason `fault`; properties |
| Broker dead-letter at max delivery | `MaxDeliveryCountExceeded`, default 10 | same | same | same |
| Publish to a missing topic | `TransportResourceMissingException`, not sent | `TransportResourceMissingError` | `TransportResourceMissingError` | `ResourceMissingError` |
| Missing subscription | startup fails naming it, nothing created | same | same | same |
| Command to a missing queue | `EndpointNotFoundException`, unroutable | `EndpointNotFoundError` | `EndpointNotFoundError` | `EndpointNotFoundError` |
| Timeout or communication fault | `PublishOutcomeUnknownException` | unknown | unknown | `ErrPublishOutcomeUnknown` |

Tests (emulator unless noted):
- **.NET** (`dotnet/tests/PolyTransit.IntegrationTests/AzureServiceBusReliabilityTests.cs`): `A_dead_lettered_message_keeps_its_identity_the_reason_and_diagnostic_properties` (Invalid and Fault), `A_handler_that_throws_is_given_back_without_a_hot_loop_and_the_broker_dead_letters_it_at_max_delivery_count`, `A_replay_made_with_the_documented_recipe_…`; `AzureServiceBusTransportConformanceTests` for the publish outcomes; `Commands_missing_endpoints_and_dead_lettering_work_on_a_real_namespace` (live).
- **Python** (`python/tests/test_azure_servicebus*.py`): `test_a_payload_that_breaks_the_contract_is_refused_before_anything_is_sent_and_a_bad_message_is_dead_lettered`, `test_a_message_that_keeps_failing_is_dead_lettered_with_the_fault_reason_only_for_that_application`, `test_infrastructure_failures_hit_the_brokers_delivery_limit_and_the_message_is_dead_lettered_not_lost`, `test_a_missing_topic_is_reported_not_sent_and_never_created`, `test_a_missing_subscription_fails_startup_naming_it_and_nothing_is_created`. No test asserts the Python description diagnostics.
- **TypeScript** (`typescript/test/azure-servicebus*.test.ts`): the same scenarios by name ("dead-letters a message that keeps failing, with the fault reason, only for that application", "dead-letters a message that keeps failing on infrastructure at the broker's delivery limit, not losing it", "reports a missing topic as not sent and never creates it").
- **Go** (`go/azureservicebus/`): `TestAMessageThatBreaksItsContractOnReceiptIsDeadLetteredAsInvalidAndTheHandlerIsNotCalled`, `TestAMessageThatKeepsFailingIsDeadLetteredWithTheFaultReasonForThatApplicationOnly`, `TestAMessageThatCannotBeSettledIsDeadLetteredAtTheBrokersDeliveryLimitNotLost`, `TestAMissingTopicIsNotSentAndNeverCreated`.

Inspect and count: the library `AzureFailedMessageAdmin` in .NET ([azure-service-bus.md](azure-service-bus.md#operating-it), #286); Python (`polytransit.azure_servicebus_admin`, [guide](azure-service-bus-python.md#failed-messages-inspect-count-replay), #291) and TypeScript (`AzureFailedMessageAdmin` from `polytransit/azure-servicebus`, [guide](azure-service-bus-typescript.md#failed-messages-inspect-count-replay), #292) have the same library, and so does Go (`FailedMessageAdmin` in `go/azureservicebus`, [guide](azure-service-bus-go.md#failed-messages-inspect-count-replay), #293; it cannot open the transfer dead-letter queue, the Azure SDK for Go has no such sub-queue). Replay: .NET `ReplayEventsAsync`/`ReplayCommandsAsync` (#287), Python `replay_events`/`replay_commands`, TypeScript `replayEvents`/`replayCommands`, Go `ReplayEvents`/`ReplayCommands`; purge: not offered. The hand-written replay recipe it replaces exists ([azure-service-bus.md](azure-service-bus.md), .NET code; the other SDKs point to it) and `A_replay_made_with_the_documented_recipe_…` proves it; Python, TypeScript and Go each have a replay-identity test of the recipe. Depth and counts are left to Azure Monitor; the .NET meter `polytransit.asb.settled{disposition}` counts settlements.

## AWS SNS/SQS

Events use a per-application queue `pt-<app>__<contract>` with the parking queue `…__dlq`; commands use `…__cmd` with `…__cmd__dlq`. Parking writes to the parking queue first and then deletes the original, so a crash in between duplicates a message and never loses it. `polytransit-parked-detail` is capped at 1024 characters. Code: `dotnet/src/PolyTransit.AwsSnsSqs/AwsSnsSqsTransport.cs` (`ParkAsync`), `python/src/polytransit/aws_sns_sqs.py` (`_park`), `typescript/src/aws-sns-sqs.ts` (`park`), `go/awssnssqs/transport.go` (`park`).

| Situation | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- |
| `Invalid` | parked, reason `invalid`, `x-invalid-*` headers (ParkAsync` ) | same (_park` ) | same (park` ) | same (park` ) |
| `Fault` | retry copies, then parked, reason `fault`, `x-error-*` | same | same | same |
| No `polytransit-headers` | parked, reason `unrecognized` | same | same | same |
| Exception escapes, settle fails, visibility expires | SQS redrives at `maxReceiveCount`; **no reason attribute** (policy ) | same | same | same |
| Publish to a missing topic | `TransportResourceMissingException`, not sent | `TransportResourceMissingError` | `TransportResourceMissingError` | `ResourceMissingError` |
| Command to a missing queue | `EndpointNotFoundException`, unroutable | `EndpointNotFoundError` | `EndpointNotFoundError` | `EndpointNotFoundError` |
| Throttled, or the queue lookup fails | `TransportUnavailableException`, not sent | same | same | `ErrTransportUnavailable` |
| Denied, bad parameter, KMS refusal | `PublishRejectedException` | rejected | rejected | `ErrPublishRejected` |
| Topic with no subscription | accepted and dropped; **no unroutable detection** | same | same | same |

Tests (LocalStack unless noted):
- **.NET**: `AwsSnsSqsReliabilityTests.A_parked_message_keeps_its_identity_the_reason_and_diagnostic_headers_and_is_never_redelivered` (Invalid and Fault), `A_handler_that_throws_is_given_back_paced_and_sqs_moves_it_to_the_parking_queue_at_max_receive_count`, `A_replay_made_with_the_documented_recipe_…`, `The_parking_queue_depth_is_reported_for_monitoring`; `AwsSnsSqsTests.An_invalid_command_is_parked_with_its_errors_and_never_redelivered`, `A_publish_to_a_topic_that_does_not_exist_is_not_sent`, `A_command_to_a_missing_endpoint_is_reported_and_names_the_queue`; live: `A_message_that_always_fails_is_moved_by_sqs_…on_real_aws`.
- **Python** (`test_aws_sns_sqs.py`, `test_aws_sns_sqs_reliability.py`): `test_a_payload_that_breaks_the_contract_is_refused_before_anything_is_sent_and_a_bad_message_is_parked`, `test_a_message_that_keeps_failing_is_parked_with_the_fault_reason_only_for_that_application`, `test_every_disposition_maps_to_its_sqs_operation_with_no_silent_loss`, `test_infrastructure_failures_hit_the_redrive_limit_and_the_message_is_parked_not_lost`, `test_a_missing_topic_is_reported_not_sent_and_never_created`.
- **TypeScript** (`aws-sns-sqs.test.ts`, `aws-sns-sqs-reliability.test.ts`): the same scenarios by name ("parks a message that keeps failing on infrastructure at the redrive limit, not losing it").
- **Go** (`go/awssnssqs/`): `TestAMessageThatBreaksItsContractOnReceiptIsParkedAsInvalidAndTheHandlerIsNotCalled`, `TestAMessageThatKeepsFailingIsParkedWithTheFaultReasonForThatApplicationOnly`, `TestEveryDispositionMapsToItsSQSOperationWithNoSilentLoss`, `TestAMessageThatCannotBeSettledIsParkedAtTheRedriveLimitNotLost` (asserts the reason attribute is empty), `TestAMissingTopicIsNotSentAndNeverCreated`.

Inspect and count: .NET `AwsFailedMessageAdmin` ([aws-sns-sqs.md](aws-sns-sqs.md), #288) and Python `polytransit.aws_sns_sqs_admin` ([aws-sns-sqs-python.md](aws-sns-sqs-python.md#failed-messages-inspect-count-replay), #291); replay: `ReplayEventsAsync`/`ReplayCommandsAsync` (#289) and `replay_events`/`replay_commands`; and TypeScript `AwsFailedMessageAdmin` from `polytransit/aws-sns-sqs` ([guide](aws-sns-sqs-typescript.md#failed-messages-inspect-count-replay), #292) with `replayEvents`/`replayCommands`; and Go `FailedMessageAdmin` in `go/awssnssqs` ([guide](aws-sns-sqs-go.md#failed-messages-inspect-count-replay), #293) with `ReplayEvents`/`ReplayCommands`; purge: no SDK tool. The documented replay recipe ([aws-sns-sqs.md](aws-sns-sqs.md)) receives from the parking queue, strips `x-retry-*`, `x-error-*` and `x-invalid-*`, sets `x-replay-count`, `x-replayed-at` and `x-replayed-from`, sends to the source queue (not the topic) and deletes the parked copy; each SDK has a replay-identity test of it. SQS's own message-move task suits redriven messages and is the wrong tool for `fault` and `invalid` ones (their headers would be replayed). Only .NET exposes a parking-depth gauge (`polytransit.aws.parking_depth{queue}`); the other SDKs rely on CloudWatch.

## RabbitMQ reference and the gaps

RabbitMQ writes `<queue>._invalid` and `<queue>._error` and ships `polytransit-admin` (`dotnet/src/PolyTransit.Admin`, library `FailedMessageAdmin`; Python `polytransit.admin`, TypeScript `polytransit/admin`, Go `ReplayFailed`): `inspect <queue> [--limit] [--show-payload]` and `replay <queue> [--id] [--limit] [--dry-run]` ([replay guide](https://tomlazelle.github.io/PolyTransitProject/operations/replay)).

Behaviours with **no cloud equivalent yet** (each is a candidate for the [capability model](failed-messages-design.md), never an assumption that a cloud must copy RabbitMQ):

1. **Inspect**: a summary of messageId, kind, original queue, contract and version, reason, failed-at, consumer, retry and replay counts, size; payload hidden by default. Clouds: portal, console or the provider SDK only.
2. **Replay as a tool and a library**, with `--dry-run`, `--id` and `--limit` selection, bounded batches and an `incomplete` report. Clouds: a documented recipe.
3. **Confirmed replay**: the original is removed only after the broker confirms the copy. The recipes say so in prose and are tested once per SDK, but no shipped code enforces it.
4. **A recorded replay target**: RabbitMQ stamps `x-original-queue`; cloud parked and dead-lettered messages carry none, so the operator derives the source entity from its name.
5. **A uniform reason**: RabbitMQ writes the reason in headers. A cloud message that the broker itself moved (Azure max delivery, SQS redrive) carries no PolyTransit diagnostics, and on AWS no reason at all, so "kept failing" and "the process crashed" are indistinguishable without logs. On Azure Python writes diagnostics only in the description, which is not machine-readable.
6. **Counts and depth** of failed messages: only the .NET AWS adapter has a gauge; elsewhere use Azure Monitor or CloudWatch.
7. **Unroutable detection on events**: RabbitMQ can fail a mandatory publish with no queue bound (`FailOnUnroutable`); an SNS topic with no subscription accepts and drops (`aws-sns-sqs.md`).
8. **SNS delivery failure** is configured and observed nowhere (see above).
9. **Purge or discard** exists nowhere, RabbitMQ included.

## What stays unchanged

The wire protocol and the canonical envelope are untouched by this audit, and the matrix `admin` cells still say `unsupported` for the cloud transports (evidence `net-cloud-limits`, which now also cites this document).
