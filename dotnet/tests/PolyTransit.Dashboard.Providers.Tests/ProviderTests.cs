using System.Reflection;
using PolyTransit.Dashboard.Providers;
using PolyTransit.Transport;
using AwsAdmin = PolyTransit.AwsSnsSqs.Admin;
using AzureAdmin = PolyTransit.AzureServiceBus.Admin;
using RabbitAdmin = PolyTransit.RabbitMQ.Admin;

namespace PolyTransit.Dashboard.Providers.Tests;

public class ProviderTests
{
    private static readonly FailedMessageDestination RabbitErr = new("rabbit-err", MessageKind.Event, Queue: "billing.OrderPlaced._error");
    private static readonly FailedMessageDestination RabbitInv = new("rabbit-inv", MessageKind.Event, Queue: "billing.OrderPlaced._invalid");
    private static readonly FailedMessageDestination AzureEvt = new("az-evt", MessageKind.Event, Contract: "OrderPlaced", Application: "billing");
    private static readonly FailedMessageDestination AzureCmd = new("az-cmd", MessageKind.Command, Contract: "ShipOrder", Application: "shipping");
    private static readonly FailedMessageDestination AzureXfer = new("az-xfer", MessageKind.Event, FailureSource.TransferDeadLetter, "OrderPlaced", "billing");
    private static readonly FailedMessageDestination AwsEvt = new("aws-evt", MessageKind.Event, Contract: "OrderPlaced", Application: "billing");
    private static readonly FailedMessageDestination AwsSdl = new("aws-sdl", MessageKind.Event, FailureSource.SubscriptionDeliveryDeadLetter, "OrderPlaced", "billing");

    private static FailedMessageProviderOptions Opts(bool replay = true, params FailedMessageDestination[] d) => new("prod", d, replay);

    private static RabbitMqFailedMessageProvider Rabbit(FakeRabbit f, bool replay = true) => new(f, Opts(replay, RabbitErr, RabbitInv));
    private static AzureServiceBusFailedMessageProvider Azure(FakeAzure f, bool replay = true) => new(f, Opts(replay, AzureEvt, AzureCmd, AzureXfer));
    private static AwsSnsSqsFailedMessageProvider Aws(FakeAws f, bool replay = true, bool sdl = false) => new(f, Opts(replay, AwsEvt, AwsSdl), "pt-", sdl);

    // ---- AC-1: one shape for every provider, unavailable fields marked ----

    [Fact]
    public async Task Every_provider_returns_the_same_record_and_marks_missing_fields_unavailable()
    {
        var rabbit = new FakeRabbit(); rabbit.Messages.Add(Make.Rabbit("r1"));
        var azure = new FakeAzure(); azure.Records.Add(Make.Record("a1", "azure-service-bus"));
        var aws = new FakeAws(); aws.Records.Add(Make.Record("s1", "aws-sns-sqs"));

        var all = new List<DashboardFailedMessage>
        {
            (await Rabbit(rabbit).InspectAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection())).Records.Single(),
            (await Azure(azure).InspectAsync(Make.Scope(), "az-evt", new FailedMessageSelection())).Records.Single(),
            (await Aws(aws).InspectAsync(Make.Scope(), "aws-evt", new FailedMessageSelection())).Records.Single(),
        };

        Assert.All(all, m =>
        {
            Assert.Equal("prod", m.Environment);
            Assert.Equal(MessageKind.Event, m.MessageKind);
            Assert.Equal(FailureSource.ConsumerParking, m.FailureSource);
            Assert.Equal(FieldQuality.Unavailable, m.Quality["SourceApplication"]);   // no broker supplies it here
            Assert.Equal(FieldQuality.Unavailable, m.Quality["Attempts"]);
            Assert.Null(m.Attempts);
            Assert.Equal(FieldQuality.Exact, m.Quality["Contract"]);
            Assert.Null(m.Payload);
        });
        Assert.Equal(["rabbitmq", "azure-service-bus", "aws-sns-sqs"], all.Select(m => m.Provider));
        Assert.Equal([InspectionEffect.GetAndRequeue, InspectionEffect.None, InspectionEffect.ReceiveAndRelease], all.Select(m => m.InspectionEffect));
    }

    [Fact]
    public async Task RabbitMq_attempts_are_not_inferred_from_the_retry_header_and_the_failure_stage_follows_the_queue()
    {
        var f = new FakeRabbit();
        f.Messages.Add(Make.Rabbit("e1", "error"));
        var error = (await Rabbit(f).InspectAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection())).Records.Single();
        f.Messages.Clear(); f.Messages.Add(Make.Rabbit("i1", "invalid"));
        var invalid = (await Rabbit(f).InspectAsync(Make.Scope(), "rabbit-inv", new FailedMessageSelection())).Records.Single();

        Assert.Null(error.Attempts);
        Assert.Equal(FailureStage.ConsumerProcessing, error.FailureStage);
        Assert.Equal(FailureStage.Validation, invalid.FailureStage);
        Assert.Equal(DateTimeOffset.Parse("2026-12-30T10:00:00Z"), error.LastFailedAt);
        Assert.Null(error.FirstFailedAt);
    }

    [Fact]
    public async Task A_broker_move_with_no_reason_has_an_unknown_stage_and_says_so()
    {
        var aws = new FakeAws(); aws.Records.Add(Make.Record("s1", "aws-sns-sqs", stage: null));
        var r = (await Aws(aws).InspectAsync(Make.Scope(), "aws-evt", new FailedMessageSelection())).Records.Single();
        Assert.Null(r.FailureStage);
        Assert.Equal(FieldQuality.Unavailable, r.Quality["FailureStage"]);
    }

    [Fact]
    public async Task The_payload_is_asked_for_only_when_requested_and_never_by_default()
    {
        var f = new FakeRabbit(); f.Messages.Add(Make.Rabbit("r1"));
        await Rabbit(f).InspectAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection());
        Assert.False(f.LastShowPayload);
        await Rabbit(f).InspectAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection(), includePayload: true);
        Assert.True(f.LastShowPayload);
    }

    [Fact]
    public async Task Naming_ids_returns_only_those_and_a_full_scan_is_flagged_incomplete()
    {
        var f = new FakeRabbit();
        for (var i = 0; i < 1000; i++) f.Messages.Add(Make.Rabbit("m" + i));
        var result = await Rabbit(f).InspectAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection(["m3", "m7"]));
        Assert.Equal(["m3", "m7"], result.Records.Select(r => r.MessageId));
        Assert.True(result.Incomplete);   // the scan reached its cap: more may exist
        Assert.Null(result.Continuation);

        f.Messages.RemoveRange(10, 990);
        Assert.False((await Rabbit(f).InspectAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection(Limit: 20))).Incomplete);
    }

    // ---- AC-2: count value, quality, method, sampled-at ----

    [Fact]
    public async Task RabbitMq_count_is_the_ready_message_count_and_exact()
    {
        var f = new FakeRabbit { Depth = 7 };
        var now = DateTimeOffset.Parse("2026-12-30T12:00:00Z");
        var p = new RabbitMqFailedMessageProvider(f, Opts(true, RabbitErr), new FixedClock(now));
        var c = await p.CountAsync(Make.Scope(), "rabbit-err");
        Assert.Equal((7L, CountQuality.Exact, "ready-count", now), (c.Value, c.Quality, c.Method, c.SampledAt));
    }

    [Theory]
    [InlineData(5L, true, "management-api", CountQuality.Exact)]
    [InlineData(5L, true, "peek", CountQuality.Exact)]
    [InlineData(10000L, false, "peek", CountQuality.BoundedScan)]
    public async Task Azure_count_quality_follows_the_method_and_whether_the_scan_finished(long n, bool exact, string method, CountQuality quality)
    {
        var f = new FakeAzure { Count = new FailedMessageCount(n, exact, method) };
        var c = await Azure(f).CountAsync(Make.Scope(), "az-evt");
        Assert.Equal((n, quality, method), (c.Value, c.Quality, c.Method));
    }

    [Fact]
    public async Task Aws_count_is_approximate_for_parking_and_subscription_queues()
    {
        var f = new FakeAws { Count = new FailedMessageCount(3, false, "sqs-approximate") };
        var p = Aws(f, sdl: true);
        Assert.Equal(CountQuality.Approximate, (await p.CountAsync(Make.Scope(), "aws-evt")).Quality);
        Assert.Equal(CountQuality.Approximate, (await p.CountAsync(Make.Scope(), "aws-sdl")).Quality);
        Assert.Equal(["count-events OrderPlaced billing", "count-subscription OrderPlaced billing"], f.Calls);
    }

    // ---- AC-3 / AC-4: capabilities ----

    [Fact]
    public void A_read_only_identity_reports_inspect_and_count_but_not_replay_with_a_reason()
    {
        var caps = Rabbit(new FakeRabbit(), replay: false).GetCapabilities(Make.Scope());
        Assert.True(caps.Inspect.Allowed);
        Assert.True(caps.Count.Allowed);
        Assert.False(caps.Replay.Allowed);
        Assert.Contains("read-only", caps.Replay.Reason);
    }

    [Fact]
    public void Transfer_dead_letter_and_subscription_delivery_dead_letter_are_separate_explicit_capabilities()
    {
        var azure = Azure(new FakeAzure()).GetCapabilities(Make.Scope());
        Assert.True(azure.TransferDeadLetter.Allowed);
        Assert.False(azure.SubscriptionDeliveryDeadLetter.Allowed);

        var awsOff = Aws(new FakeAws()).GetCapabilities(Make.Scope());
        Assert.False(awsOff.TransferDeadLetter.Allowed);
        Assert.False(awsOff.SubscriptionDeliveryDeadLetter.Allowed);
        Assert.Contains("not enabled", awsOff.SubscriptionDeliveryDeadLetter.Reason);

        Assert.True(Aws(new FakeAws(), sdl: true).GetCapabilities(Make.Scope()).SubscriptionDeliveryDeadLetter.Allowed);

        var rabbit = Rabbit(new FakeRabbit()).GetCapabilities(Make.Scope());
        Assert.False(rabbit.TransferDeadLetter.Allowed);
        Assert.False(rabbit.SubscriptionDeliveryDeadLetter.Allowed);
    }

    [Fact]
    public async Task A_subscription_delivery_destination_is_refused_when_unsupported_and_never_merged_with_the_parking_queue()
    {
        var f = new FakeAws();
        var p = Aws(f, sdl: false);
        var ex = await Assert.ThrowsAsync<FailedMessageProviderException>(() => p.InspectAsync(Make.Scope(), "aws-sdl", new FailedMessageSelection()));
        Assert.Equal(ProviderFailureKind.Unsupported, ex.Kind);
        Assert.Empty(f.Calls);

        var info = p.ListDestinations(Make.Scope()).Items.Single(i => i.Destination.Id == "aws-sdl");
        Assert.False(info.Capabilities.Inspect.Allowed);
        Assert.EndsWith("__sdl", info.NativeAddress);
        Assert.EndsWith("__dlq", p.ListDestinations(Make.Scope()).Items.Single(i => i.Destination.Id == "aws-evt").NativeAddress);
    }

    [Fact]
    public async Task Azure_transfer_dead_letter_is_read_with_the_transfer_source_and_cannot_be_replayed()
    {
        var f = new FakeAzure(); f.Records.Add(Make.Record("t1", "azure-service-bus", FailureStage.Forwarding));
        var p = Azure(f);
        var r = (await p.InspectAsync(Make.Scope(), "az-xfer", new FailedMessageSelection())).Records.Single();
        Assert.Equal(AzureAdmin.FailedMessageSource.TransferDeadLetter, f.LastSource);
        Assert.Equal(FailureSource.TransferDeadLetter, r.FailureSource);
        Assert.Equal(FailureStage.Forwarding, r.FailureStage);
        Assert.EndsWith("/$Transfer/$deadletterqueue", r.NativeAddress);
        var ex = await Assert.ThrowsAsync<FailedMessageProviderException>(() => p.ReplayAsync(Make.Scope(), "az-xfer", new FailedMessageSelection(["t1"]), dryRun: false));
        Assert.Equal(ProviderFailureKind.Unsupported, ex.Kind);
    }

    [Fact]
    public void Destinations_that_do_not_fit_the_provider_are_refused_at_configuration()
    {
        Assert.Throws<ArgumentException>(() => new RabbitMqFailedMessageProvider(new FakeRabbit(), Opts(true, new FailedMessageDestination("x", MessageKind.Event, Queue: "billing.OrderPlaced"))));
        Assert.Throws<ArgumentException>(() => new RabbitMqFailedMessageProvider(new FakeRabbit(), Opts(true, AzureXfer with { Queue = "a._error" })));
        Assert.Throws<ArgumentException>(() => new AzureServiceBusFailedMessageProvider(new FakeAzure(), Opts(true, AwsSdl)));
        Assert.Throws<ArgumentException>(() => new AwsSnsSqsFailedMessageProvider(new FakeAws(), Opts(true, AzureXfer)));
        Assert.Throws<ArgumentException>(() => new AwsSnsSqsFailedMessageProvider(new FakeAws(), Opts(true, AwsSdl with { Kind = MessageKind.Command })));
        Assert.Throws<ArgumentException>(() => new AzureServiceBusFailedMessageProvider(new FakeAzure(), Opts(true, AzureEvt, AzureEvt)));
    }

    // ---- AC-5 / AC-6: replay outcomes, dry run, targets ----

    [Fact]
    public async Task Dry_run_lists_every_target_and_would_replay_without_settling()
    {
        var f = new FakeRabbit
        {
            Report = new RabbitAdmin.ReplayReport(true, [new RabbitAdmin.ReplayedMessage(Make.Rabbit("a"), "billing.OrderPlaced")], [], null, false),
        };
        var report = await Rabbit(f).ReplayAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection(["a"]), dryRun: true);
        Assert.True(report.DryRun);
        var item = Assert.Single(report.Items);
        Assert.Equal(("a", ReplayOutcome.WouldReplay, "billing.OrderPlaced"), (item.MessageId, item.Outcome, item.Target));
        Assert.True(f.LastReplay!.Value.DryRun);
    }

    [Fact]
    public async Task RabbitMq_reports_one_outcome_per_requested_id()
    {
        var f = new FakeRabbit
        {
            Report = new RabbitAdmin.ReplayReport(false, [new RabbitAdmin.ReplayedMessage(Make.Rabbit("ok"), "billing.OrderPlaced")], ["gone"],
                new RabbitAdmin.ReplayFailure("bad", "billing.OrderPlaced", "queue does not exist"), false),
        };
        var report = await Rabbit(f).ReplayAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection(["ok", "gone", "bad", "later"]), dryRun: false);
        var by = report.Items.ToDictionary(i => i.MessageId!);
        Assert.Equal(ReplayOutcome.Replayed, by["ok"].Outcome);
        Assert.Equal(ReplayOutcome.NotFound, by["gone"].Outcome);
        Assert.Equal(ReplayOutcome.Failed, by["bad"].Outcome);
        Assert.Equal("queue does not exist", by["bad"].Detail);
        Assert.Equal(ReplayOutcome.Incomplete, by["later"].Outcome);   // the run stopped at the failure
        Assert.Equal(4, report.Items.Count);
        Assert.True(report.Incomplete);
        Assert.Equal("queue does not exist", report.Failure);
    }

    [Fact]
    public async Task Azure_and_aws_report_what_they_say_and_mark_the_rest_incomplete_with_the_reason_not_known()
    {
        var az = new FakeAzure { Report = new AzureAdmin.ReplayReport(["a"], false, null, false) };
        var report = await Azure(az).ReplayAsync(Make.Scope(), "az-evt", new FailedMessageSelection(["a", "b"]), dryRun: false);
        Assert.Equal([("a", ReplayOutcome.Replayed), ("b", ReplayOutcome.Incomplete)], report.Items.Select(i => (i.MessageId!, i.Outcome)));
        Assert.Equal(ReplayMapping.NotReported, report.Items[1].Detail);

        var aws = new FakeAws { Report = new AwsAdmin.ReplayReport(["a"], ["u"], false, null, false) };
        var report2 = await Aws(aws).ReplayAsync(Make.Scope(), "aws-evt", new FailedMessageSelection(["a", "u", "x"]), dryRun: false);
        Assert.Equal([("a", ReplayOutcome.Replayed), ("u", ReplayOutcome.Unreplayable), ("x", ReplayOutcome.Incomplete)], report2.Items.Select(i => (i.MessageId!, i.Outcome)));
    }

    [Fact]
    public async Task A_send_the_broker_did_not_accept_is_failed_and_one_that_timed_out_is_unknown_in_every_provider()
    {
        var rabbit = new FakeRabbit { Report = new RabbitAdmin.ReplayReport(false, [], [], new RabbitAdmin.ReplayFailure("b", "q", "timed out", OutcomeUnknown: true), false) };
        Assert.Equal(ReplayOutcome.Unknown, (await Rabbit(rabbit).ReplayAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection(["b"]), dryRun: false)).Items.Single().Outcome);

        var az = new FakeAzure { Report = new AzureAdmin.ReplayReport(["a"], false, "refused", false, "b", false) };
        var refused = await Azure(az).ReplayAsync(Make.Scope(), "az-evt", new FailedMessageSelection(["a", "b", "c"]), dryRun: false);
        Assert.Equal([("a", ReplayOutcome.Replayed), ("b", ReplayOutcome.Failed), ("c", ReplayOutcome.Incomplete)], refused.Items.Select(i => (i.MessageId!, i.Outcome)));
        az.Report = new AzureAdmin.ReplayReport(["a"], false, "timeout", false, "b", true);
        Assert.Equal(ReplayOutcome.Unknown, (await Azure(az).ReplayAsync(Make.Scope(), "az-evt", new FailedMessageSelection(["a", "b"]), dryRun: false)).Items.Single(i => i.MessageId == "b").Outcome);

        var aws = new FakeAws { Report = new AwsAdmin.ReplayReport(["a"], [], false, "timeout", false, "b", true) };
        Assert.Equal(ReplayOutcome.Unknown, (await Aws(aws).ReplayAsync(Make.Scope(), "aws-evt", new FailedMessageSelection(["a", "b"]), dryRun: false)).Items.Single(i => i.MessageId == "b").Outcome);
    }

    [Fact]
    public async Task An_azure_event_is_replayed_to_the_failing_application_only_and_a_command_to_its_queue()
    {
        var f = new FakeAzure { Report = new AzureAdmin.ReplayReport(["e1"], false, null, true) };
        var p = Azure(f);
        var report = await p.ReplayAsync(Make.Scope(), "az-evt", new FailedMessageSelection(["e1"]), dryRun: true);
        Assert.Equal("replay-events OrderPlaced billing", f.Calls.Single());
        Assert.Contains("addressed to application 'billing' only", report.Items.Single().Target);

        f.Calls.Clear();
        f.Report = new AzureAdmin.ReplayReport(["c1"], false, null, true);
        var cmd = await p.ReplayAsync(Make.Scope(), "az-cmd", new FailedMessageSelection(["c1"]), dryRun: true);
        Assert.Equal("replay-commands shipping ShipOrder", f.Calls.Single());
        Assert.DoesNotContain("addressed", cmd.Items.Single().Target);
    }

    [Fact]
    public async Task An_aws_replay_targets_the_source_queue_not_the_topic()
    {
        var f = new FakeAws { Report = new AwsAdmin.ReplayReport(["e1"], [], false, null, true) };
        var report = await Aws(f).ReplayAsync(Make.Scope(), "aws-evt", new FailedMessageSelection(["e1"]), dryRun: true);
        var target = report.Items.Single().Target!;
        Assert.StartsWith("pt-", target);
        Assert.DoesNotContain("__dlq", target);
        Assert.DoesNotContain("topic", target, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task A_stopped_run_is_flagged_incomplete_and_carries_the_providers_explanation()
    {
        var f = new FakeAzure { Report = new AzureAdmin.ReplayReport(["a"], false, "The copy of b was not accepted; the original stays in the dead-letter queue and the replay stopped.", false) };
        var report = await Azure(f).ReplayAsync(Make.Scope(), "az-evt", new FailedMessageSelection(["a", "b"]), dryRun: false);
        Assert.True(report.Incomplete);
        Assert.Contains("stays in the dead-letter queue", report.Failure);
        Assert.Equal(ReplayOutcome.Incomplete, report.Items.Single(i => i.MessageId == "b").Outcome);
    }

    // ---- Edge cases ----

    [Fact]
    public async Task A_timeout_during_a_live_replay_is_unknown_never_unsent()
    {
        var f = new FakeRabbit { Throw = new TimeoutException("no answer") };
        var report = await Rabbit(f).ReplayAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection(["a", "b"]), dryRun: false);
        Assert.All(report.Items, i => Assert.Equal(ReplayOutcome.Unknown, i.Outcome));
        Assert.Equal(2, report.Items.Count);
        Assert.Contains("duplicate is possible", report.Items[0].Detail);
        Assert.Contains("earlier in this request may already have been replayed", report.Items[0].Detail);
        Assert.True(report.Incomplete);
    }

    [Fact]
    public async Task A_timeout_in_a_dry_run_is_an_error_not_an_unknown_send()
    {
        var f = new FakeRabbit { Throw = new TimeoutException("no answer") };
        var ex = await Assert.ThrowsAsync<FailedMessageProviderException>(() => Rabbit(f).ReplayAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection(["a"]), dryRun: true));
        Assert.Equal(ProviderFailureKind.Failed, ex.Kind);
        Assert.DoesNotContain("no answer", ex.Message);   // the broker's text is kept as the inner exception, never shown
        Assert.IsType<TimeoutException>(ex.InnerException);
    }

    [Fact]
    public async Task An_empty_selection_replays_nothing_and_touches_no_broker()
    {
        var f = new FakeRabbit();
        var ex = await Assert.ThrowsAsync<FailedMessageProviderException>(() => Rabbit(f).ReplayAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection([]), dryRun: false));
        Assert.Equal(ProviderFailureKind.NotFound, ex.Kind);
        Assert.Null(f.LastReplay);
        await Assert.ThrowsAsync<FailedMessageProviderException>(() => Rabbit(f).InspectAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection([])));
    }

    [Fact]
    public async Task Naming_ids_scans_without_payloads_and_reads_bodies_only_for_the_matches_when_asked()
    {
        var f = new FakeRabbit();
        f.Messages.Add(Make.Rabbit("a", payload: "{\"n\":1}")); f.Messages.Add(Make.Rabbit("b"));
        var p = Rabbit(f);
        var plain = await p.InspectAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection(["a"]));
        Assert.False(f.LastShowPayload);
        Assert.Null(plain.Records.Single().Payload);

        var withBody = await p.InspectAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection(["a"]), includePayload: true);
        Assert.True(f.LastShowPayload);   // the second pass asked for bodies

        f.Messages.Clear();
        f.LastShowPayload = null;
        var none = await p.InspectAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection(["zzz"]), includePayload: true);
        Assert.Empty(none.Records);
        Assert.False(f.LastShowPayload);  // nothing matched: no body was ever requested
    }

    [Fact]
    public async Task Broker_entity_errors_become_missing_resource_and_unknown_errors_become_failed_without_leaking_text()
    {
        var azure = new FakeAzure { Throw = new global::Azure.Messaging.ServiceBus.ServiceBusException("secret-namespace.servicebus.windows.net not found", global::Azure.Messaging.ServiceBus.ServiceBusFailureReason.MessagingEntityNotFound) };
        var ex = await Assert.ThrowsAsync<FailedMessageProviderException>(() => Azure(azure).CountAsync(Make.Scope(), "az-evt"));
        Assert.Equal(ProviderFailureKind.ResourceMissing, ex.Kind);
        Assert.DoesNotContain("secret-namespace", ex.Message);

        var aws = new FakeAws { Throw = new Amazon.SQS.Model.QueueDoesNotExistException("arn:aws:sqs:us-east-1:123456789012:q") };
        Assert.Equal(ProviderFailureKind.ResourceMissing, (await Assert.ThrowsAsync<FailedMessageProviderException>(() => Aws(aws).InspectAsync(Make.Scope(), "aws-evt", new FailedMessageSelection()))).Kind);

        var other = new FakeAws { Throw = new InvalidOperationException("credentials: AKIA... rejected") };
        var failed = await Assert.ThrowsAsync<FailedMessageProviderException>(() => Aws(other).CountAsync(Make.Scope(), "aws-evt"));
        Assert.Equal(ProviderFailureKind.Failed, failed.Kind);
        Assert.DoesNotContain("AKIA", failed.Message);
    }

    [Fact]
    public void A_huge_continuation_token_cannot_overflow_into_a_negative_one()
    {
        var page = Azure(new FakeAzure()).ListDestinations(Make.Scope(), pageSize: 2, continuation: int.MaxValue.ToString());
        Assert.Empty(page.Items);
        Assert.Null(page.Continuation);
    }

    [Fact]
    public async Task The_callers_own_cancellation_is_not_reported_as_an_unknown_outcome()
    {
        var f = new FakeAws { Throw = new TaskCanceledException() };
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        await Assert.ThrowsAsync<TaskCanceledException>(() => Aws(f).ReplayAsync(Make.Scope(), "aws-evt", new FailedMessageSelection(["a"]), dryRun: false, cts.Token));
        // A cancelled task that the caller did not cancel is the SDK's own timeout.
        var report = await Aws(f).ReplayAsync(Make.Scope(), "aws-evt", new FailedMessageSelection(["a"]), dryRun: false);
        Assert.Equal(ReplayOutcome.Unknown, report.Items.Single().Outcome);
    }

    [Fact]
    public async Task A_refused_permission_is_a_permission_failure_and_nothing_else_is_called()
    {
        var f = new FakeAzure { Throw = new UnsupportedTransportCapabilityException("azure-service-bus", TransportCapabilities.FailedMessageReplay, "Replaying needs receive rights") };
        var ex = await Assert.ThrowsAsync<FailedMessageProviderException>(() => Azure(f).ReplayAsync(Make.Scope(), "az-evt", new FailedMessageSelection(["a"]), dryRun: false));
        Assert.Equal(ProviderFailureKind.PermissionDenied, ex.Kind);
        Assert.Single(f.Calls);

        var missing = new FakeAws { Throw = new TransportResourceMissingException("q", "queue q is missing") };
        var ex2 = await Assert.ThrowsAsync<FailedMessageProviderException>(() => Aws(missing).CountAsync(Make.Scope(), "aws-evt"));
        Assert.Equal(ProviderFailureKind.ResourceMissing, ex2.Kind);
    }

    [Fact]
    public async Task A_read_only_environment_refuses_replay_before_any_broker_call()
    {
        var f = new FakeRabbit();
        var ex = await Assert.ThrowsAsync<FailedMessageProviderException>(() => Rabbit(f, replay: false).ReplayAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection(["a"]), dryRun: false));
        Assert.Equal(ProviderFailureKind.Unsupported, ex.Kind);
        Assert.Null(f.LastReplay);
        // A dry run is a replay request too: refused the same way.
        await Assert.ThrowsAsync<FailedMessageProviderException>(() => Rabbit(f, replay: false).ReplayAsync(Make.Scope(), "rabbit-err", new FailedMessageSelection(["a"]), dryRun: true));
    }

    [Fact]
    public async Task Unknown_environment_or_destination_is_not_found_and_calls_nothing()
    {
        var f = new FakeAzure();
        var p = Azure(f);
        Assert.Equal(ProviderFailureKind.NotFound, (await Assert.ThrowsAsync<FailedMessageProviderException>(() => p.CountAsync(Make.Scope("staging"), "az-evt"))).Kind);
        Assert.Equal(ProviderFailureKind.NotFound, (await Assert.ThrowsAsync<FailedMessageProviderException>(() => p.CountAsync(Make.Scope(), "../etc/passwd"))).Kind);
        Assert.Equal(ProviderFailureKind.NotFound, (await Assert.ThrowsAsync<FailedMessageProviderException>(() => p.InspectAsync(Make.Scope(), "billing/OrderPlaced", new FailedMessageSelection()))).Kind);
        Assert.Throws<FailedMessageProviderException>(() => p.GetCapabilities(Make.Scope("staging")));
        Assert.Empty(f.Calls);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1001)]
    public async Task Limits_outside_the_cap_are_refused(int limit)
    {
        var f = new FakeAws();
        await Assert.ThrowsAsync<FailedMessageProviderException>(() => Aws(f).InspectAsync(Make.Scope(), "aws-evt", new FailedMessageSelection(Limit: limit)));
        await Assert.ThrowsAsync<FailedMessageProviderException>(() => Aws(f).ReplayAsync(Make.Scope(), "aws-evt", new FailedMessageSelection(Limit: limit), dryRun: true));
        Assert.Empty(f.Calls);
    }

    [Fact]
    public async Task Repair_and_send_follows_the_same_identity_setting_as_replay()
    {
        foreach (var p in new IFailedMessageProvider[] { Rabbit(new FakeRabbit(), replay: false), Azure(new FakeAzure(), replay: false), Aws(new FakeAws(), replay: false) })
        {
            Assert.False(p.GetCapabilities(Make.Scope()).RepairAndSend.Allowed);
            var id = p is RabbitMqFailedMessageProvider ? "rabbit-err" : p is AzureServiceBusFailedMessageProvider ? "az-evt" : "aws-evt";
            var ex = await Assert.ThrowsAsync<FailedMessageProviderException>(() => p.RepairAndSendAsync(Make.Scope(), id, "m1", new RepairInstruction("n1", "1.0.0", "{}")));
            Assert.Equal(ProviderFailureKind.Unsupported, ex.Kind);
        }
        foreach (var p in new IFailedMessageProvider[] { Rabbit(new FakeRabbit()), Azure(new FakeAzure()), Aws(new FakeAws()) })
            Assert.True(p.GetCapabilities(Make.Scope()).RepairAndSend.Allowed);
    }

    [Fact]
    public async Task Repair_is_refused_for_a_failure_source_that_is_not_a_consumer_parking_queue()
    {
        var p = Azure(new FakeAzure());
        var xfer = p.ListDestinations(Make.Scope()).Items.Single(i => i.Destination.Id == "az-xfer");
        Assert.False(xfer.Capabilities.RepairAndSend.Allowed);
        await Assert.ThrowsAsync<FailedMessageProviderException>(() => p.RepairAndSendAsync(Make.Scope(), "az-xfer", "m1", new RepairInstruction("n1", "1.0.0", "{}")));
    }

    [Fact]
    public async Task A_repair_sends_one_message_with_the_new_content_and_reports_what_the_broker_did()
    {
        var instruction = new RepairInstruction("new-1", "2.0.0", "{\"a\":2}");

        var rabbit = new FakeRabbit { Report = new RabbitAdmin.ReplayReport(false, [new RabbitAdmin.ReplayedMessage(Make.Rabbit("old-1"), "billing.OrderPlaced")], [], null, false) };
        var r1 = await Rabbit(rabbit).RepairAndSendAsync(Make.Scope(), "rabbit-err", "old-1", instruction);
        Assert.Equal(RepairOutcome.Accepted, r1.Outcome);
        Assert.Equal(["old-1"], rabbit.LastReplay!.Value.Ids!.ToArray());
        Assert.Equal((1, false), (rabbit.LastReplay.Value.Limit, rabbit.LastReplay.Value.DryRun));
        Assert.Equal(("new-1", "2.0.0", "{\"a\":2}"), (rabbit.LastRepair!.NewMessageId, rabbit.LastRepair.ContractVersion, rabbit.LastRepair.Payload));

        var az = new FakeAzure { Report = new AzureAdmin.ReplayReport(["old-1"], false, null, false) };
        Assert.Equal(RepairOutcome.Accepted, (await Azure(az).RepairAndSendAsync(Make.Scope(), "az-evt", "old-1", instruction)).Outcome);
        Assert.Equal(("new-1", "2.0.0"), (az.LastReplayOptions!.Repair!.NewMessageId, az.LastReplayOptions.Repair.ContractVersion));
        Assert.Equal(["old-1"], az.LastReplayOptions.MessageIds);

        az.Report = new AzureAdmin.ReplayReport([], false, "refused", false, "old-1", false);
        Assert.Equal(RepairOutcome.Rejected, (await Azure(az).RepairAndSendAsync(Make.Scope(), "az-evt", "old-1", instruction)).Outcome);
        az.Report = new AzureAdmin.ReplayReport([], false, "timeout", false, "old-1", true);
        Assert.Equal(RepairOutcome.Unknown, (await Azure(az).RepairAndSendAsync(Make.Scope(), "az-evt", "old-1", instruction)).Outcome);
        az.Report = new AzureAdmin.ReplayReport([], false, null, false);
        Assert.Equal(RepairOutcome.NotDone, (await Azure(az).RepairAndSendAsync(Make.Scope(), "az-evt", "old-1", instruction)).Outcome);

        var aws = new FakeAws { Report = new AwsAdmin.ReplayReport(["old-1"], [], false, null, false) };
        Assert.Equal(RepairOutcome.Accepted, (await Aws(aws).RepairAndSendAsync(Make.Scope(), "aws-evt", "old-1", instruction)).Outcome);
        Assert.Equal("new-1", aws.LastReplayOptions!.Repair!.NewMessageId);
        aws.Report = new AwsAdmin.ReplayReport([], ["old-1"], false, null, false);
        Assert.Equal(RepairOutcome.NotDone, (await Aws(aws).RepairAndSendAsync(Make.Scope(), "aws-evt", "old-1", instruction)).Outcome);
    }

    [Fact]
    public async Task A_repaired_message_never_reuses_the_original_id()
    {
        var az = new FakeAzure();
        await Assert.ThrowsAsync<ArgumentException>(() => Azure(az).RepairAndSendAsync(Make.Scope(), "az-evt", "same", new RepairInstruction("same", "1.0.0", "{}")));
        Assert.Empty(az.Calls);
    }

    [Fact]
    public async Task A_repair_whose_call_timed_out_is_an_unknown_outcome()
    {
        var az = new FakeAzure { Throw = new TimeoutException() };
        Assert.Equal(RepairOutcome.Unknown, (await Azure(az).RepairAndSendAsync(Make.Scope(), "az-evt", "old-1", new RepairInstruction("new-1", "1.0.0", "{}"))).Outcome);
    }

    [Fact]
    public void Destinations_are_listed_filtered_and_paged_from_configuration_only()
    {
        var p = Azure(new FakeAzure());
        var all = p.ListDestinations(Make.Scope(), pageSize: 2);
        Assert.Equal(["az-cmd", "az-evt"], all.Items.Select(i => i.Destination.Id));
        Assert.Equal("2", all.Continuation);
        var rest = p.ListDestinations(Make.Scope(), pageSize: 2, continuation: all.Continuation);
        Assert.Equal(["az-xfer"], rest.Items.Select(i => i.Destination.Id));
        Assert.Null(rest.Continuation);
        Assert.Equal(["az-cmd"], p.ListDestinations(Make.Scope(), new DestinationFilter(Kind: MessageKind.Command)).Items.Select(i => i.Destination.Id));
        Assert.Equal(["az-xfer"], p.ListDestinations(Make.Scope(), new DestinationFilter(Source: FailureSource.TransferDeadLetter)).Items.Select(i => i.Destination.Id));
        Assert.Throws<FailedMessageProviderException>(() => p.ListDestinations(Make.Scope(), continuation: "abc"));
    }

    // ---- AC-7: no purge or delete ----

    [Fact]
    public void No_public_member_offers_purge_or_delete()
    {
        var assembly = typeof(IFailedMessageProvider).Assembly;
        var names = assembly.GetExportedTypes()
            .SelectMany(t => t.GetMembers(BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly).Select(m => $"{t.Name}.{m.Name}").Append(t.Name));
        Assert.DoesNotContain(names, n => n.Contains("Purge", StringComparison.OrdinalIgnoreCase) || n.Contains("Delete", StringComparison.OrdinalIgnoreCase) || n.Contains("Discard", StringComparison.OrdinalIgnoreCase));
    }

    private sealed class FixedClock(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }
}
