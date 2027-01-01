using System.Reflection;
using Amazon.Runtime;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using PolyTransit.AwsSnsSqs;
using PolyTransit.AwsSnsSqs.Admin;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Hosting;
using PolyTransit.Transport;

namespace PolyTransit.AwsSnsSqs.Tests;

public class AwsSnsSqsUnitTests
{
    [Fact]
    public void A_contract_becomes_a_topic_and_an_application_and_contract_become_a_queue_within_the_aws_limits()
    {
        Assert.Equal("pt-orders_porder-submitted", AwsSnsSqsNames.TopicFor("pt-", "orders.order-submitted"));
        Assert.Equal("pt-billing__orders_porder-submitted", AwsSnsSqsNames.QueueFor("pt-", "billing", "orders.order-submitted"));
        Assert.Equal("pt-billing__orders_porder-submitted__dlq", AwsSnsSqsNames.ParkingQueueFor(AwsSnsSqsNames.QueueFor("pt-", "billing", "orders.order-submitted")));
        Assert.Throws<TransportResourceMissingException>(() => AwsSnsSqsNames.TopicFor("pt-", new string('t', 300)));
        Assert.Throws<TransportResourceMissingException>(() => AwsSnsSqsNames.QueueFor("pt-", "billing", new string('c', 80)));   // the parking queue's suffix must fit too
        Assert.Throws<TransportResourceMissingException>(() => AwsSnsSqsNames.TopicFor("pt-", "has space"));
    }

    [Theory]
    [InlineData("a.b", "a_b")]
    [InlineData("a_b", "a.b")]
    [InlineData("a._b", "a_.b")]
    [InlineData("a/b", "a.b")]
    [InlineData("a-b", "a.b")]
    public void The_name_escape_never_maps_two_contracts_to_one_topic(string left, string right)
    {
        Assert.NotEqual(AwsSnsSqsNames.TopicFor("", left), AwsSnsSqsNames.TopicFor("", right));
    }

    [Fact]
    public void An_application_and_a_contract_never_run_together_into_the_same_queue()
    {
        Assert.NotEqual(AwsSnsSqsNames.QueueFor("", "a", "b__c"), AwsSnsSqsNames.QueueFor("", "a__b", "c"));
        Assert.NotEqual(AwsSnsSqsNames.QueueFor("", "a.b", "c"), AwsSnsSqsNames.QueueFor("", "a", "b.c"));
    }

    [Fact]
    public void No_queue_is_ever_another_queues_parking_queue()
    {
        var parking = AwsSnsSqsNames.ParkingQueueFor(AwsSnsSqsNames.QueueFor("", "app", "foo"));
        Assert.NotEqual(parking, AwsSnsSqsNames.QueueFor("", "app", "foo-dlq"));
        Assert.NotEqual(parking, AwsSnsSqsNames.QueueFor("", "app", "foo__dlq"));
        Assert.NotEqual(parking, AwsSnsSqsNames.QueueFor("", "app", "foo_dlq"));
        Assert.Throws<ArgumentException>(() => new AwsSnsSqsOptions { NamePrefix = "a__b-" }.Validate());   // a prefix may not fake a separator
    }

    [Fact]
    public void The_default_never_assumes_permission_to_create_resources_and_prefixes_names()
    {
        var options = new AwsSnsSqsOptions();
        Assert.Equal(TransportProvisioningMode.VerifyExisting, options.ProvisioningMode);
        Assert.Equal("pt-", options.NamePrefix);
        options.Validate();
    }

    [Theory]
    [InlineData(0, 20, 60, 10)]
    [InlineData(1, 21, 60, 10)]
    [InlineData(1, 20, 1, 10)]
    [InlineData(1, 20, 60, 0)]
    public void Unusable_numbers_are_refused_at_configuration_time(int calls, int wait, int visibilitySeconds, int receives)
    {
        var options = new AwsSnsSqsOptions { MaxConcurrentCalls = calls, WaitTimeSeconds = wait, VisibilityTimeout = TimeSpan.FromSeconds(visibilitySeconds), MaxReceiveCount = receives };
        Assert.Throws<ArgumentException>(options.Validate);
        Assert.Throws<ArgumentException>(() => new AwsSnsSqsOptions { NamePrefix = "bad prefix!" }.Validate());
        Assert.Throws<ArgumentException>(() => new AwsSnsSqsOptions { AccountId = "123" }.Validate());
        Assert.Throws<ArgumentException>(() => new AwsSnsSqsOptions { ParkingDepthInterval = TimeSpan.FromSeconds(-1) }.Validate());
        new AwsSnsSqsOptions { ParkingDepthInterval = TimeSpan.Zero }.Validate();   // zero turns the monitor off
        new AwsSnsSqsOptions { AccountId = "123456789012", Region = "eu-west-1" }.Validate();
    }

    [Fact]
    public void Settings_are_read_from_the_AwsSnsSqs_section_and_a_bad_value_throws_instead_of_being_ignored()
    {
        var good = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Region"] = "eu-west-1", ["ProvisioningMode"] = "createifmissing", ["NamePrefix"] = "prod-", ["MaxConcurrentCalls"] = "4", ["VisibilityTimeout"] = "00:00:30", ["VerifyTopics"] = "false", ["AccountId"] = "123456789012",
        }).Build();
        var options = new AwsSnsSqsOptions();
        options.ReadFrom(good);
        Assert.Equal("eu-west-1", options.Region);
        Assert.Equal(TransportProvisioningMode.CreateIfMissing, options.ProvisioningMode);
        Assert.Equal("prod-", options.NamePrefix);
        Assert.Equal(4, options.MaxConcurrentCalls);
        Assert.Equal(TimeSpan.FromSeconds(30), options.VisibilityTimeout);
        Assert.False(options.VerifyTopics);

        var bad = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["ProvisioningMode"] = "Sometimes" }).Build();
        Assert.Throws<ArgumentException>(() => new AwsSnsSqsOptions().ReadFrom(bad));
    }

    [Fact]
    public void The_transport_is_registered_as_the_message_transport_and_reports_events_and_commands_capabilities()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMessaging(o => { o.ApplicationName = "orders"; o.UseContractRegistry("http://registry"); o.UseAwsSnsSqs(a => a.Region = "eu-west-1"); });
        using var provider = services.BuildServiceProvider();

        var transport = provider.GetRequiredService<IMessageTransport>();
        Assert.IsType<AwsSnsSqsTransport>(transport);
        Assert.Equal("aws-sns-sqs", transport.ProviderName());
        Assert.Equal(TransportCapabilities.Events | TransportCapabilities.Consuming | TransportCapabilities.Commands | TransportCapabilities.RequestReply | TransportCapabilities.EventRouteProvisioning
                     | TransportCapabilities.CreatesResources | TransportCapabilities.PreprovisionedResources | TransportCapabilities.FailedMessageInspect | TransportCapabilities.FailedMessageCount | TransportCapabilities.FailedMessageReplay, transport.GetCapabilities());
        Assert.True(transport.Supports(TransportCapabilities.Commands));         // point-to-point commands (PT-807)
        Assert.True(transport.Supports(TransportCapabilities.RequestReply));      // a reply queue per process (docs/request-response-cloud-design.md)
        Assert.False(transport.Supports(TransportCapabilities.DelayedDelivery));
        Assert.False(transport.Supports(TransportCapabilities.UnroutableDetection));   // an unsubscribed topic accepts and drops
        Assert.False(((ITransportStatus)transport).IsConnected);                 // not started
    }

    [Fact]
    public void Misconfiguration_fails_when_the_transport_is_configured_not_when_it_connects()
    {
        Assert.Throws<ArgumentException>(() => new MessagingOptions().UseAwsSnsSqs(a => a.NamePrefix = "no spaces"));
    }

    [Fact]
    public void A_command_queue_is_distinct_from_every_event_queue_and_parking_queue()
    {
        Assert.Equal("pt-billing__orders_pcancel-order__cmd", AwsSnsSqsNames.CommandQueueFor("pt-", "billing", "orders.cancel-order"));
        var command = AwsSnsSqsNames.CommandQueueFor("", "app", "foo");
        Assert.NotEqual(command, AwsSnsSqsNames.QueueFor("", "app", "foo"));
        Assert.NotEqual(command, AwsSnsSqsNames.ParkingQueueFor(AwsSnsSqsNames.QueueFor("", "app", "foo")));
        Assert.NotEqual(command, AwsSnsSqsNames.QueueFor("", "app", "foo__cmd"));
        Assert.NotEqual(AwsSnsSqsNames.CommandQueueFor("", "a.b", "c"), AwsSnsSqsNames.CommandQueueFor("", "a", "b.c"));
        Assert.Throws<TransportResourceMissingException>(() => AwsSnsSqsNames.CommandQueueFor("pt-", "billing", new string('c', 70)));
        Assert.Throws<ArgumentException>(() => new AwsSnsSqsOptions { CommandQueueOwnerAccountId = "12" }.Validate());
    }

    [Fact]
    public void No_aws_type_leaks_through_the_public_surface_except_the_credentials()
    {
        var assembly = typeof(AwsSnsSqsTransport).Assembly;
        var leaked = assembly.GetExportedTypes()
            .SelectMany(t => t.GetMembers(BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly).SelectMany(MemberTypes))
            .Where(t => t.Namespace?.StartsWith("Amazon", StringComparison.Ordinal) == true && t != typeof(AWSCredentials))
            .Distinct().ToList();
        Assert.Empty(leaked);
    }

    private static IEnumerable<Type> MemberTypes(MemberInfo member) => member switch
    {
        MethodInfo m => m.GetParameters().Select(p => p.ParameterType).Append(m.ReturnType),
        PropertyInfo p => [p.PropertyType],
        FieldInfo f => [f.FieldType],
        ConstructorInfo c => c.GetParameters().Select(p => p.ParameterType),
        _ => [],
    };

    [Fact]
    public void A_message_parked_by_polytransit_and_one_moved_by_sqs_map_to_the_normalized_record()
    {
        var headers = System.Text.Json.JsonSerializer.Serialize(new Dictionary<string, string>
        {
            [Messages.MessageHeaders.MessageId] = "canonical", [Messages.MessageHeaders.ErrorConsumer] = "shipping", [Messages.MessageHeaders.ErrorTimestamp] = "2026-12-17T10:00:00.0000000+00:00", [Messages.MessageHeaders.ReplayCount] = "2",
        });
        Amazon.SQS.Model.MessageAttributeValue Text(string v) => new() { DataType = "String", StringValue = v };
        var parked = new Amazon.SQS.Model.Message
        {
            MessageId = "sqs-id", Body = "{}", Attributes = new() { ["ApproximateReceiveCount"] = "5" },
            MessageAttributes = new() { [AwsSnsSqsTransport.HeadersAttribute] = Text(headers), [AwsSnsSqsTransport.ParkedReasonAttribute] = Text("fault"), [AwsSnsSqsTransport.ParkedDetailAttribute] = Text("down") },
        };
        var r = AwsFailedMessageAdmin.Describe(parked, "q", "shipping", "q__dlq", showPayload: false);
        Assert.Equal("canonical", r.MessageId);                                   // never SQS's per-send id
        Assert.Equal(FailureStage.ConsumerProcessing, r.FailureStage);
        Assert.Equal("fault", r.NativeReason);
        Assert.Equal("shipping", r.ConsumerApplication);
        Assert.Equal(2, r.ReplayCount);
        Assert.NotNull(r.LastFailedAt);
        Assert.Null(r.Attempts);
        Assert.Null(r.Payload);

        var moved = new Amazon.SQS.Model.Message { MessageId = "sqs-id", Body = "{}", MessageAttributes = new() { [AwsSnsSqsTransport.HeadersAttribute] = Text("not json") } };
        var m = AwsFailedMessageAdmin.Describe(moved, "q", "shipping", "q__dlq", showPayload: false);   // an unreadable header attribute does not hide the message
        Assert.Equal("sqs-id", m.MessageId);
        Assert.Null(m.NativeReason);
        Assert.Null(m.LastFailedAt);
        Assert.Null(m.ConsumerApplication);
    }

    [Fact]
    public void Header_names_are_matched_without_regard_to_case_and_an_unrecognized_message_has_no_stage()
    {
        var m = new Amazon.SQS.Model.Message
        {
            MessageId = "sqs-id", Body = "{}",
            MessageAttributes = new()
            {
                [AwsSnsSqsTransport.HeadersAttribute] = new() { DataType = "String", StringValue = "{\"X-Message-Id\":\"canonical\"}" },
                [AwsSnsSqsTransport.ParkedReasonAttribute] = new() { DataType = "String", StringValue = "unrecognized" },
            },
        };
        var r = AwsFailedMessageAdmin.Describe(m, "q", "app", "q__dlq", showPayload: false);
        Assert.Equal("canonical", r.MessageId);
        Assert.Null(r.FailureStage);
        Assert.Null(r.ConsumerApplication);
    }

    [Fact]
    public void A_replayed_header_set_keeps_identity_and_trace_drops_failure_state_and_records_the_replay()
    {
        var original = new Dictionary<string, string>
        {
            [Messages.MessageHeaders.MessageId] = "canonical", [Messages.MessageHeaders.CausationId] = "cause", [Messages.MessageHeaders.TraceParent] = "00-trace", [Messages.MessageHeaders.Source] = "billing",
            [Messages.MessageHeaders.RetryCount] = "3", [Messages.MessageHeaders.RetryReason] = "boom", ["x-error-consumer"] = "shipping", ["x-invalid-errors"] = "[]", [Messages.MessageHeaders.ReplayCount] = "1", [Messages.MessageHeaders.ReplayedAt] = "2026-12-30T10:00:00.000Z", [Messages.MessageHeaders.ReplayedFrom] = "q",
        };
        var h = AwsFailedMessageAdmin.ReplayHeaders(original, "q__dlq");
        Assert.Equal("canonical", h[Messages.MessageHeaders.MessageId]);
        Assert.Equal("cause", h[Messages.MessageHeaders.CausationId]);
        Assert.Equal("00-trace", h[Messages.MessageHeaders.TraceParent]);
        Assert.Equal("2", h[Messages.MessageHeaders.ReplayCount]);
        Assert.Equal("q__dlq", h[Messages.MessageHeaders.ReplayedFrom]);
        Assert.True(h.ContainsKey(Messages.MessageHeaders.ReplayedAt));
        Assert.DoesNotContain(h.Keys, k => k.StartsWith("x-retry-") || k.StartsWith("x-error-") || k.StartsWith("x-invalid-"));
    }

    [Fact]
    public void A_repaired_header_set_has_its_own_id_and_version_keeps_correlation_and_trace_and_has_no_replay_bookkeeping()
    {
        var original = new Dictionary<string, string>
        {
            [Messages.MessageHeaders.MessageId] = "canonical", [Messages.MessageHeaders.CorrelationId] = "corr", [Messages.MessageHeaders.CausationId] = "cause", [Messages.MessageHeaders.TraceParent] = "00-trace",
            [Messages.MessageHeaders.ContractVersion] = "1.0", [Messages.MessageHeaders.RetryCount] = "3", ["x-error-consumer"] = "shipping", [Messages.MessageHeaders.ReplayCount] = "1",
        };
        var h = AwsFailedMessageAdmin.RepairHeaders(original, new RepairSpec("new-id", "2.0", "{}"));
        Assert.Equal("new-id", h[Messages.MessageHeaders.MessageId]);
        Assert.Equal("2.0", h[Messages.MessageHeaders.ContractVersion]);
        Assert.Equal("corr", h[Messages.MessageHeaders.CorrelationId]);
        Assert.Equal("cause", h[Messages.MessageHeaders.CausationId]);
        Assert.Equal("00-trace", h[Messages.MessageHeaders.TraceParent]);
        Assert.DoesNotContain(h.Keys, k => k.StartsWith("x-retry-") || k.StartsWith("x-error-") || k is Messages.MessageHeaders.ReplayCount or Messages.MessageHeaders.ReplayedAt or Messages.MessageHeaders.ReplayedFrom);
        Assert.Equal("canonical", original[Messages.MessageHeaders.MessageId]);   // the original set is not touched
    }

    [Theory]
    [InlineData("pt-", "orders", "0123456789abcdef0123456789abcdef", "pt-orders__reply__0123456789abcdef0123456789abcdef")]
    [InlineData("", "a.b-c", "ffffffffffffffffffffffffffffffff", "a_pb-c__reply__ffffffffffffffffffffffffffffffff")]
    public void A_reply_address_names_one_reply_queue(string prefix, string app, string hex, string queue)
    {
        Assert.Equal(queue, AwsSnsSqsNames.ReplyQueueFor(prefix, $"{app}._reply.{hex}"));
        Assert.StartsWith(AwsSnsSqsNames.ReplyQueuePrefixFor(prefix, app), queue);
    }

    [Theory]
    [InlineData("some-other-queue")]
    [InlineData("orders._reply.xyz")]
    [InlineData("pt-orders__cmd")]
    [InlineData("")]
    public void Nothing_but_a_reply_address_can_be_turned_into_a_reply_queue(string address)
    {
        Assert.Throws<ArgumentException>(() => AwsSnsSqsNames.ReplyQueueFor("pt-", address));
    }

    [Fact]
    public void A_reply_queue_name_that_would_exceed_the_sqs_limit_is_refused_naming_the_limit()
    {
        var ex = Assert.Throws<TransportResourceMissingException>(() => AwsSnsSqsNames.ReplyQueueFor("pt-", new string('a', 40) + "._reply." + new string('0', 32)));
        Assert.Contains("80", ex.Message);
    }
}
