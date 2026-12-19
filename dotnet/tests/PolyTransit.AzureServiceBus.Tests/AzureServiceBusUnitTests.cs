using System.Reflection;
using Azure.Core;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.AzureServiceBus;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Hosting;
using PolyTransit.Transport;

namespace PolyTransit.AzureServiceBus.Tests;

public class AzureServiceBusUnitTests
{
    private sealed class FakeCredential : TokenCredential
    {
        public override AccessToken GetToken(TokenRequestContext requestContext, CancellationToken cancellationToken) => new("t", DateTimeOffset.UtcNow.AddHours(1));
        public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext requestContext, CancellationToken cancellationToken) => new(GetToken(requestContext, cancellationToken));
    }

    private const string ConnectionString = "Endpoint=sb://example.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=v";

    [Fact]
    public void Exactly_one_way_to_reach_the_namespace_is_required()
    {
        Assert.Throws<ArgumentException>(() => new AzureServiceBusOptions().Validate());
        Assert.Throws<ArgumentException>(() => new AzureServiceBusOptions { ConnectionString = ConnectionString, FullyQualifiedNamespace = "x.servicebus.windows.net", Credential = new FakeCredential() }.Validate());
        Assert.Throws<ArgumentException>(() => new AzureServiceBusOptions { FullyQualifiedNamespace = "x.servicebus.windows.net" }.Validate());   // a namespace needs a credential
        Assert.Throws<ArgumentException>(() => new AzureServiceBusOptions { ConnectionString = ConnectionString, Credential = new FakeCredential() }.Validate());
        new AzureServiceBusOptions { ConnectionString = ConnectionString }.Validate();
        new AzureServiceBusOptions { FullyQualifiedNamespace = "x.servicebus.windows.net", Credential = new FakeCredential() }.Validate();
    }

    [Theory]
    [InlineData(0, 0, 60, 10)]
    [InlineData(1, -1, 60, 10)]
    [InlineData(1, 0, 1, 10)]       // lock duration below 5 s
    [InlineData(1, 0, 600, 10)]     // lock duration above 5 min
    [InlineData(1, 0, 60, 0)]
    public void Unusable_numbers_are_refused_at_configuration_time(int calls, int prefetch, int lockSeconds, int deliveries)
    {
        var options = new AzureServiceBusOptions { ConnectionString = ConnectionString, MaxConcurrentCalls = calls, PrefetchCount = prefetch, LockDuration = TimeSpan.FromSeconds(lockSeconds), MaxDeliveryCount = deliveries };
        Assert.Throws<ArgumentException>(options.Validate);
    }

    [Fact]
    public void Creating_resources_needs_the_management_api_which_is_checked_at_configuration_time()
    {
        var ex = Assert.Throws<ArgumentException>(() => new AzureServiceBusOptions { ConnectionString = ConnectionString, ProvisioningMode = TransportProvisioningMode.CreateIfMissing, UseManagementApi = false }.Validate());
        Assert.Contains("management API", ex.Message);
        new AzureServiceBusOptions { ConnectionString = ConnectionString, ProvisioningMode = TransportProvisioningMode.VerifyExisting, UseManagementApi = false }.Validate();   // the emulator setup
    }

    [Fact]
    public void The_default_never_assumes_permission_to_create_resources()
    {
        Assert.Equal(TransportProvisioningMode.VerifyExisting, new AzureServiceBusOptions().ProvisioningMode);
    }

    [Fact]
    public void Settings_are_read_from_the_AzureServiceBus_section_and_a_bad_value_throws_instead_of_being_ignored()
    {
        var good = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionString"] = ConnectionString, ["ProvisioningMode"] = "createifmissing", ["UseManagementApi"] = "true", ["MaxConcurrentCalls"] = "4", ["OperationTimeout"] = "00:00:05", ["MaxRetries"] = "0", ["LockDuration"] = "00:00:30", ["MaxDeliveryCount"] = "5",
        }).Build();
        var options = new AzureServiceBusOptions();
        options.ReadFrom(good);
        Assert.Equal(TransportProvisioningMode.CreateIfMissing, options.ProvisioningMode);
        Assert.True(options.UseManagementApi);
        Assert.Equal(4, options.MaxConcurrentCalls);
        Assert.Equal(TimeSpan.FromSeconds(5), options.OperationTimeout);
        Assert.Equal(0, options.MaxRetries);
        Assert.Equal(TimeSpan.FromSeconds(30), options.LockDuration);
        Assert.Equal(5, options.MaxDeliveryCount);

        var bad = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["ProvisioningMode"] = "Sometimes" }).Build();
        Assert.Throws<ArgumentException>(() => new AzureServiceBusOptions().ReadFrom(bad));
    }

    [Fact]
    public void A_contract_is_a_topic_and_an_application_is_a_subscription_within_the_namespace_limits()
    {
        Assert.Equal("orders.order-submitted", AzureServiceBusNames.TopicFor("orders.order-submitted"));
        Assert.Equal("billing-service", AzureServiceBusNames.SubscriptionFor("billing-service"));
        var tooLong = new string('a', AzureServiceBusNames.MaxSubscriptionLength + 1);
        var ex = Assert.Throws<TransportResourceMissingException>(() => AzureServiceBusNames.SubscriptionFor(tooLong));
        Assert.Contains("50", ex.Message);
        Assert.Throws<TransportResourceMissingException>(() => AzureServiceBusNames.SubscriptionFor("has space"));
        Assert.Throws<TransportResourceMissingException>(() => AzureServiceBusNames.SubscriptionFor("billing/eu"));    // '/' is allowed in a topic, not in a subscription
        Assert.Throws<TransportResourceMissingException>(() => AzureServiceBusNames.SubscriptionFor("billing-"));      // must end with a letter or digit
        Assert.Throws<TransportResourceMissingException>(() => AzureServiceBusNames.SubscriptionFor("billing\n"));     // no trailing newline slips past the anchor
        Assert.Equal("orders/created", AzureServiceBusNames.TopicFor("orders/created"));
        Assert.Throws<TransportResourceMissingException>(() => AzureServiceBusNames.TopicFor(new string('t', AzureServiceBusNames.MaxTopicLength + 1)));
    }

    [Fact]
    public void The_target_rule_admits_untargeted_events_and_copies_for_this_application_only_and_escapes_quotes()
    {
        var filter = AzureServiceBusNames.TargetFilter("o'brien");
        Assert.Equal("[x-target-application] IS NULL OR [x-target-application] = 'o''brien'", filter);
    }

    [Fact]
    public void The_transport_is_registered_as_the_message_transport_and_reports_events_and_commands_capabilities()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMessaging(o => { o.ApplicationName = "orders"; o.UseContractRegistry("http://registry"); o.UseAzureServiceBus(a => a.ConnectionString = ConnectionString); });
        using var provider = services.BuildServiceProvider();

        var transport = provider.GetRequiredService<IMessageTransport>();
        Assert.IsType<AzureServiceBusTransport>(transport);
        Assert.Equal("azure-service-bus", transport.ProviderName());
        Assert.Equal(TransportCapabilities.Events | TransportCapabilities.Consuming | TransportCapabilities.Commands | TransportCapabilities.RequestReply | TransportCapabilities.EventRouteProvisioning
                     | TransportCapabilities.CreatesResources | TransportCapabilities.PreprovisionedResources | TransportCapabilities.FailedMessageInspect | TransportCapabilities.FailedMessageCount | TransportCapabilities.FailedMessageReplay, transport.GetCapabilities());
        Assert.True(transport.Supports(TransportCapabilities.Commands));         // point-to-point commands (PT-804)
        Assert.False(transport.Supports(TransportCapabilities.UnroutableDetection));   // a missing queue is reported, but an unbound topic is not detected
        Assert.True(transport.Supports(TransportCapabilities.RequestReply));      // sessions on <application>._reply (docs/request-response-cloud-design.md)
        Assert.False(transport.Supports(TransportCapabilities.DelayedDelivery));
        Assert.False(((ITransportStatus)transport).IsConnected);                 // not started
    }

    [Fact]
    public void Misconfiguration_fails_when_the_transport_is_configured_not_when_it_connects()
    {
        Assert.Throws<ArgumentException>(() => new MessagingOptions().UseAzureServiceBus());   // no way to reach a namespace
    }

    [Fact]
    public void A_command_queue_name_is_unambiguous_and_validated()
    {
        Assert.Equal("billing/orders.cancel-order._command", AzureServiceBusNames.CommandQueueFor("billing", "orders.cancel-order"));
        Assert.NotEqual(AzureServiceBusNames.CommandQueueFor("a.b", "c"), AzureServiceBusNames.CommandQueueFor("a", "b.c"));   // the shared RabbitMQ name would collide here
        Assert.Throws<TransportResourceMissingException>(() => AzureServiceBusNames.CommandQueueFor("billing", new string('x', 300)));
        Assert.Throws<TransportResourceMissingException>(() => AzureServiceBusNames.CommandQueueFor("billing", "bad name"));
    }

    [Fact]
    public void No_service_bus_type_leaks_through_the_public_surface_except_the_credential()
    {
        var assembly = typeof(AzureServiceBusTransport).Assembly;
        var leaked = assembly.GetExportedTypes()
            .SelectMany(t => t.GetMembers(BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly)
                .SelectMany(MemberTypes))
            .Where(t => t.Namespace?.StartsWith("Azure.Messaging", StringComparison.Ordinal) == true)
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

    [Theory]
    [InlineData("orders", "0123456789abcdef0123456789abcdef", "orders._reply")]
    [InlineData("a.b-c_d", "ffffffffffffffffffffffffffffffff", "a.b-c_d._reply")]
    public void A_reply_address_names_the_reply_queue_of_its_application_and_a_session(string app, string hex, string queue)
    {
        var (actual, session) = AzureServiceBusNames.ReplyTargetFor($"{app}._reply.{hex}");
        Assert.Equal((queue, hex), (actual, session));
    }

    [Theory]
    [InlineData("some-other-queue")]
    [InlineData("orders._reply.xyz")]
    [InlineData("orders._reply.0123456789ABCDEF0123456789ABCDEF")]
    [InlineData("victim/queue._command")]
    [InlineData("")]
    public void Nothing_but_a_reply_address_can_be_turned_into_a_reply_target(string address)
    {
        Assert.Throws<ArgumentException>(() => AzureServiceBusNames.ReplyTargetFor(address));
    }
}
