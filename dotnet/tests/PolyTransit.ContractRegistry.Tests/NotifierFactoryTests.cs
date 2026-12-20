using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.ContractRegistry.Api.Notifications;

namespace PolyTransit.ContractRegistry.Tests;

/// <summary>Which announcer the registry builds from its settings; a wrong setting stops startup, an unset one means no announcements (docs/registry-docker.md).</summary>
public class NotifierFactoryTests
{
    private static IContractNotifier Create(params (string Key, string Value)[] settings) =>
        ContractNotifierFactory.Create(new ConfigurationBuilder().AddInMemoryCollection(settings.Select(s => new KeyValuePair<string, string?>(s.Key, s.Value))).Build(), NullLoggerFactory.Instance);

    [Fact]
    public void Nothing_configured_means_no_announcements() => Assert.IsType<NoopContractNotifier>(Create());

    [Fact]
    public void An_amqp_url_alone_still_means_rabbitmq() =>
        Assert.IsType<RabbitMqContractNotifier>(Create(("Notifications:AmqpUrl", "amqp://guest:guest@localhost:5672/")));

    [Fact]
    public void An_unknown_transport_stops_startup() =>
        Assert.Contains("carrier-pigeon", Assert.Throws<InvalidOperationException>(() => Create(("Notifications:Transport", "carrier-pigeon"))).Message);

    [Fact]
    public void Rabbitmq_without_a_url_stops_startup() =>
        Assert.Throws<InvalidOperationException>(() => Create(("Notifications:Transport", "rabbitmq")));

    [Fact]
    public void Azure_needs_exactly_one_of_a_connection_string_and_a_namespace()
    {
        Assert.Throws<InvalidOperationException>(() => Create(("Notifications:Transport", "azureservicebus")));
        Assert.Throws<InvalidOperationException>(() => Create(("Notifications:Transport", "azureservicebus"),
            ("Notifications:AzureServiceBus:ConnectionString", "Endpoint=sb://x/;SharedAccessKeyName=a;SharedAccessKey=b"), ("Notifications:AzureServiceBus:FullyQualifiedNamespace", "x.servicebus.windows.net")));
    }

    [Fact]
    public async Task Azure_is_built_without_connecting()
    {
        var notifier = Create(("Notifications:Transport", "AzureServiceBus"), ("Notifications:AzureServiceBus:FullyQualifiedNamespace", "x.servicebus.windows.net"));
        Assert.IsType<AzureServiceBusContractNotifier>(notifier);
        await ((IAsyncDisposable)notifier).DisposeAsync();
    }

    [Fact]
    public void Aws_needs_a_region_a_topic_arn_or_a_service_url()
    {
        var region = Environment.GetEnvironmentVariable("AWS_REGION");
        var fallback = Environment.GetEnvironmentVariable("AWS_DEFAULT_REGION");
        try
        {
            Environment.SetEnvironmentVariable("AWS_REGION", null);
            Environment.SetEnvironmentVariable("AWS_DEFAULT_REGION", null);
            Assert.Throws<InvalidOperationException>(() => Create(("Notifications:Transport", "awssnssqs")));
            Assert.IsType<AwsSnsContractNotifier>(Create(("Notifications:Transport", "awssnssqs"), ("Notifications:AwsSnsSqs:Region", "eu-west-1")));
            Assert.IsType<AwsSnsContractNotifier>(Create(("Notifications:Transport", "awssnssqs"), ("Notifications:AwsSnsSqs:ServiceUrl", "http://localhost:4566")));
        }
        finally
        {
            Environment.SetEnvironmentVariable("AWS_REGION", region);
            Environment.SetEnvironmentVariable("AWS_DEFAULT_REGION", fallback);
        }
    }

    [Fact]
    public void A_topic_arn_alone_gives_the_region_the_client_and_the_arn_use()
    {
        var options = new AwsSnsNotifierOptions(null, null, "pt-", null, "arn:aws:sns:eu-west-1:123456789012:pt-polytransit_pcontracts");
        var saved = (Environment.GetEnvironmentVariable("AWS_REGION"), Environment.GetEnvironmentVariable("AWS_DEFAULT_REGION"));
        try
        {
            Environment.SetEnvironmentVariable("AWS_REGION", null);
            Environment.SetEnvironmentVariable("AWS_DEFAULT_REGION", null);
            Assert.Equal("eu-west-1", options.EffectiveRegion);
            Assert.IsType<AwsSnsContractNotifier>(Create(("Notifications:Transport", "awssnssqs"), ("Notifications:AwsSnsSqs:TopicArn", options.TopicArn!)));
        }
        finally { Environment.SetEnvironmentVariable("AWS_REGION", saved.Item1); Environment.SetEnvironmentVariable("AWS_DEFAULT_REGION", saved.Item2); }
    }

    [Fact]
    public void A_malformed_azure_connection_string_stops_startup() =>
        Assert.Throws<InvalidOperationException>(() => Create(("Notifications:Transport", "azureservicebus"), ("Notifications:AzureServiceBus:ConnectionString", "not a connection string")));

    [Fact]
    public void An_invalid_aws_prefix_stops_startup() =>
        Assert.Throws<InvalidOperationException>(() => Create(("Notifications:Transport", "awssnssqs"), ("Notifications:AwsSnsSqs:Region", "eu-west-1"), ("Notifications:AwsSnsSqs:NamePrefix", "bad prefix!")));

    [Fact]
    public void The_sns_topic_is_the_prefixed_escaped_control_name() =>
        Assert.Equal("pt-polytransit_pcontracts", AwsSnsNotifierOptions.TopicFor("pt-"));
}
