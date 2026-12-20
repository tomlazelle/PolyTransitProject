using System.Text;
using System.Text.Json;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Amazon.SQS.Model;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.AwsSnsSqs;
using PolyTransit.ContractRegistry.Api.Models;
using PolyTransit.ContractRegistry.Api.Notifications;
using PolyTransit.Contracts;
using PolyTransit.Notifications;
using Testcontainers.ServiceBus;

namespace PolyTransit.IntegrationTests;

/// <summary>An Azure Service Bus emulator of its own (the shared one is at the emulator's 50-entity limit): the control topic and the subscription of one listener.</summary>
public sealed class NotificationServiceBusFixture : IAsyncLifetime
{
    public const string Subscription = "listener1";
    public const string ConsumerApplication = "refreshapp";
    private ServiceBusContainer? _container;

    public string ConnectionString => _container!.GetConnectionString();

    private static string Config() => JsonSerializer.Serialize(new
    {
        UserConfig = new
        {
            Namespaces = new[]
            {
                new
                {
                    Name = "sbemulatorns",
                    Queues = Array.Empty<object>(),
                    Topics = new[]
                    {
                        new
                        {
                            Name = "orders.order-submitted",
                            Properties = new { DefaultMessageTimeToLive = "PT1H", RequiresDuplicateDetection = false },
                            Subscriptions = new[]
                            {
                                new
                                {
                                    Name = ConsumerApplication,
                                    Properties = new { DeadLetteringOnMessageExpiration = false, DefaultMessageTimeToLive = "PT1H", LockDuration = "PT30S", MaxDeliveryCount = 10, RequiresSession = false },
                                    Rules = Array.Empty<object>(),
                                },
                            },
                        },
                        new
                        {
                            Name = ContractPublished.ExchangeName,
                            Properties = new { DefaultMessageTimeToLive = "PT1H", RequiresDuplicateDetection = false },
                            Subscriptions = new[]
                            {
                                new
                                {
                                    Name = Subscription,
                                    Properties = new { DeadLetteringOnMessageExpiration = false, DefaultMessageTimeToLive = "PT1H", LockDuration = "PT30S", MaxDeliveryCount = 10, RequiresSession = false },
                                    Rules = Array.Empty<object>(),
                                },
                            },
                        },
                    },
                },
            },
            Logging = new { Type = "File" },
        },
    });

    public async Task InitializeAsync()
    {
        var path = Path.Combine(Path.GetTempPath(), $"polytransit-sb-notify-{Guid.NewGuid():N}.json");
        await File.WriteAllTextAsync(path, Config());
        _container = new ServiceBusBuilder("mcr.microsoft.com/azure-messaging/servicebus-emulator:latest").WithAcceptLicenseAgreement(true).WithConfig(path).Build();
        await _container.StartAsync();
    }

    public Task DisposeAsync() => _container is null ? Task.CompletedTask : _container.DisposeAsync().AsTask();
}

public static class NotifierSamples
{
    public static ContractDefinition Contract(string name = "orders.order-submitted", string version = "1.3") =>
        new(new ContractIdentity(name, version), "jsonschema", "2020-12", JsonDocument.Parse("""{"type":"object"}""").RootElement.Clone(), "sha256:" + new string('a', 64));
}

/// <summary>The registry's Azure announcer against the Service Bus emulator, in <c>VerifyExisting</c> style: the topic exists, the registry only sends.</summary>
public class RegistryAzureNotifierTests(NotificationServiceBusFixture bus) : IClassFixture<NotificationServiceBusFixture>
{
    [Fact]
    public async Task A_published_contract_reaches_a_subscription_with_the_canonical_body_and_the_event_id_as_message_id()
    {
        await using var notifier = new AzureServiceBusContractNotifier(new AzureServiceBusNotifierOptions(bus.ConnectionString, null, AzureServiceBusNotifierOptions.DefaultTopic), NullLogger<AzureServiceBusContractNotifier>.Instance);
        await notifier.PublishedAsync(NotifierSamples.Contract(), CancellationToken.None);

        await using var client = new ServiceBusClient(bus.ConnectionString);
        await using var receiver = client.CreateReceiver(ContractPublished.ExchangeName, NotificationServiceBusFixture.Subscription);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(20));
        Assert.NotNull(message);
        Assert.Equal(NotificationParseResult.Event, ContractNotification.TryParse(message.Body.ToArray(), out var parsed, out _));
        Assert.Equal(("orders.order-submitted", "1.3", "sha256:" + new string('a', 64)), (parsed!.Name, parsed.Version, parsed.Hash));
        Assert.Equal(parsed.EventId, message.MessageId);
        Assert.Equal("application/json", message.ContentType);
        await receiver.CompleteMessageAsync(message);
    }

    [Fact]
    public async Task A_topic_that_does_not_exist_never_fails_the_registration()
    {
        await using var notifier = new AzureServiceBusContractNotifier(new AzureServiceBusNotifierOptions(bus.ConnectionString, null, "no.such.topic"), NullLogger<AzureServiceBusContractNotifier>.Instance);
        await notifier.PublishedAsync(NotifierSamples.Contract(), CancellationToken.None);   // does not throw; the notifier has no code path that creates an entity (the emulator offers no way to check)
    }

    [Fact]
    public async Task An_unreachable_namespace_never_fails_the_registration_and_does_not_hang()
    {
        const string unreachable = "Endpoint=sb://127.0.0.1:1/;SharedAccessKeyName=a;SharedAccessKey=Zm9v;UseDevelopmentEmulator=true;";
        await using var notifier = new AzureServiceBusContractNotifier(new AzureServiceBusNotifierOptions(unreachable, null, AzureServiceBusNotifierOptions.DefaultTopic), NullLogger<AzureServiceBusContractNotifier>.Instance);
        var started = DateTime.UtcNow;
        await notifier.PublishedAsync(NotifierSamples.Contract(), CancellationToken.None);
        Assert.True(DateTime.UtcNow - started < TimeSpan.FromSeconds(15));
    }
}

/// <summary>The registry's AWS announcer against LocalStack: the topic and a subscribed queue exist (the registry only publishes).</summary>
[Collection("localstack")]
public class RegistryAwsNotifierTests(LocalStackFixture aws)
{
    private AwsSnsNotifierOptions Options(string? prefix = null) =>
        new("us-east-1", aws.ServiceUrl, prefix ?? AwsSnsNotifierOptions.DefaultPrefix, null, null) { Credentials = LocalStackFixture.Credentials };

    [Fact]
    public void The_topic_name_is_the_one_the_sdks_use_for_event_topics() =>
        Assert.Equal(AwsSnsSqsNames.TopicFor("pt-", ContractPublished.ExchangeName), Options().TopicName);

    [Fact]
    public async Task A_published_contract_reaches_a_subscribed_queue_with_the_canonical_body()
    {
        var prefix = "ntf" + Guid.NewGuid().ToString("N")[..8] + "-";
        using var sns = new AmazonSimpleNotificationServiceClient(LocalStackFixture.Credentials, new AmazonSimpleNotificationServiceConfig { ServiceURL = aws.ServiceUrl, AuthenticationRegion = "us-east-1" });
        using var sqs = aws.Sqs();
        var topic = (await sns.CreateTopicAsync(Options(prefix).TopicName)).TopicArn;
        var queueUrl = (await sqs.CreateQueueAsync("ntf-" + Guid.NewGuid().ToString("N")[..8])).QueueUrl;
        var queueArn = (await sqs.GetQueueAttributesAsync(queueUrl, ["QueueArn"])).QueueARN;
        await sns.SubscribeAsync(new SubscribeRequest { TopicArn = topic, Protocol = "sqs", Endpoint = queueArn, Attributes = new() { ["RawMessageDelivery"] = "true" } });

        using var notifier = new AwsSnsContractNotifier(Options(prefix), NullLogger<AwsSnsContractNotifier>.Instance);
        await notifier.PublishedAsync(NotifierSamples.Contract(), CancellationToken.None);

        var received = (await sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = queueUrl, WaitTimeSeconds = 10, MaxNumberOfMessages = 1 })).Messages;
        var message = Assert.Single(received);
        Assert.Equal(NotificationParseResult.Event, ContractNotification.TryParse(Encoding.UTF8.GetBytes(message.Body), out var parsed, out _));
        Assert.Equal(("orders.order-submitted", "1.3", "sha256:" + new string('a', 64)), (parsed!.Name, parsed.Version, parsed.Hash));
    }

    [Fact]
    public async Task A_topic_that_does_not_exist_never_fails_the_registration_and_is_never_created()
    {
        var prefix = "gone" + Guid.NewGuid().ToString("N")[..8] + "-";
        using var notifier = new AwsSnsContractNotifier(Options(prefix), NullLogger<AwsSnsContractNotifier>.Instance);
        await notifier.PublishedAsync(NotifierSamples.Contract(), CancellationToken.None);   // does not throw
        using var sns = new AmazonSimpleNotificationServiceClient(LocalStackFixture.Credentials, new AmazonSimpleNotificationServiceConfig { ServiceURL = aws.ServiceUrl, AuthenticationRegion = "us-east-1" });
        await Assert.ThrowsAsync<NotFoundException>(() => sns.GetTopicAttributesAsync($"arn:aws:sns:us-east-1:000000000000:{Options(prefix).TopicName}"));
    }

    [Fact]
    public async Task An_unreachable_endpoint_never_fails_the_registration_and_does_not_hang()
    {
        var unreachable = new AwsSnsNotifierOptions("us-east-1", "http://127.0.0.1:1", "pt-", null, null) { Credentials = LocalStackFixture.Credentials };
        using var notifier = new AwsSnsContractNotifier(unreachable, NullLogger<AwsSnsContractNotifier>.Instance);
        var started = DateTime.UtcNow;
        await notifier.PublishedAsync(NotifierSamples.Contract(), CancellationToken.None);
        Assert.True(DateTime.UtcNow - started < TimeSpan.FromSeconds(15));
    }
}
