using System.Net.Http.Json;
using System.Text.Json;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.AwsSnsSqs;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Contracts;
using PolyTransit.Client.Hosting;
using PolyTransit.Client.Runtime;
using PolyTransit.ContractRegistry.Api.Notifications;
using PolyTransit.ContractRegistry.Api.Persistence;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.Contracts;
using PolyTransit.Notifications;
using PolyTransit.Transport;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// The .NET AWS listener against LocalStack and a real (in-process) registry that announces to the same SNS topic. LocalStack does not enforce IAM, so the refusal of a missing right is
/// not exercised here (it needs a real account, #295); everything else is: the per-instance queue and its subscription, delivery to every instance, deletion at stop, and a named queue.
/// </summary>
[Collection("localstack")]
public class AwsContractNotificationTests(LocalStackFixture aws)
{
    private sealed class Registry(AwsSnsNotifierOptions notifier) : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.ConfigureAppConfiguration((_, c) => c.AddInMemoryCollection(new Dictionary<string, string?> { ["Auth:Mode"] = "Disabled" }));
            builder.ConfigureServices(s =>
            {
                s.RemoveAll<IContractRepository>();
                s.AddSingleton<IContractRepository, InMemoryContractRepository>();
                s.RemoveAll<IContractNotifier>();
                s.AddSingleton<IContractNotifier>(new AwsSnsContractNotifier(notifier, NullLogger<AwsSnsContractNotifier>.Instance));
            });
        }
    }

    private sealed class Env(LocalStackFixture aws)
    {
        public string Prefix { get; } = "n" + Guid.NewGuid().ToString("N")[..8] + "-";
        public string TopicName => AwsSnsSqsNames.TopicFor(Prefix, ContractPublished.ExchangeName);
        public AwsSnsNotifierOptions NotifierOptions => new("us-east-1", aws.ServiceUrl, Prefix, null, null) { Credentials = LocalStackFixture.Credentials };
        public AmazonSimpleNotificationServiceClient Sns() => new(LocalStackFixture.Credentials, new AmazonSimpleNotificationServiceConfig { ServiceURL = aws.ServiceUrl, AuthenticationRegion = "us-east-1" });
        public async Task<string> CreateTopicAsync() { using var sns = Sns(); return (await sns.CreateTopicAsync(TopicName)).TopicArn; }
    }

    private static async Task<string> RegisterAsync(HttpClient http, string version)
    {
        var path = Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "..", "contracts", "orders", "order-submitted", "1.0.json");
        var json = (await File.ReadAllTextAsync(Path.GetFullPath(path))).Replace("order-submitted:1.0", $"order-submitted:{version}");
        var response = await http.PostAsJsonAsync("/contracts", new
        {
            name = "orders.order-submitted", version, schemaType = "json-schema", schemaVersion = "2020-12", schema = JsonDocument.Parse(json).RootElement,
        });
        response.EnsureSuccessStatusCode();
        return (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("hash").GetString()!;
    }

    private static async Task<bool> UntilAsync(Func<bool> condition, int seconds = 30)
    {
        for (var i = 0; i < seconds * 20; i++)
        {
            if (condition()) return true;
            await Task.Delay(50);
        }
        return false;
    }

    private IHost Build(Registry registry, Env env, string application, Action<MessagingOptions> configure, Action<AwsSnsSqsOptions>? tune = null) =>
        Microsoft.Extensions.Hosting.Host.CreateDefaultBuilder()
            .ConfigureLogging(l => l.SetMinimumLevel(LogLevel.Warning))
            .ConfigureServices(s =>
            {
                s.AddSingleton(new Received());
                s.AddMessaging(o =>
                {
                    o.ApplicationName = application;
                    o.UseContractRegistry("http://registry");
                    o.UseAwsSnsSqs(a =>
                    {
                        a.ServiceUrl = aws.ServiceUrl; a.Region = "us-east-1"; a.Credentials = LocalStackFixture.Credentials;
                        a.NamePrefix = env.Prefix; a.ProvisioningMode = TransportProvisioningMode.CreateIfMissing; a.WaitTimeSeconds = 1;
                        tune?.Invoke(a);
                    });
                    configure(o);
                });
                s.AddSingleton<IContractRegistryClient>(new HttpContractRegistryClient(registry.CreateClient()));
            })
            .Build();

    private async Task<List<string>> QueuesAsync(string prefix)
    {
        using var sqs = aws.Sqs();
        return (await sqs.ListQueuesAsync(prefix)).QueueUrls?.Select(u => u[(u.LastIndexOf('/') + 1)..]).ToList() ?? [];
    }

    [Fact]
    public async Task Every_running_instance_loads_an_announced_version_without_a_restart_and_leaves_nothing_behind()
    {
        var env = new Env(aws);
        await env.CreateTopicAsync();
        using var registry = new Registry(env.NotifierOptions);
        await RegisterAsync(registry.CreateClient(), "1.0");
        var v11 = new ContractIdentity("orders.order-submitted", "1.1");
        using var first = Build(registry, env, "notifyapp", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>().AcceptContractVersions<OrderSubmitted>("1.1").RefreshContractsOnAwsNotification());
        using var second = Build(registry, env, "notifyapp", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>().AcceptContractVersions<OrderSubmitted>("1.1").RefreshContractsOnAwsNotification());
        await first.StartAsync();
        await second.StartAsync();
        try
        {
            var ownPrefix = AwsSnsSqsNames.NotificationQueuePrefixFor(env.Prefix, "notifyapp");
            Assert.Equal(2, (await QueuesAsync(ownPrefix)).Count);   // one per instance, and starting the second did not sweep the first (it is live)
            Assert.True(first.Services.GetRequiredService<AwsSnsSqsTransport>().Capabilities.HasFlag(TransportCapabilities.ContractNotifications));
            foreach (var host in new[] { first, second })
                Assert.False(host.Services.GetRequiredService<MessagingRuntime>().Contracts.TryGet(v11, out _));

            var hash = await RegisterAsync(registry.CreateClient(), "1.1");
            foreach (var host in new[] { first, second })
            {
                var runtime = host.Services.GetRequiredService<MessagingRuntime>();
                Assert.True(await UntilAsync(() => runtime.Contracts.TryGet(v11, out var d) && d.Hash == hash), "an instance did not load the announced version");
            }
        }
        finally
        {
            await first.StopAsync();
            await second.StopAsync();
        }
        Assert.Empty(await QueuesAsync(AwsSnsSqsNames.NotificationQueuePrefixFor(env.Prefix, "notifyapp")));   // queues deleted at the graceful stop
        using var sns = env.Sns();
        var topic = (await sns.ListTopicsAsync()).Topics.Single(t => t.TopicArn.EndsWith(":" + env.TopicName)).TopicArn;
        Assert.Empty((await sns.ListSubscriptionsByTopicAsync(topic)).Subscriptions ?? []);                            // and their subscriptions removed
    }

    [Fact]
    public async Task A_named_queue_is_used_as_it_is_and_never_created_or_deleted()
    {
        var env = new Env(aws);
        var topic = await env.CreateTopicAsync();
        using var sqs = aws.Sqs();
        using var sns = env.Sns();
        var name = env.Prefix + "my-notifications";
        var url = (await sqs.CreateQueueAsync(name)).QueueUrl;
        var arn = (await sqs.GetQueueAttributesAsync(url, ["QueueArn"])).QueueARN;
        await sns.SubscribeAsync(new SubscribeRequest { TopicArn = topic, Protocol = "sqs", Endpoint = arn, Attributes = new() { ["RawMessageDelivery"] = "true" } });

        using var registry = new Registry(env.NotifierOptions);
        await RegisterAsync(registry.CreateClient(), "1.0");
        using var host = Build(registry, env, "namedapp", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>().AcceptContractVersions<OrderSubmitted>("1.1").RefreshContractsOnAwsNotification(), a => a.NotificationQueue = name);
        await host.StartAsync();
        try
        {
            Assert.Empty(await QueuesAsync(AwsSnsSqsNames.NotificationQueuePrefixFor(env.Prefix, "namedapp")));   // nothing created for this instance
            var hash = await RegisterAsync(registry.CreateClient(), "1.1");
            var runtime = host.Services.GetRequiredService<MessagingRuntime>();
            Assert.True(await UntilAsync(() => runtime.Contracts.TryGet(new ContractIdentity("orders.order-submitted", "1.1"), out var d) && d.Hash == hash));
        }
        finally { await host.StopAsync(); }
        Assert.Contains(name, await QueuesAsync(name));   // still there
    }

    [Fact]
    public async Task A_named_queue_that_does_not_exist_stops_startup_and_names_it()
    {
        var env = new Env(aws);
        await env.CreateTopicAsync();
        using var registry = new Registry(env.NotifierOptions);
        await RegisterAsync(registry.CreateClient(), "1.0");
        using var host = Build(registry, env, "missingq", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>().RefreshContractsOnAwsNotification(), a => a.NotificationQueue = env.Prefix + "no-such-queue");
        var ex = await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync());
        Assert.Contains("no-such-queue", ex.ToString());
    }

    [Fact]
    public async Task A_topic_that_does_not_exist_stops_startup_names_it_and_leaves_no_queue_behind()
    {
        var env = new Env(aws);   // the topic is never created
        using var registry = new Registry(env.NotifierOptions);
        await RegisterAsync(registry.CreateClient(), "1.0");
        using var host = Build(registry, env, "notopic", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>().RefreshContractsOnAwsNotification());
        var ex = await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync());
        Assert.Contains(env.TopicName, ex.ToString());
        Assert.Empty(await QueuesAsync(AwsSnsSqsNames.NotificationQueuePrefixFor(env.Prefix, "notopic")));
    }

    [Fact]
    public async Task Without_a_listener_the_transport_does_not_claim_the_capability()
    {
        var env = new Env(aws);
        using var registry = new Registry(env.NotifierOptions);
        await RegisterAsync(registry.CreateClient(), "1.0");
        using var host = Build(registry, env, "plainapp", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        await host.StartAsync();
        try { Assert.False(host.Services.GetRequiredService<AwsSnsSqsTransport>().Capabilities.HasFlag(TransportCapabilities.ContractNotifications)); }
        finally { await host.StopAsync(); }
    }
}
