using System.Text;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.AzureServiceBus;
using PolyTransit.Client.Configuration;
using PolyTransit.Transport;
using PolyTransit.Transport.Conformance;
using Testcontainers.ServiceBus;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// The Azure Service Bus emulator (PT-803). The emulator has no management API: its entities come from a configuration file, so the topics and subscriptions the suite uses are pre-created
/// (a pool, each topic used by one test) and the adapter runs in <see cref="TransportProvisioningMode.VerifyExisting"/>, exactly how a production namespace managed by infrastructure code is used.
/// </summary>
public sealed class ServiceBusEmulatorFixture : IAsyncLifetime
{
    public const int Topics = 40;   // the emulator allows at most 50 topics and queues
    public static readonly string[] Apps = ["azapp1", "azapp2", "azapp3", "azapp4", "azapp5", "azapp6", "azapp7", "azapp8"];

    private ServiceBusContainer? _container;
    private int _nextTopic = -1;

    public string ConnectionString => _container!.GetConnectionString();

    public string ContainerId => _container!.Id;

    public string NextTopic() => $"conf.az{Interlocked.Increment(ref _nextTopic):00}";

    private static string Config()
    {
        static object Subscription(string app) => new Dictionary<string, object>
        {
            ["Name"] = app,
            ["Properties"] = new { DeadLetteringOnMessageExpiration = false, DefaultMessageTimeToLive = "PT1H", LockDuration = "PT30S", MaxDeliveryCount = 10, RequiresSession = false },
            ["Rules"] = new[] { new { Name = AzureServiceBusNames.TargetRuleName, Properties = new { FilterType = "Sql", SqlFilter = new { SqlExpression = AzureServiceBusNames.TargetFilter(app) } } } },
        };
        var topics = Enumerable.Range(0, Topics).Select(i => new
        {
            Name = $"conf.az{i:00}",
            Properties = new { DefaultMessageTimeToLive = "PT1H", RequiresDuplicateDetection = false },
            Subscriptions = Apps.Select(Subscription).ToArray(),
        }).ToArray();
        return System.Text.Json.JsonSerializer.Serialize(new { UserConfig = new { Namespaces = new[] { new { Name = "sbemulatorns", Queues = Array.Empty<object>(), Topics = topics } }, Logging = new { Type = "File" } } });
    }

    public async Task InitializeAsync()
    {
        var path = Path.Combine(Path.GetTempPath(), $"polytransit-sb-{Guid.NewGuid():N}.json");
        await File.WriteAllTextAsync(path, Config());
        _container = new ServiceBusBuilder("mcr.microsoft.com/azure-messaging/servicebus-emulator:latest").WithAcceptLicenseAgreement(true).WithConfig(path).Build();
        await _container.StartAsync();
    }

    public Task DisposeAsync() => _container is null ? Task.CompletedTask : _container.DisposeAsync().AsTask();

    public async Task DockerAsync(string verb)
    {
        using var process = System.Diagnostics.Process.Start(new System.Diagnostics.ProcessStartInfo("docker", [verb, ContainerId]) { RedirectStandardError = true, RedirectStandardOutput = true })!;
        await process.WaitForExitAsync();
        if (process.ExitCode != 0) throw new InvalidOperationException($"docker {verb} failed: {await process.StandardError.ReadToEndAsync()}");
    }
}

[CollectionDefinition("servicebus")]
public sealed class ServiceBusCollection : ICollectionFixture<ServiceBusEmulatorFixture>;

[Collection("servicebus")]
public sealed class AzureServiceBusTransportConformanceTests(ServiceBusEmulatorFixture emulator) : TransportConformanceTests
{
    protected override Task<ITransportHarness> CreateHarnessAsync() => Task.FromResult<ITransportHarness>(new AzureServiceBusHarness(emulator));

    private sealed class AzureServiceBusHarness(ServiceBusEmulatorFixture emulator) : ITransportHarness
    {
        private int _app;

        public string ExpectedProvider => "azure-service-bus";

        public TransportCapabilities ExpectedCapabilities =>
            TransportCapabilities.Events | TransportCapabilities.Consuming | TransportCapabilities.EventRouteProvisioning
            | TransportCapabilities.CreatesResources | TransportCapabilities.PreprovisionedResources;

        public bool CanPauseBroker => true;

        public bool CanDropConnections => false;

        public string NoDropReason => "The emulator offers no way to close client connections; the SDK's own recovery is exercised by the pause scenarios.";

        public bool CanTestResourceCreation => false;

        public string NoResourceCreationReason => "The emulator has no management API, so topics and subscriptions cannot be created at run time. CreateIfMissing is covered by the gated real-namespace smoke test.";

        public string AllocateContract() => emulator.NextTopic();

        public string AllocateApplication(string role) => ServiceBusEmulatorFixture.Apps[Math.Min(Interlocked.Increment(ref _app) - 1, ServiceBusEmulatorFixture.Apps.Length - 1)];

        public Task<IMessageTransport> CreateAsync(TransportAppSpec spec)
        {
            var bus = new AzureServiceBusOptions
            {
                ConnectionString = emulator.ConnectionString,
                ProvisioningMode = TransportProvisioningMode.VerifyExisting,
                UseManagementApi = false,
                MaxConcurrentCalls = spec.HandlerConcurrency,
                ShutdownTimeout = spec.ShutdownTimeout ?? TimeSpan.FromSeconds(30),
                OperationTimeout = spec.ConfirmTimeout ?? TimeSpan.FromSeconds(30),
                MaxRetries = spec.ConfirmTimeout is null ? 3 : 0,
            };
            var messaging = new MessagingOptions { ApplicationName = spec.ApplicationName };
            if (spec.Retry is { } retry)
            {
                messaging.MaxConsumerAttempts = retry.MaxAttempts;
                messaging.RetryInitialDelay = retry.InitialDelay;
                messaging.RetryMaxDelay = retry.MaxDelay;
                messaging.RetryBackoffFactor = retry.BackoffFactor;
                messaging.RetryJitter = retry.Jitter;
            }
            return Task.FromResult<IMessageTransport>(new AzureServiceBusTransport(messaging, bus, NullLogger<AzureServiceBusTransport>.Instance));
        }

        public Task DeclareEventPublisherAsync(IMessageTransport transport, string contract) => ((IEventRouteTransport)transport).EnsureEventRouteAsync(contract, CancellationToken.None);

        public async Task<int> CountParkedAsync(string application, string contract, bool command, ParkedKind kind)
        {
            await using var client = new ServiceBusClient(emulator.ConnectionString);
            await using var receiver = client.CreateReceiver(contract, application, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
            var peeked = await receiver.PeekMessagesAsync(100);
            return peeked.Count(m => m.DeadLetterReason == (kind == ParkedKind.Fault ? "fault" : "invalid"));
        }

        public Task<bool> ConsumerResourceExistsAsync(string application, string contract, bool command) => Task.FromResult(true);

        public Task PauseBrokerAsync() => emulator.DockerAsync("pause");

        public Task ResumeBrokerAsync() => emulator.DockerAsync("unpause");

        public Task DropConnectionsAsync() => throw new NotSupportedException();

        public async Task RunPreprovisionedScenarioAsync()
        {
            // The suite already proved messages flow over pre-created entities. Here: a subscription that was not created is a startup failure naming it, and nothing is created.
            var missing = "conf.never-provisioned-" + Guid.NewGuid().ToString("N")[..8];
            var transport = await CreateAsync(new TransportAppSpec("azapp1"));
            await transport.StartAsync(CancellationToken.None);
            try
            {
                var consume = (IConsumerTransport)transport;
                var endpoint = new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(missing, "1.0"), new ScriptedHandler(new Recorder()));
                for (var attempt = 0; attempt < 2; attempt++)   // idempotent: still missing the second time, so nothing was created
                {
                    var ex = await Assert.ThrowsAsync<TransportResourceMissingException>(() => consume.StartConsumingAsync([endpoint], CancellationToken.None));
                    Assert.Contains(missing, ex.Message);
                    Assert.Contains("azapp1", ex.Message);
                }
                var publish = await Assert.ThrowsAsync<TransportResourceMissingException>(() => transport.PublishAsync(
                    new OutboundTransportMessage(missing, Encoding.UTF8.GetBytes("{}"), new Dictionary<string, string> { [PolyTransit.Messages.MessageHeaders.MessageId] = Guid.NewGuid().ToString() }), CancellationToken.None));
                Assert.Equal(PublishOutcome.NotSent, PublishOutcomeClassifier.Classify(publish));
            }
            finally { await transport.StopAsync(CancellationToken.None); }
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
