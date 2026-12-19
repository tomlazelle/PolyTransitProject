using System.Text;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.AwsSnsSqs;
using PolyTransit.Client.Configuration;
using PolyTransit.Transport;
using PolyTransit.Transport.Conformance;
using Testcontainers.LocalStack;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// A LocalStack container for SNS, SQS and STS (PT-806). The last LocalStack release that runs without an account token is pinned (4.4); newer images refuse to start without one. LocalStack has
/// a management API, so the suite exercises <see cref="TransportProvisioningMode.CreateIfMissing"/> as well as pre-provisioned resources.
/// </summary>
public sealed class LocalStackFixture : IAsyncLifetime
{
    public const string Image = "localstack/localstack:4.4";
    public static readonly BasicAWSCredentials Credentials = new("test", "test");

    private LocalStackContainer? _container;

    public string ServiceUrl => _container!.GetConnectionString();

    public string ContainerId => _container!.Id;

    public async Task InitializeAsync()
    {
        _container = new LocalStackBuilder(Image).WithEnvironment("SERVICES", "sns,sqs,sts").Build();
        await _container.StartAsync();
    }

    public Task DisposeAsync() => _container is null ? Task.CompletedTask : _container.DisposeAsync().AsTask();

    public async Task DockerAsync(string verb)
    {
        using var process = System.Diagnostics.Process.Start(new System.Diagnostics.ProcessStartInfo("docker", [verb, ContainerId]) { RedirectStandardError = true, RedirectStandardOutput = true })!;
        await process.WaitForExitAsync();
        if (process.ExitCode != 0) throw new InvalidOperationException($"docker {verb} failed: {await process.StandardError.ReadToEndAsync()}");
    }

    public AwsSnsSqsOptions Options(Action<AwsSnsSqsOptions>? tune = null)
    {
        var options = new AwsSnsSqsOptions
        {
            ServiceUrl = ServiceUrl, Region = "us-east-1", Credentials = Credentials,
            ProvisioningMode = TransportProvisioningMode.CreateIfMissing,
            WaitTimeSeconds = 1, VisibilityTimeout = TimeSpan.FromSeconds(5),
        };
        tune?.Invoke(options);
        return options;
    }

    public AmazonSQSClient Sqs() => new(Credentials, new AmazonSQSConfig { ServiceURL = ServiceUrl, AuthenticationRegion = "us-east-1" });
}

[CollectionDefinition("localstack")]
public sealed class LocalStackCollection : ICollectionFixture<LocalStackFixture>;

[Collection("localstack")]
public sealed class AwsSnsSqsTransportConformanceTests(LocalStackFixture localStack) : TransportConformanceTests
{
    protected override Task<ITransportHarness> CreateHarnessAsync() => Task.FromResult<ITransportHarness>(new AwsHarness(localStack));

    private sealed class AwsHarness(LocalStackFixture localStack) : ITransportHarness
    {
        public string ExpectedProvider => "aws-sns-sqs";

        public TransportCapabilities ExpectedCapabilities =>
            TransportCapabilities.Events | TransportCapabilities.Consuming | TransportCapabilities.Commands | TransportCapabilities.RequestReply | TransportCapabilities.EventRouteProvisioning
            | TransportCapabilities.CreatesResources | TransportCapabilities.PreprovisionedResources | TransportCapabilities.FailedMessageInspect | TransportCapabilities.FailedMessageCount | TransportCapabilities.FailedMessageReplay;

        public TimeSpan? HoldWindowToOutlast => TimeSpan.FromSeconds(13);   // queues hold a delivery for 5 seconds

        public bool CanPauseBroker => true;

        public bool CanDropConnections => false;

        public string NoDropReason => "The AWS SDK calls over short-lived HTTP requests: there is no long-lived connection to drop. Outages are exercised by the pause scenarios.";

        public Task<IMessageTransport> CreateAsync(TransportAppSpec spec) => Task.FromResult<IMessageTransport>(Create(spec, TransportProvisioningMode.CreateIfMissing));

        private AwsSnsSqsTransport Create(TransportAppSpec spec, TransportProvisioningMode mode)
        {
            var aws = localStack.Options(o =>
            {
                o.ProvisioningMode = mode;
                o.MaxConcurrentCalls = spec.HandlerConcurrency;
                o.ShutdownTimeout = spec.ShutdownTimeout ?? TimeSpan.FromSeconds(30);
                o.OperationTimeout = spec.ConfirmTimeout ?? TimeSpan.FromSeconds(30);
                o.MaxRetries = spec.ConfirmTimeout is null ? 3 : 0;
            });
            var messaging = new MessagingOptions { ApplicationName = spec.ApplicationName };
            if (spec.Retry is { } retry)
            {
                messaging.MaxConsumerAttempts = retry.MaxAttempts;
                messaging.RetryInitialDelay = retry.InitialDelay;
                messaging.RetryMaxDelay = retry.MaxDelay;
                messaging.RetryBackoffFactor = retry.BackoffFactor;
                messaging.RetryJitter = retry.Jitter;
            }
            return new AwsSnsSqsTransport(messaging, aws, NullLogger<AwsSnsSqsTransport>.Instance);
        }

        public Task DeclareEventPublisherAsync(IMessageTransport transport, string contract) => ((IEventRouteTransport)transport).EnsureEventRouteAsync(contract, CancellationToken.None);

        private static string QueueName(string application, string contract, bool command = false) =>
            command ? AwsSnsSqsNames.CommandQueueFor("pt-", application, contract) : AwsSnsSqsNames.QueueFor("pt-", application, contract);

        public async Task<int> CountParkedAsync(string application, string contract, bool command, ParkedKind kind)
        {
            using var sqs = localStack.Sqs();
            string url;
            try { url = (await sqs.GetQueueUrlAsync(AwsSnsSqsNames.ParkingQueueFor(QueueName(application, contract, command)))).QueueUrl; }
            catch (QueueDoesNotExistException) { return 0; }
            var seen = new HashSet<string>();
            for (var i = 0; i < 3; i++)   // SQS has no peek: receive with no visibility hold, so nothing is consumed
            {
                var response = await sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = url, MaxNumberOfMessages = 10, WaitTimeSeconds = 1, VisibilityTimeout = 0, MessageAttributeNames = ["All"] });
                foreach (var m in response.Messages ?? [])
                    if (m.MessageAttributes is not null && m.MessageAttributes.TryGetValue(AwsSnsSqsTransport.ParkedReasonAttribute, out var reason) && reason.StringValue == (kind == ParkedKind.Fault ? "fault" : "invalid")) seen.Add(m.MessageId);
            }
            return seen.Count;
        }

        public async Task<bool> ConsumerResourceExistsAsync(string application, string contract, bool command)
        {
            using var sqs = localStack.Sqs();
            try { await sqs.GetQueueUrlAsync(QueueName(application, contract, command)); return true; }
            catch (QueueDoesNotExistException) { return false; }
        }

        public Task PauseBrokerAsync() => localStack.DockerAsync("pause");

        public Task ResumeBrokerAsync() => localStack.DockerAsync("unpause");

        public Task DropConnectionsAsync() => throw new NotSupportedException();

        public async Task RunPreprovisionedScenarioAsync()
        {
            // An administrator creates the resources (here: a CreateIfMissing transport, then it goes away); the application runs with VerifyExisting and can neither create nor need to.
            var contract = "conf.pre" + Guid.NewGuid().ToString("N")[..8];
            var app = "preapp" + Guid.NewGuid().ToString("N")[..6];
            var admin = Create(new TransportAppSpec(app), TransportProvisioningMode.CreateIfMissing);
            await admin.StartAsync(CancellationToken.None);
            await admin.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), new ScriptedHandler(new Recorder()))], CancellationToken.None);
            await admin.StopAsync(CancellationToken.None);

            var recorder = new Recorder();
            var consumer = Create(new TransportAppSpec(app), TransportProvisioningMode.VerifyExisting);
            var publisher = Create(new TransportAppSpec("prepub"), TransportProvisioningMode.VerifyExisting);
            await consumer.StartAsync(CancellationToken.None);
            await publisher.StartAsync(CancellationToken.None);
            try
            {
                await consumer.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), new ScriptedHandler(recorder))], CancellationToken.None);
                await publisher.EnsureEventRouteAsync(contract, CancellationToken.None);
                var id = Guid.NewGuid().ToString();
                await publisher.PublishAsync(new OutboundTransportMessage(contract, Encoding.UTF8.GetBytes("{}"), new Dictionary<string, string> { [PolyTransit.Messages.MessageHeaders.MessageId] = id }), CancellationToken.None);
                Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, TimeSpan.FromSeconds(30)));
                Assert.Equal(id, Assert.Single(recorder.Ids));

                // A contract nobody provisioned is a startup failure naming it, twice over (nothing was created by the first attempt).
                var missing = "conf.never" + Guid.NewGuid().ToString("N")[..8];
                var endpoint = new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(missing, "1.0"), new ScriptedHandler(new Recorder()));
                for (var attempt = 0; attempt < 2; attempt++)
                {
                    var ex = await Assert.ThrowsAsync<TransportResourceMissingException>(() => consumer.StartConsumingAsync([endpoint], CancellationToken.None));
                    Assert.Contains(app, ex.Message);
                }
                Assert.False(await ConsumerResourceExistsAsync(app, missing, false));
                var publish = await Assert.ThrowsAsync<TransportResourceMissingException>(() => publisher.EnsureEventRouteAsync(missing, CancellationToken.None));
                Assert.Equal(PublishOutcome.NotSent, PublishOutcomeClassifier.Classify(publish));
            }
            finally
            {
                await consumer.StopAsync(CancellationToken.None);
                await publisher.StopAsync(CancellationToken.None);
            }
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
