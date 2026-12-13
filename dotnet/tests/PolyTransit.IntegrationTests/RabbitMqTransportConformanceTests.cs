using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.Client.Configuration;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.RabbitMQ.Connections;
using PolyTransit.RabbitMQ.Publishing;
using PolyTransit.RabbitMQ.Topology;
using PolyTransit.Transport;
using PolyTransit.Transport.Conformance;
using RabbitMQ.Client;

namespace PolyTransit.IntegrationTests;

/// <summary>The transport conformance suite (PT-802) against the RabbitMQ adapter and a real broker: the reference provider every other adapter is measured against.</summary>
[Collection("rabbit")]
public sealed class RabbitMqTransportConformanceTests(RabbitMqFixture rabbit) : TransportConformanceTests
{
    protected override Task<ITransportHarness> CreateHarnessAsync() => Task.FromResult<ITransportHarness>(new RabbitMqHarness(rabbit));

    private sealed class RabbitMqHarness(RabbitMqFixture rabbit) : ITransportHarness
    {
        private readonly List<RabbitMqConnection> _connections = [];

        public string ExpectedProvider => "rabbitmq";

        // Events, consuming, commands, request/reply, route provisioning come from the interfaces; the declared ones are resource creation and, with ReportUnroutable, unroutable detection.
        public TransportCapabilities ExpectedCapabilities =>
            TransportCapabilities.Events | TransportCapabilities.Consuming | TransportCapabilities.Commands | TransportCapabilities.RequestReply
            | TransportCapabilities.EventRouteProvisioning | TransportCapabilities.CreatesResources | TransportCapabilities.UnroutableDetection;

        public bool CanPauseBroker => true;

        public bool CanDropConnections => true;

        public Task<IMessageTransport> CreateAsync(TransportAppSpec spec)
        {
            var options = new RabbitMqOptions
            {
                FailOnUnroutable = spec.ReportUnroutable,   // opt-in: with it the adapter claims UnroutableDetection (ExpectedCapabilities names that mode)
                ConsumerConcurrency = (ushort)spec.HandlerConcurrency,
                PrefetchCount = (ushort)Math.Max(16, spec.HandlerConcurrency),
                ShutdownTimeout = spec.ShutdownTimeout ?? TimeSpan.FromSeconds(30),
                ConfirmTimeout = spec.ConfirmTimeout ?? TimeSpan.FromSeconds(30),
                NetworkRecoveryInterval = TimeSpan.FromSeconds(1),
            };
            rabbit.Configure(options);
            var retry = spec.Retry;
            var messaging = new MessagingOptions { ApplicationName = spec.ApplicationName };
            if (retry is not null)
            {
                messaging.MaxConsumerAttempts = retry.MaxAttempts;
                messaging.RetryInitialDelay = retry.InitialDelay;
                messaging.RetryMaxDelay = retry.MaxDelay;
                messaging.RetryBackoffFactor = retry.BackoffFactor;
                messaging.RetryJitter = retry.Jitter;
            }
            var connection = new RabbitMqConnection(options, NullLogger<RabbitMqConnection>.Instance);
            _connections.Add(connection);
            return Task.FromResult<IMessageTransport>(new RabbitMqTransport(messaging, options, connection, NullLogger<RabbitMqTransport>.Instance));
        }

        public Task DeclareEventPublisherAsync(IMessageTransport transport, string contract) => ((IEventRouteTransport)transport).EnsureEventRouteAsync(contract, CancellationToken.None);

        private static string Queue(string application, string contract, bool command) =>
            command ? RabbitMqTopology.CommandQueueName(application, contract) : RabbitMqTopology.QueueName(application, contract);

        public async Task<int> CountParkedAsync(string application, string contract, bool command, ParkedKind kind)
        {
            var queue = Queue(application, contract, command);
            return await MessageCountAsync(kind == ParkedKind.Fault ? RabbitMqTopology.ErrorQueueName(queue) : RabbitMqTopology.InvalidQueueName(queue)) ?? 0;
        }

        public async Task<bool> ConsumerResourceExistsAsync(string application, string contract, bool command) =>
            await MessageCountAsync(Queue(application, contract, command)) is not null;

        /// <summary>The message count of a queue, or null when it does not exist (a passive declare of a missing queue closes its channel, so a fresh one is used each time).</summary>
        private async Task<int?> MessageCountAsync(string queue)
        {
            await using var connection = await rabbit.OpenRawConnectionAsync();
            await using var channel = await connection.CreateChannelAsync();
            try { return (int)(await channel.QueueDeclarePassiveAsync(queue)).MessageCount; }
            catch (global::RabbitMQ.Client.Exceptions.OperationInterruptedException) { return null; }
        }

        public Task PauseBrokerAsync() => rabbit.PauseAsync();

        public Task ResumeBrokerAsync() => rabbit.UnpauseAsync();

        public Task DropConnectionsAsync() => rabbit.CtlAsync("close_all_connections", "conformance: connection drop");

        public async ValueTask DisposeAsync()
        {
            foreach (var connection in _connections)
                try { await connection.DisposeAsync(); } catch { /* already closed */ }
        }
    }
}
