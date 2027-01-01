using System.Text;
using System.Text.Json;
using Amazon.SQS.Model;
using Azure.Messaging.ServiceBus;
using PolyTransit.AwsSnsSqs;
using PolyTransit.AwsSnsSqs.Admin;
using PolyTransit.AzureServiceBus;
using PolyTransit.AzureServiceBus.Admin;
using PolyTransit.Dashboard.Providers;
using PolyTransit.Messages;
using PolyTransit.Transport;
using RabbitMQ.Client;
using Testcontainers.ServiceBus;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// US-016: the dashboard's provider facade (<see cref="IFailedMessageProvider"/>) behaves the same on RabbitMQ, AWS SNS/SQS and Azure Service Bus. One set of scenarios runs against a real broker per transport
/// (RabbitMQ container, LocalStack, Service Bus emulator); each subclass only says how to put a failed message where that broker keeps it and how to see what arrived at the replay target.
/// A scenario that a broker cannot honestly run is overridden in that subclass and says why; nothing is skipped silently.
/// </summary>
public abstract class DashboardConformanceTests
{
    /// <summary>A recognizable piece of body text: it must never show up where a payload was not asked for.</summary>
    protected const string Secret = "card-4111-1111-1111-1111";

    protected const string Trace = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    protected abstract CountQuality ExpectedCountQuality { get; }

    /// <summary>
    /// Whether an inspected record carries the trace and correlation of the failed message. RabbitMQ's admin summary does not (the dashboard says so with a null and a replay still preserves them on the wire,
    /// which the replay scenario asserts); AWS and Azure read them from the message.
    /// </summary>
    protected virtual bool InspectShowsTraceAndCorrelation => true;

    /// <summary>
    /// What a replay says about an id that is not in the failure destination. RabbitMQ can prove it is absent; SQS (a receive samples the queue, messages in flight are invisible) and a Service Bus
    /// dead-letter scan (bounded) cannot, so they say <see cref="ReplayOutcome.Incomplete"/>: never "replayed", and never a claim that it does not exist.
    /// </summary>
    protected virtual ReplayOutcome MissingIdOutcome => ReplayOutcome.NotFound;

    protected abstract Task<IDashboardArena> NewArenaAsync();

    protected static async Task<T> EventuallyAsync<T>(Func<Task<T>> read, Func<T, bool> ok, int seconds = 30)
    {
        var deadline = DateTime.UtcNow.AddSeconds(seconds);
        while (true)
        {
            var value = await read();
            if (ok(value) || DateTime.UtcNow > deadline) return value;
            await Task.Delay(500);
        }
    }

    private static string Body(int n) => $"{{\"n\":{n},\"card\":\"{Secret}\"}}";

    private static FailedMessageScope Scope => new("it");

    /// <summary>Takes what arrives at the target until <paramref name="expected"/> messages were seen (a read consumes what it returns, so earlier reads are kept).</summary>
    private static async Task<IReadOnlyList<Delivered>> ArrivedAsync(IDashboardArena arena, int expected)
    {
        var seen = new List<Delivered>();
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (seen.Count < expected && DateTime.UtcNow < deadline)
        {
            seen.AddRange(await arena.ReadTargetAsync());
            if (seen.Count < expected) await Task.Delay(500);
        }
        return seen;
    }

    [Fact]
    public async Task Count_and_inspect_report_the_same_record_and_hide_the_payload_unless_it_is_asked_for()
    {
        await using var arena = await NewArenaAsync();
        var ids = new List<string>();
        for (var i = 0; i < 3; i++) ids.Add(await arena.SeedAsync(new SeedMessage(Body(i), Trace, $"corr-{i}")));
        var provider = arena.Provider();

        var count = await EventuallyAsync(() => provider.CountAsync(Scope, arena.DestinationId), c => c.Value == 3);
        Assert.Equal((3L, ExpectedCountQuality), (count.Value, count.Quality));

        var result = await EventuallyAsync(() => provider.InspectAsync(Scope, arena.DestinationId, new FailedMessageSelection()), r => r.Records.Count == 3);
        Assert.Equal(ids.Order(), result.Records.Select(r => r.MessageId!).Order());
        Assert.All(result.Records, r =>
        {
            Assert.Null(r.Payload);
            Assert.Equal(FailureStage.ConsumerProcessing, r.FailureStage);
            if (InspectShowsTraceAndCorrelation) { Assert.Equal(Trace, r.TraceParent); Assert.StartsWith("corr-", r.CorrelationId); }
            else { Assert.Null(r.TraceParent); Assert.Null(r.CorrelationId); }
        });
        Assert.DoesNotContain(Secret, JsonSerializer.Serialize(result));   // a payload that was not asked for is nowhere in the answer

        var withPayload = await provider.InspectAsync(Scope, arena.DestinationId, new FailedMessageSelection([ids[0]]), includePayload: true);
        Assert.Contains(Secret, Assert.Single(withPayload.Records).Payload);

        Assert.Equal(3, await arena.FailedDepthAsync());                 // looking changes nothing
    }

    [Fact]
    public async Task A_dry_run_names_the_target_and_changes_nothing()
    {
        await using var arena = await NewArenaAsync();
        var ids = new List<string>();
        for (var i = 0; i < 2; i++) ids.Add(await arena.SeedAsync(new SeedMessage(Body(i), Trace, "corr")));
        var provider = arena.Provider();

        var dry = await provider.ReplayAsync(Scope, arena.DestinationId, new FailedMessageSelection([ids[0]]), dryRun: true);

        var item = Assert.Single(dry.Items);
        Assert.Equal((ids[0], ReplayOutcome.WouldReplay), (item.MessageId, item.Outcome));
        Assert.False(string.IsNullOrEmpty(item.Target));
        Assert.True(dry.DryRun);
        Assert.Equal(2, await arena.FailedDepthAsync());
        Assert.Empty(await arena.ReadTargetAsync());
    }

    [Fact]
    public async Task A_targeted_replay_keeps_the_id_and_headers_reaches_the_failed_consumer_and_settles_only_that_message()
    {
        await using var arena = await NewArenaAsync();
        var ids = new List<string>();
        for (var i = 0; i < 3; i++) ids.Add(await arena.SeedAsync(new SeedMessage(Body(i), Trace, $"corr-{i}")));
        var provider = arena.Provider();

        var report = await provider.ReplayAsync(Scope, arena.DestinationId, new FailedMessageSelection([ids[1], "no-such-id"]), dryRun: false);

        Assert.Equal(ReplayOutcome.Replayed, report.Items.Single(i => i.MessageId == ids[1]).Outcome);
        Assert.Equal(MissingIdOutcome, report.Items.Single(i => i.MessageId == "no-such-id").Outcome);
        var arrived = Assert.Single(await ArrivedAsync(arena, 1));
        Assert.Equal(ids[1], arrived.MessageId);                         // the id is kept, so consumers can deduplicate
        Assert.Equal(Body(1), arrived.Body);
        Assert.Equal(Trace, arrived.Headers[MessageHeaders.TraceParent]);
        Assert.Equal("corr-1", arrived.Headers[MessageHeaders.CorrelationId]);
        Assert.Equal(2, await EventuallyAsync(() => arena.FailedDepthAsync(), d => d == 2));
        var remaining = await EventuallyAsync(() => provider.InspectAsync(Scope, arena.DestinationId, new FailedMessageSelection()), r => r.Records.Count == 2);
        Assert.Equal(new[] { ids[0], ids[2] }.Order(), remaining.Records.Select(r => r.MessageId!).Order());
    }

    [Fact]
    public async Task Two_operators_replaying_the_same_message_at_once_send_it_once()
    {
        await using var arena = await NewArenaAsync();
        var id = await arena.SeedAsync(new SeedMessage(Body(0), Trace, "corr"));
        var provider = arena.Provider();

        var reports = await Task.WhenAll(Enumerable.Range(0, 2).Select(_ => provider.ReplayAsync(Scope, arena.DestinationId, new FailedMessageSelection([id]), dryRun: false)));

        var outcomes = reports.SelectMany(r => r.Items).Select(i => i.Outcome).ToList();
        Assert.Equal(1, outcomes.Count(o => o == ReplayOutcome.Replayed));
        Assert.DoesNotContain(ReplayOutcome.Failed, outcomes);
        Assert.DoesNotContain(ReplayOutcome.Unknown, outcomes);
        var arrived = await ArrivedAsync(arena, 1);
        await Task.Delay(1500);
        arrived = [.. arrived, .. await arena.ReadTargetAsync()];
        Assert.Equal(id, Assert.Single(arrived).MessageId);
        Assert.Equal(0, await EventuallyAsync(() => arena.FailedDepthAsync(), d => d == 0));
    }

    [Fact]
    public async Task A_repair_sends_a_new_message_to_the_failed_consumer_and_settles_the_original()
    {
        await using var arena = await NewArenaAsync();
        var original = await arena.SeedAsync(new SeedMessage(Body(0), Trace, "corr-r"));
        var provider = arena.Provider();
        var newId = Guid.NewGuid().ToString();
        var repaired = "{\"n\":99,\"fixed\":true}";

        var report = await provider.RepairAndSendAsync(Scope, arena.DestinationId, original, new RepairInstruction(newId, "1.0", repaired));

        Assert.Equal((RepairOutcome.Accepted, true), (report.Outcome, report.OriginalSettled));
        Assert.False(string.IsNullOrEmpty(report.Target));
        var arrived = Assert.Single(await ArrivedAsync(arena, 1));
        Assert.Equal(newId, arrived.MessageId);                          // a new message, not a replay of the old id
        Assert.Equal(repaired, arrived.Body);
        Assert.Equal("corr-r", arrived.Headers[MessageHeaders.CorrelationId]);
        Assert.Equal(0, await EventuallyAsync(() => arena.FailedDepthAsync(), d => d == 0));
    }

    [Fact]
    public async Task Repairing_a_message_that_is_not_there_sends_nothing()
    {
        await using var arena = await NewArenaAsync();
        await arena.SeedAsync(new SeedMessage(Body(0), Trace, "corr"));
        var provider = arena.Provider();

        var report = await provider.RepairAndSendAsync(Scope, arena.DestinationId, "no-such-id", new RepairInstruction(Guid.NewGuid().ToString(), "1.0", "{}"));

        Assert.Equal(RepairOutcome.NotDone, report.Outcome);
        Assert.Empty(await arena.ReadTargetAsync());
        Assert.Equal(1, await arena.FailedDepthAsync());
    }

    [Fact]
    public async Task A_message_without_the_protocol_headers_is_still_listed_and_is_never_lost_by_a_replay()
    {
        await using var arena = await NewArenaAsync();
        await arena.SeedAsync(new SeedMessage(Body(0), null, null, Malformed: true));
        var provider = arena.Provider();

        var listed = await EventuallyAsync(() => provider.InspectAsync(Scope, arena.DestinationId, new FailedMessageSelection()), r => r.Records.Count == 1);
        var record = Assert.Single(listed.Records);
        Assert.Null(record.Payload);
        Assert.Null(record.TraceParent);
        Assert.DoesNotContain(Secret, JsonSerializer.Serialize(listed));

        // Whatever a broker can say about a message without an id, a replay must not drop it: either it arrived at the target or it is still where it was.
        var report = await provider.ReplayAsync(Scope, arena.DestinationId, new FailedMessageSelection(), dryRun: false);
        var arrived = new List<Delivered>();
        var left = 1;
        var deadline = DateTime.UtcNow.AddSeconds(20);
        while (DateTime.UtcNow < deadline)
        {
            arrived.AddRange(await arena.ReadTargetAsync());
            // A fresh look at the failure destination, not its approximate depth: the original must still be there to be found.
            left = (await provider.InspectAsync(Scope, arena.DestinationId, new FailedMessageSelection())).Records.Count;
            if (arrived.Count + left == 1) break;   // counts on SQS lag the move by a moment
            await Task.Delay(500);
        }
        Assert.Equal(1, arrived.Count + left);
        if (arrived.Count == 1) Assert.Contains(report.Items, i => i.Outcome == ReplayOutcome.Replayed);
        else Assert.DoesNotContain(report.Items, i => i.Outcome == ReplayOutcome.Replayed);
    }

    [Fact]
    public async Task A_provider_that_may_not_replay_refuses_before_touching_anything()
    {
        await using var arena = await NewArenaAsync();
        var id = await arena.SeedAsync(new SeedMessage(Body(0), Trace, "corr"));
        var provider = arena.Provider(allowReplay: false);

        Assert.False(provider.GetCapabilities(Scope).Replay.Allowed);
        var ex = await Assert.ThrowsAsync<FailedMessageProviderException>(() => provider.ReplayAsync(Scope, arena.DestinationId, new FailedMessageSelection([id]), dryRun: false));
        Assert.Equal(ProviderFailureKind.Unsupported, ex.Kind);
        await Assert.ThrowsAsync<FailedMessageProviderException>(() => provider.RepairAndSendAsync(Scope, arena.DestinationId, id, new RepairInstruction(Guid.NewGuid().ToString(), "1.0", "{}")));
        Assert.Empty(await arena.ReadTargetAsync());
        Assert.Equal(1, await arena.FailedDepthAsync());
    }

    [Fact]
    public async Task A_destination_the_environment_does_not_list_is_refused_not_guessed()
    {
        await using var arena = await NewArenaAsync();
        var provider = arena.Provider();

        var ex = await Assert.ThrowsAsync<FailedMessageProviderException>(() => provider.InspectAsync(Scope, "not-configured", new FailedMessageSelection()));
        Assert.Equal(ProviderFailureKind.NotFound, ex.Kind);
        await Assert.ThrowsAsync<FailedMessageProviderException>(() => provider.InspectAsync(new FailedMessageScope("other-env"), arena.DestinationId, new FailedMessageSelection()));
    }
}

/// <summary>A failed message to put where a broker keeps it. <c>Malformed</c> leaves out every protocol header and the trace.</summary>
public sealed record SeedMessage(string Body, string? TraceParent, string? CorrelationId, bool Malformed = false);

/// <summary>What arrived at the replay target.</summary>
public sealed record Delivered(string? MessageId, string Body, IReadOnlyDictionary<string, string> Headers);

/// <summary>One isolated failure destination on one real broker, with the provider over it.</summary>
public interface IDashboardArena : IAsyncDisposable
{
    string DestinationId { get; }

    IFailedMessageProvider Provider(bool allowReplay = true);

    /// <summary>Puts a failed message where the broker keeps failures and returns the id it carries (or a placeholder when it carries none).</summary>
    Task<string> SeedAsync(SeedMessage message);

    Task<int> FailedDepthAsync();

    /// <summary>Takes whatever is waiting at the replay target (the consumer's own queue or subscription) without waiting for more.</summary>
    Task<IReadOnlyList<Delivered>> ReadTargetAsync();
}

// ---------------------------------------------------------------- RabbitMQ

[Collection("rabbit")]
public sealed class DashboardRabbitMqConformanceTests(RabbitMqFixture rabbit) : DashboardConformanceTests
{
    protected override CountQuality ExpectedCountQuality => CountQuality.Exact;

    protected override bool InspectShowsTraceAndCorrelation => false;

    protected override async Task<IDashboardArena> NewArenaAsync() => await RabbitArena.CreateAsync(rabbit);

    private sealed class RabbitArena : IDashboardArena
    {
        private readonly RabbitMqFixture _rabbit;
        private readonly IConnection _connection;
        private readonly IChannel _channel;
        private readonly string _queue = "pt-conf-" + Guid.NewGuid().ToString("N")[..8];

        private RabbitArena(RabbitMqFixture rabbit, IConnection connection, IChannel channel) => (_rabbit, _connection, _channel) = (rabbit, connection, channel);

        public static async Task<RabbitArena> CreateAsync(RabbitMqFixture rabbit)
        {
            var connection = await rabbit.OpenRawConnectionAsync();
            var channel = await connection.CreateChannelAsync();
            var arena = new RabbitArena(rabbit, connection, channel);
            await channel.QueueDeclareAsync(arena._queue, durable: true, exclusive: false, autoDelete: false);
            await channel.QueueDeclareAsync(arena.Failed, durable: true, exclusive: false, autoDelete: false);
            return arena;
        }

        private string Failed => $"{_queue}._error";

        public string DestinationId => "d";

        public IFailedMessageProvider Provider(bool allowReplay = true) => new RabbitMqFailedMessageProvider(
            new RabbitMqFailedMessageClient(new Uri($"amqp://test:test@{_rabbit.Host}:{_rabbit.Port}/")),
            new FailedMessageProviderOptions("it", [new FailedMessageDestination("d", MessageKind.Event, Queue: Failed)], allowReplay));

        public async Task<string> SeedAsync(SeedMessage message)
        {
            var id = message.Malformed ? "(none)" : Guid.NewGuid().ToString();
            var headers = new Dictionary<string, object?>();
            if (!message.Malformed)
            {
                headers[MessageHeaders.MessageId] = id;
                headers[MessageHeaders.MessageType] = "orders.order-submitted";
                headers[MessageHeaders.ErrorReason] = "boom";
                headers[MessageHeaders.RetryCount] = "4";
                headers[MessageHeaders.OriginalQueue] = _queue;
                if (message.TraceParent is not null) headers[MessageHeaders.TraceParent] = message.TraceParent;
                if (message.CorrelationId is not null) headers[MessageHeaders.CorrelationId] = message.CorrelationId;
            }
            var props = new BasicProperties { ContentType = "application/json", Headers = headers };
            if (!message.Malformed) props.MessageId = id;
            await _channel.BasicPublishAsync(string.Empty, Failed, mandatory: false, props, Encoding.UTF8.GetBytes(message.Body));
            return id;
        }

        public async Task<int> FailedDepthAsync() => (int)(await _channel.QueueDeclarePassiveAsync(Failed)).MessageCount;

        public async Task<IReadOnlyList<Delivered>> ReadTargetAsync()
        {
            var list = new List<Delivered>();
            while (await _channel.BasicGetAsync(_queue, autoAck: true) is { } got)
            {
                var headers = (got.BasicProperties.Headers ?? new Dictionary<string, object?>()).ToDictionary(h => h.Key, h => h.Value switch { byte[] b => Encoding.UTF8.GetString(b), null => "", var v => v.ToString()! });
                list.Add(new Delivered(headers.GetValueOrDefault(MessageHeaders.MessageId), Encoding.UTF8.GetString(got.Body.ToArray()), headers));
            }
            return list;
        }

        public async ValueTask DisposeAsync()
        {
            await _channel.CloseAsync();
            await _connection.CloseAsync();
        }
    }
}

// ---------------------------------------------------------------- AWS SNS/SQS (LocalStack)

[Collection("localstack")]
public sealed class DashboardAwsConformanceTests(LocalStackFixture localStack) : DashboardConformanceTests
{
    protected override CountQuality ExpectedCountQuality => CountQuality.Approximate;   // SQS counts are approximate by definition

    protected override ReplayOutcome MissingIdOutcome => ReplayOutcome.Incomplete;

    protected override async Task<IDashboardArena> NewArenaAsync() => await AwsArena.CreateAsync(localStack);

    private sealed class AwsArena : IDashboardArena
    {
        private const string HeadersAttribute = "polytransit-headers";

        private readonly LocalStackFixture _localStack;
        private readonly Amazon.SQS.AmazonSQSClient _sqs;
        private readonly AwsFailedMessageAdmin _admin;
        private readonly string _contract = "dash.conf." + new string(Guid.NewGuid().ToString("N")[..8].Select(c => (char)('a' + Convert.ToInt32(c.ToString(), 16))).ToArray());
        private readonly string _app = "dashapp" + Guid.NewGuid().ToString("N")[..6];
        private string _sourceUrl = "";
        private string _parkingUrl = "";

        private AwsArena(LocalStackFixture localStack)
        {
            _localStack = localStack;
            _sqs = localStack.Sqs();
            _admin = new AwsFailedMessageAdmin(localStack.Options());
        }

        public static async Task<AwsArena> CreateAsync(LocalStackFixture localStack)
        {
            var arena = new AwsArena(localStack);
            var queue = AwsSnsSqsNames.QueueFor("pt-", arena._app, arena._contract);
            arena._sourceUrl = (await arena._sqs.CreateQueueAsync(queue)).QueueUrl;
            arena._parkingUrl = (await arena._sqs.CreateQueueAsync(AwsSnsSqsNames.ParkingQueueFor(queue))).QueueUrl;
            return arena;
        }

        public string DestinationId => "d";

        public IFailedMessageProvider Provider(bool allowReplay = true) => new AwsSnsSqsFailedMessageProvider(new AwsSnsSqsFailedMessageClient(_admin),
            new FailedMessageProviderOptions("it", [new FailedMessageDestination("d", MessageKind.Event, Contract: _contract, Application: _app)], allowReplay));

        public async Task<string> SeedAsync(SeedMessage message)
        {
            var id = message.Malformed ? "(none)" : Guid.NewGuid().ToString();
            var request = new SendMessageRequest { QueueUrl = _parkingUrl, MessageBody = message.Body, MessageAttributes = [] };
            request.MessageAttributes["polytransit-parked-reason"] = new MessageAttributeValue { DataType = "String", StringValue = "fault" };
            if (!message.Malformed)
            {
                var headers = new Dictionary<string, string> { [MessageHeaders.MessageId] = id, [MessageHeaders.MessageType] = _contract };
                if (message.TraceParent is not null) headers[MessageHeaders.TraceParent] = message.TraceParent;
                if (message.CorrelationId is not null) headers[MessageHeaders.CorrelationId] = message.CorrelationId;
                request.MessageAttributes[HeadersAttribute] = new MessageAttributeValue { DataType = "String", StringValue = JsonSerializer.Serialize(headers) };
            }
            await _sqs.SendMessageAsync(request);
            return id;
        }

        public async Task<int> FailedDepthAsync()
        {
            var a = (await _sqs.GetQueueAttributesAsync(_parkingUrl, ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"])).Attributes;
            return int.Parse(a["ApproximateNumberOfMessages"]) + int.Parse(a["ApproximateNumberOfMessagesNotVisible"]);
        }

        public async Task<IReadOnlyList<Delivered>> ReadTargetAsync()
        {
            var list = new List<Delivered>();
            for (var round = 0; round < 3; round++)
            {
                var batch = (await _sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = _sourceUrl, MessageAttributeNames = ["All"], MaxNumberOfMessages = 10, WaitTimeSeconds = 1 })).Messages ?? [];
                if (batch.Count == 0) break;
                foreach (var m in batch)
                {
                    var headers = m.MessageAttributes is not null && m.MessageAttributes.TryGetValue(HeadersAttribute, out var h) ? JsonSerializer.Deserialize<Dictionary<string, string>>(h.StringValue)! : [];
                    list.Add(new Delivered(headers.GetValueOrDefault(MessageHeaders.MessageId), m.Body, headers));
                    await _sqs.DeleteMessageAsync(_sourceUrl, m.ReceiptHandle);
                }
            }
            return list;
        }

        public ValueTask DisposeAsync()
        {
            _admin.Dispose();
            _sqs.Dispose();
            return ValueTask.CompletedTask;
        }
    }
}

// ---------------------------------------------------------------- Azure Service Bus (emulator)

/// <summary>
/// A Service Bus emulator of its own for the dashboard suite: the shared emulator's configuration is at the service's 50-entity limit. The emulator has no management API, so each scenario uses
/// a topic of its own from a pool, and a failed message is a dead-lettered one created through the SDK.
/// </summary>
public sealed class DashboardServiceBusFixture : IAsyncLifetime
{
    public const int Topics = 16;
    public const string Application = "dashapp";

    private ServiceBusContainer? _container;
    private int _next = -1;

    public string ConnectionString => _container!.GetConnectionString();

    /// <summary>A topic nobody used yet in this run. The pool is fixed in the emulator's configuration, so running past it is a mistake in the suite, said plainly.</summary>
    public string NextContract() => Interlocked.Increment(ref _next) is var n && n < Topics
        ? $"dsh.az{n:00}"
        : throw new InvalidOperationException($"The dashboard Service Bus suite used all {Topics} emulator topics; raise DashboardServiceBusFixture.Topics (the emulator allows 50 entities).");

    private static string Config()
    {
        var topics = Enumerable.Range(0, Topics).Select(i => new
        {
            Name = $"dsh.az{i:00}",
            Properties = new { DefaultMessageTimeToLive = "PT1H", RequiresDuplicateDetection = false },
            Subscriptions = new[]
            {
                new Dictionary<string, object>
                {
                    ["Name"] = Application,
                    ["Properties"] = new { DeadLetteringOnMessageExpiration = false, DefaultMessageTimeToLive = "PT1H", LockDuration = "PT30S", MaxDeliveryCount = 10, RequiresSession = false },
                    ["Rules"] = new[] { new { Name = AzureServiceBusNames.TargetRuleName, Properties = new { FilterType = "Sql", SqlFilter = new { SqlExpression = AzureServiceBusNames.TargetFilter(Application) } } } },
                },
            },
        }).ToArray();
        return JsonSerializer.Serialize(new { UserConfig = new { Namespaces = new[] { new { Name = "sbemulatorns", Queues = Array.Empty<object>(), Topics = topics } }, Logging = new { Type = "File" } } });
    }

    public async Task InitializeAsync()
    {
        var path = Path.Combine(Path.GetTempPath(), $"polytransit-sb-dash-{Guid.NewGuid():N}.json");
        await File.WriteAllTextAsync(path, Config());
        _container = new ServiceBusBuilder("mcr.microsoft.com/azure-messaging/servicebus-emulator:latest").WithAcceptLicenseAgreement(true).WithConfig(path).Build();
        await _container.StartAsync();
    }

    public Task DisposeAsync() => _container is null ? Task.CompletedTask : _container.DisposeAsync().AsTask();
}

[CollectionDefinition("dashboard-servicebus")]
public sealed class DashboardServiceBusCollection : ICollectionFixture<DashboardServiceBusFixture>;

[Collection("dashboard-servicebus")]
public sealed class DashboardAzureConformanceTests(DashboardServiceBusFixture emulator) : DashboardConformanceTests
{
    protected override CountQuality ExpectedCountQuality => CountQuality.Exact;   // no management API on the emulator: the count is a peek, exact while it is under the scan cap

    protected override ReplayOutcome MissingIdOutcome => ReplayOutcome.Incomplete;   // a dead-letter scan is bounded, so it cannot prove an id is absent

    protected override async Task<IDashboardArena> NewArenaAsync() => await Task.FromResult(new AzureArena(emulator));

    private sealed class AzureArena : IDashboardArena
    {
        private readonly DashboardServiceBusFixture _emulator;
        private readonly ServiceBusClient _client;
        private readonly AzureFailedMessageAdmin _admin;
        private readonly string _contract;

        public AzureArena(DashboardServiceBusFixture emulator)
        {
            _emulator = emulator;
            _contract = emulator.NextContract();
            _client = new ServiceBusClient(emulator.ConnectionString);
            _admin = new AzureFailedMessageAdmin(new AzureServiceBusOptions { ConnectionString = emulator.ConnectionString, UseManagementApi = false });
        }

        public string DestinationId => "d";

        public IFailedMessageProvider Provider(bool allowReplay = true) => new AzureServiceBusFailedMessageProvider(new AzureServiceBusFailedMessageClient(_admin),
            new FailedMessageProviderOptions("it", [new FailedMessageDestination("d", MessageKind.Event, Contract: _contract, Application: DashboardServiceBusFixture.Application)], allowReplay));

        public async Task<string> SeedAsync(SeedMessage message)
        {
            var id = message.Malformed ? "(none)" : Guid.NewGuid().ToString();
            var sb = new ServiceBusMessage(Encoding.UTF8.GetBytes(message.Body)) { ContentType = "application/json" };
            if (!message.Malformed)
            {
                sb.MessageId = id;
                sb.ApplicationProperties[MessageHeaders.MessageId] = id;
                sb.ApplicationProperties[MessageHeaders.MessageType] = _contract;
                sb.ApplicationProperties[MessageHeaders.ContractVersion] = "1.0";
                if (message.TraceParent is not null) sb.ApplicationProperties[MessageHeaders.TraceParent] = message.TraceParent;
                if (message.CorrelationId is not null) sb.ApplicationProperties[MessageHeaders.CorrelationId] = message.CorrelationId;
            }
            await using (var sender = _client.CreateSender(_contract)) await sender.SendMessageAsync(sb);
            await using var receiver = _client.CreateReceiver(_contract, DashboardServiceBusFixture.Application);
            var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(30)) ?? throw new InvalidOperationException("The seeded message never reached the subscription.");
            await receiver.DeadLetterMessageAsync(received, new Dictionary<string, object> { [MessageHeaders.ErrorConsumer] = DashboardServiceBusFixture.Application }, "fault", "consumer failed");
            return id;
        }

        public async Task<int> FailedDepthAsync()
        {
            await using var receiver = _client.CreateReceiver(_contract, DashboardServiceBusFixture.Application, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
            return (await receiver.PeekMessagesAsync(100)).Count;
        }

        public async Task<IReadOnlyList<Delivered>> ReadTargetAsync()
        {
            var list = new List<Delivered>();
            await using var receiver = _client.CreateReceiver(_contract, DashboardServiceBusFixture.Application);
            foreach (var m in await receiver.ReceiveMessagesAsync(10, TimeSpan.FromSeconds(1)))
            {
                var headers = m.ApplicationProperties.ToDictionary(p => p.Key, p => p.Value?.ToString() ?? "");
                list.Add(new Delivered(headers.GetValueOrDefault(MessageHeaders.MessageId), m.Body.ToString(), headers));
                await receiver.CompleteMessageAsync(m);
            }
            return list;
        }

        public async ValueTask DisposeAsync()
        {
            await _admin.DisposeAsync();
            await _client.DisposeAsync();
        }
    }
}

/// <summary>
/// A real permission refusal (RabbitMQ): an identity that may read the failure queue but not write. The dashboard must report the refusal and leave the message where it was. AWS and Azure cannot be
/// driven the same way here (LocalStack does not enforce IAM; the emulator has one shared-key identity), so their refusals are covered by the provider's unit tests on a fake client.
/// </summary>
[Collection("rabbit")]
public sealed class DashboardRabbitMqPermissionTests(RabbitMqFixture rabbit)
{
    [Fact]
    public async Task An_identity_that_may_not_write_cannot_replay_and_the_failed_message_stays_where_it_was()
    {
        var queue = "pt-perm-" + Guid.NewGuid().ToString("N")[..8];
        var user = "ro" + Guid.NewGuid().ToString("N")[..6];
        await rabbit.CtlAsync("add_user", user, "pw");
        await rabbit.CtlAsync("set_permissions", "-p", "/", user, "^$", "^$", ".*");   // configure none, write none, read all
        await using var raw = await rabbit.OpenRawConnectionAsync();
        await using var ch = await raw.CreateChannelAsync();
        await ch.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false);
        await ch.QueueDeclareAsync($"{queue}._error", durable: true, exclusive: false, autoDelete: false);
        var id = Guid.NewGuid().ToString();
        await ch.BasicPublishAsync(string.Empty, $"{queue}._error", mandatory: false,
            new BasicProperties { MessageId = id, Headers = new Dictionary<string, object?> { [MessageHeaders.MessageId] = id, [MessageHeaders.MessageType] = "orders.order-submitted", [MessageHeaders.ErrorReason] = "boom", [MessageHeaders.OriginalQueue] = queue } },
            Encoding.UTF8.GetBytes("{}"));
        var provider = new RabbitMqFailedMessageProvider(new RabbitMqFailedMessageClient(new Uri($"amqp://{user}:pw@{rabbit.Host}:{rabbit.Port}/")),
            new FailedMessageProviderOptions("it", [new FailedMessageDestination("d", MessageKind.Event, Queue: $"{queue}._error")]));

        FailedMessageReplayReport? report = null;
        FailedMessageProviderException? refused = null;
        try { report = await provider.ReplayAsync(new FailedMessageScope("it"), "d", new FailedMessageSelection([id]), dryRun: false); }
        catch (FailedMessageProviderException ex) { refused = ex; }

        if (refused is not null) Assert.Equal(ProviderFailureKind.PermissionDenied, refused.Kind);
        else
        {
            // RabbitMQ closes the channel on a refused write, and the admin cannot tell that from a lost confirm, so it reports the cautious `unknown` (original not settled, duplicate warned).
            // It is never "replayed" and never "incomplete"; telling a refusal apart is a gap, stated in docs/failed-messages-design.md.
            Assert.Contains(Assert.Single(report!.Items).Outcome, new[] { ReplayOutcome.Failed, ReplayOutcome.Unknown });
        }
        try
        {
            Assert.Equal(1, (int)(await ch.QueueDeclarePassiveAsync($"{queue}._error")).MessageCount);   // not settled
            Assert.Equal(0, (int)(await ch.QueueDeclarePassiveAsync(queue)).MessageCount);                // nothing sent
        }
        finally { await rabbit.CtlAsync("delete_user", user); }
    }
}
