using System.Collections.Concurrent;
using PolyTransit.Contracts;
using PolyTransit.Transport;

namespace PolyTransit.Transport.Conformance;

/// <summary>How one application's transport should be configured for a test. A harness maps these neutral settings onto its broker's own options.</summary>
/// <param name="ApplicationName">The application identity (consumer group); unique per test.</param>
/// <param name="Retry">The consumer retry schedule (delay before a redelivery).</param>
/// <param name="HandlerConcurrency">Messages one consumer may handle at once.</param>
/// <param name="ShutdownTimeout">How long in-flight handlers may finish at stop before they are cancelled and their messages left for redelivery.</param>
/// <param name="ConfirmTimeout">How long a publish waits for the broker's answer before the outcome is unknown.</param>
/// <param name="ReportUnroutable">Configure the adapter in the mode where it reports a publish nobody can receive. <see cref="ITransportHarness.ExpectedCapabilities"/> is the set the adapter reports in this mode; other tests leave it off.</param>
public sealed record TransportAppSpec(
    string ApplicationName,
    RetrySchedule? Retry = null,
    int HandlerConcurrency = 1,
    TimeSpan? ShutdownTimeout = null,
    TimeSpan? ConfirmTimeout = null,
    bool ReportUnroutable = false);

/// <summary>Where a message the consumer could not process ends up.</summary>
public enum ParkedKind
{
    /// <summary>The handler returned <see cref="InboundDisposition.Invalid"/>: kept for inspection.</summary>
    Invalid,

    /// <summary>The handler returned <see cref="InboundDisposition.Fault"/>: kept in the error store.</summary>
    Fault,
}

/// <summary>
/// What a provider supplies to run <see cref="TransportConformanceTests"/> against its broker (docs/transport-conformance.md). Everything broker-specific
/// (names, queues, how an outage is simulated, where a parked message is counted) lives here, so the shared tests never mention a broker.
/// </summary>
public interface ITransportHarness : IAsyncDisposable
{
    /// <summary>The adapter name the transport must report (<see cref="ITransportCapabilities.Provider"/>).</summary>
    string ExpectedProvider { get; }

    /// <summary>Exactly the capabilities the adapter must report, no more: a claimed capability is tested, an absent one must be refused.</summary>
    TransportCapabilities ExpectedCapabilities { get; }

    /// <summary>The broker can be frozen so a publish is sent but never answered (<see cref="PauseBrokerAsync"/>), giving an unknown publish outcome.</summary>
    bool CanPauseBroker { get; }

    /// <summary>When <see cref="CanPauseBroker"/> is false: why not (an emulator limitation, say). Required, so a missing scenario is a documented decision.</summary>
    string? NoPauseReason => null;

    /// <summary>When <see cref="CanDropConnections"/> is false: why not. Required for the same reason.</summary>
    string? NoDropReason => null;

    /// <summary>Established connections can be dropped and must recover (<see cref="DropConnectionsAsync"/>).</summary>
    bool CanDropConnections { get; }

    /// <summary>A contract name no other test uses. The default is random; a harness whose broker has fixed, pre-created entities (an emulator) hands out names from its pool.</summary>
    string AllocateContract() => "conf." + "c" + Guid.NewGuid().ToString("N")[..10];

    /// <summary>
    /// How long a handler must run to outlast the broker's hold on a delivery (a lock or visibility window the adapter has to extend while the handler works). Null when the broker
    /// has no such window (RabbitMQ holds an unacknowledged message until the channel closes), which skips the scenario.
    /// </summary>
    TimeSpan? HoldWindowToOutlast => null;

    /// <summary>
    /// A contract name for a scenario in which <paramref name="application"/> consumes commands as well as events. The default is <see cref="AllocateContract"/>; a harness whose broker needs one queue
    /// per endpoint and contract created ahead (an emulator) hands out names whose queues it created for the application <see cref="AllocateApplication"/> returns first.
    /// </summary>
    string AllocateCommandContract(string application) => AllocateContract();

    /// <summary>An application name no other test uses with the contracts allocated; see <see cref="AllocateContract"/>.</summary>
    string AllocateApplication(string role) => role + Guid.NewGuid().ToString("N")[..10];

    /// <summary>The environment lets the adapter create resources from nothing (false for an emulator without a management API).</summary>
    bool CanTestResourceCreation => true;

    /// <summary>When <see cref="CanTestResourceCreation"/> is false: why not. Required.</summary>
    string? NoResourceCreationReason => null;

    /// <summary>A transport for <paramref name="spec"/>, constructed but not started. The test starts and stops it; the harness disposes what it created.</summary>
    Task<IMessageTransport> CreateAsync(TransportAppSpec spec);

    /// <summary>Makes <paramref name="contract"/> publishable from a started transport (for example declares its topic). Idempotent.</summary>
    Task DeclareEventPublisherAsync(IMessageTransport transport, string contract);

    /// <summary>How many messages of <paramref name="application"/>'s consumer of <paramref name="contract"/> are parked as <paramref name="kind"/>.</summary>
    Task<int> CountParkedAsync(string application, string contract, bool command, ParkedKind kind);

    /// <summary>Whether the consumer resource for <paramref name="application"/> and <paramref name="contract"/> exists on the broker (the provider's own mapping).</summary>
    Task<bool> ConsumerResourceExistsAsync(string application, string contract, bool command);

    Task PauseBrokerAsync();

    Task ResumeBrokerAsync();

    Task DropConnectionsAsync();

    /// <summary>
    /// Only for an adapter that reports <see cref="TransportCapabilities.PreprovisionedResources"/>: the harness creates the resources as an administrator would, runs the
    /// adapter in <see cref="TransportProvisioningMode.VerifyExisting"/>, proves messages flow, then proves a missing resource fails with <see cref="TransportResourceMissingException"/>.
    /// </summary>
    Task RunPreprovisionedScenarioAsync() => throw new NotSupportedException("This adapter does not support pre-provisioned resources.");
}

/// <summary>Records what a consumer received (every delivery, including redeliveries).</summary>
public sealed class Recorder
{
    private readonly ConcurrentQueue<InboundTransportMessage> _messages = new();

    public IReadOnlyCollection<InboundTransportMessage> Messages => _messages.ToArray();

    public int Count => _messages.Count;

    // The body can live in a transport buffer that is reused after the handler returns (#445): keep a copy.
    public void Add(InboundTransportMessage message) => _messages.Enqueue(message with { Body = message.Body.ToArray() });

    public IEnumerable<string> Ids => Messages.Select(m => m.Headers[PolyTransit.Messages.MessageHeaders.MessageId]);

    public static int RetryCount(InboundTransportMessage message) =>
        message.Headers.TryGetValue(PolyTransit.Messages.MessageHeaders.RetryCount, out var v) && int.TryParse(v, out var n) ? n : 0;

    public async Task<bool> WaitForAsync(Func<Recorder, bool> condition, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            if (condition(this)) return true;
            await Task.Delay(50);
        }
        return condition(this);
    }
}

/// <summary>A handler whose result the test scripts: given the message and how many times it has been delivered so far (1-based), it returns a disposition.</summary>
public sealed class ScriptedHandler(Recorder recorder, Func<InboundTransportMessage, int, CancellationToken, Task<InboundResult>>? script = null) : IInboundMessageHandler
{
    private readonly ConcurrentDictionary<string, int> _deliveries = new();
    private int _active;
    private int _maxActive;

    public int MaxConcurrent => Volatile.Read(ref _maxActive);

    public async Task<InboundResult> HandleAsync(InboundTransportMessage message, CancellationToken cancellationToken)
    {
        var now = Interlocked.Increment(ref _active);
        int seen;
        while ((seen = Volatile.Read(ref _maxActive)) < now && Interlocked.CompareExchange(ref _maxActive, now, seen) != seen) { }
        try
        {
            var id = message.Headers[PolyTransit.Messages.MessageHeaders.MessageId];
            var attempt = _deliveries.AddOrUpdate(id, 1, (_, n) => n + 1);
            recorder.Add(message);
            return script is null ? InboundResult.Ack : await script(message, attempt, cancellationToken);
        }
        finally { Interlocked.Decrement(ref _active); }
    }
}

/// <summary>A minimal in-memory outbox store: enough for the dispatcher to claim, publish and record results (the real stores have their own conformance suite).</summary>
public sealed class InMemoryOutboxStore : PolyTransit.Outbox.IOutboxStore
{
    private sealed class Row { public required PolyTransit.Outbox.NewOutboxEntry Entry; public PolyTransit.Outbox.OutboxState State; public int Attempts; public string? Claim; public DateTime LeaseUntil; public DateTime Due; }

    private readonly List<Row> _rows = [];
    private readonly object _gate = new();
    private long _seq;

    /// <summary>Makes the next <see cref="MarkSentAsync"/> fail as a process death between the broker accepting a message and the store recording it would (PT-904).</summary>
    public bool FailNextMarkSent { get; set; }

    public void Add(PolyTransit.Outbox.NewOutboxEntry entry) { lock (_gate) _rows.Add(new Row { Entry = entry, Due = DateTime.MinValue }); }

    public int Count(PolyTransit.Outbox.OutboxState state) { lock (_gate) return _rows.Count(r => r.State == state); }

    public int AttemptsOf(Guid id) { lock (_gate) return _rows.Single(r => r.Entry.MessageId == id).Attempts; }

    public Task<IReadOnlyList<PolyTransit.Outbox.OutboxEntry>> ClaimAsync(int batchSize, TimeSpan lease, CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            var now = DateTime.UtcNow;
            var token = Guid.NewGuid().ToString("N");
            var claimed = _rows.Where(r => r.State == PolyTransit.Outbox.OutboxState.Pending && r.Due <= now && r.LeaseUntil < now).Take(batchSize).ToList();
            foreach (var r in claimed) { r.Claim = token; r.LeaseUntil = now + lease; r.Attempts++; }
            return Task.FromResult<IReadOnlyList<PolyTransit.Outbox.OutboxEntry>>(claimed.Select(r =>
                new PolyTransit.Outbox.OutboxEntry(++_seq, r.Entry.MessageId, r.Entry.Contract, r.Entry.Endpoint, r.Entry.OrderingKey, r.Entry.Headers, r.Entry.Body, r.Attempts, token)).ToList());
        }
    }

    private Task<bool> Update(PolyTransit.Outbox.OutboxEntry entry, Action<Row> change)
    {
        lock (_gate)
        {
            var row = _rows.SingleOrDefault(r => r.Entry.MessageId == entry.MessageId);
            if (row is null || row.Claim != entry.ClaimToken) return Task.FromResult(false);
            change(row);
            return Task.FromResult(true);
        }
    }

    public Task<bool> MarkSentAsync(PolyTransit.Outbox.OutboxEntry entry, CancellationToken ct)
    {
        bool die;
        lock (_gate) { die = FailNextMarkSent; FailNextMarkSent = false; }
        if (die) throw new IOException("the process died after the broker accepted the message");
        return Update(entry, r => { r.State = PolyTransit.Outbox.OutboxState.Sent; r.Claim = null; });
    }

    public Task<bool> MarkRetryAsync(PolyTransit.Outbox.OutboxEntry entry, TimeSpan delay, string error, CancellationToken ct) => Update(entry, r => { r.Due = DateTime.UtcNow + delay; r.LeaseUntil = DateTime.MinValue; r.Claim = null; });

    public Task<bool> MarkFailedAsync(PolyTransit.Outbox.OutboxEntry entry, string error, CancellationToken ct) => Update(entry, r => { r.State = PolyTransit.Outbox.OutboxState.Failed; r.Claim = null; });

    public Task<bool> ReleaseAsync(PolyTransit.Outbox.OutboxEntry entry, bool attempted, CancellationToken ct) => Update(entry, r => { r.LeaseUntil = DateTime.MinValue; r.Claim = null; if (!attempted) r.Attempts--; });

    public Task<int> PurgeSentAsync(TimeSpan retention, CancellationToken ct) => Task.FromResult(0);

    public Task<bool> RequeueFailedAsync(Guid messageId, CancellationToken ct) => Task.FromResult(false);

    public Task<bool> DiscardFailedAsync(Guid messageId, CancellationToken ct) => Task.FromResult(false);
}
