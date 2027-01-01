using PolyTransit.Dashboard.Providers;
using PolyTransit.Transport;
using AwsAdmin = PolyTransit.AwsSnsSqs.Admin;
using AzureAdmin = PolyTransit.AzureServiceBus.Admin;
using RabbitAdmin = PolyTransit.RabbitMQ.Admin;

namespace PolyTransit.Dashboard.Providers.Tests;

internal static class Make
{
    public static FailedMessageRecord Record(string id, string provider, FailureStage? stage = FailureStage.ConsumerProcessing, int? attempts = null, string? payload = null) => new(
        MessageId: id, Contract: "OrderPlaced", ContractVersion: "1.0.0", SourceApplication: null, ConsumerApplication: "billing",
        OriginalDestination: "orig", FailureStage: stage, Provider: provider, NativeAddress: "native",
        FirstFailedAt: null, LastFailedAt: DateTimeOffset.Parse("2026-12-30T10:00:00Z"), Attempts: attempts,
        NativeReason: "fault", NativeDescription: null, Diagnostics: null, CorrelationId: "corr", CausationId: null, TraceParent: null,
        ReplayCount: 0, LastReplayedAt: null, ReplayedFrom: null, PayloadRetrievable: true, SizeBytes: 12, Payload: payload);

    public static RabbitAdmin.FailedMessage Rabbit(string id, string kind = "error", string? payload = null) => new(
        id, kind, "billing.OrderPlaced._" + kind, "billing.OrderPlaced", "OrderPlaced", "1.0.0", "boom", "2026-12-30T10:00:00Z", "billing", 3, 0, 12, null, payload);

    public static FailedMessageScope Scope(string env = "prod") => new(env);
}

internal sealed class FakeRabbit : IRabbitFailedMessageClient
{
    public List<RabbitAdmin.FailedMessage> Messages { get; } = [];
    public long Depth { get; set; }
    public RabbitAdmin.ReplayReport? Report { get; set; }
    public Exception? Throw { get; set; }
    public bool? LastShowPayload { get; set; }
    public (string Queue, IReadOnlyCollection<string>? Ids, int Limit, bool DryRun)? LastReplay { get; private set; }

    public Task<IReadOnlyList<RabbitAdmin.FailedMessage>> InspectAsync(string queue, int limit, bool showPayload, CancellationToken ct)
    {
        LastShowPayload = showPayload;
        if (Throw is not null) throw Throw;
        return Task.FromResult<IReadOnlyList<RabbitAdmin.FailedMessage>>(Messages.Take(limit).Select(m => showPayload ? m : m with { Payload = null }).ToList());   // the real admin returns a body only when asked
    }

    public RabbitAdmin.RepairSpec? LastRepair { get; private set; }

    public Task<RabbitAdmin.ReplayReport> ReplayAsync(string queue, IReadOnlyCollection<string>? ids, int limit, bool dryRun, CancellationToken ct, RabbitAdmin.RepairSpec? repair = null)
    {
        LastReplay = (queue, ids, limit, dryRun);
        LastRepair = repair;
        if (Throw is not null) throw Throw;
        return Task.FromResult(Report ?? new RabbitAdmin.ReplayReport(dryRun, [], [], null, false));
    }

    public Task<long> QueueDepthAsync(string queue, CancellationToken ct) => Throw is not null ? throw Throw : Task.FromResult(Depth);
}

internal sealed class FakeAzure : IAzureFailedMessageClient
{
    public List<FailedMessageRecord> Records { get; } = [];
    public FailedMessageCount Count { get; set; } = new(0, true, "management-api");
    public AzureAdmin.ReplayReport? Report { get; set; }
    public Exception? Throw { get; set; }
    public List<string> Calls { get; } = [];
    public AzureAdmin.FailedMessageSource? LastSource { get; private set; }
    public AzureAdmin.ReplayOptions? LastReplayOptions { get; private set; }

    public Task<IReadOnlyList<FailedMessageRecord>> InspectEventsAsync(string contract, string application, int limit, bool showPayload, AzureAdmin.FailedMessageSource source, CancellationToken ct) => Inspect($"inspect-events {contract} {application}", limit, source);

    public Task<IReadOnlyList<FailedMessageRecord>> InspectCommandsAsync(string endpoint, string contract, int limit, bool showPayload, AzureAdmin.FailedMessageSource source, CancellationToken ct) => Inspect($"inspect-commands {endpoint} {contract}", limit, source);

    private Task<IReadOnlyList<FailedMessageRecord>> Inspect(string call, int limit, AzureAdmin.FailedMessageSource source)
    {
        Calls.Add(call);
        LastSource = source;
        if (Throw is not null) throw Throw;
        return Task.FromResult<IReadOnlyList<FailedMessageRecord>>(Records.Take(limit).ToList());
    }

    public Task<FailedMessageCount> CountEventsAsync(string contract, string application, AzureAdmin.FailedMessageSource source, CancellationToken ct) { Calls.Add($"count-events {contract} {application}"); LastSource = source; return Throw is not null ? throw Throw : Task.FromResult(Count); }

    public Task<FailedMessageCount> CountCommandsAsync(string endpoint, string contract, AzureAdmin.FailedMessageSource source, CancellationToken ct) { Calls.Add($"count-commands {endpoint} {contract}"); LastSource = source; return Throw is not null ? throw Throw : Task.FromResult(Count); }

    public Task<AzureAdmin.ReplayReport> ReplayEventsAsync(string contract, string application, AzureAdmin.ReplayOptions options, CancellationToken ct) => Replay($"replay-events {contract} {application}", options);

    public Task<AzureAdmin.ReplayReport> ReplayCommandsAsync(string endpoint, string contract, AzureAdmin.ReplayOptions options, CancellationToken ct) => Replay($"replay-commands {endpoint} {contract}", options);

    private Task<AzureAdmin.ReplayReport> Replay(string call, AzureAdmin.ReplayOptions options)
    {
        Calls.Add(call);
        LastReplayOptions = options;
        if (Throw is not null) throw Throw;
        return Task.FromResult(Report ?? new AzureAdmin.ReplayReport([], false, null, options.DryRun));
    }
}

internal sealed class FakeAws : IAwsFailedMessageClient
{
    public List<FailedMessageRecord> Records { get; } = [];
    public FailedMessageCount Count { get; set; } = new(0, false, "sqs-approximate");
    public AwsAdmin.ReplayReport? Report { get; set; }
    public Exception? Throw { get; set; }
    public List<string> Calls { get; } = [];
    public AwsAdmin.ReplayOptions? LastReplayOptions { get; private set; }

    public Task<IReadOnlyList<FailedMessageRecord>> InspectEventsAsync(string contract, string application, int limit, bool showPayload, CancellationToken ct) => Inspect($"inspect-events {contract} {application}", limit);

    public Task<IReadOnlyList<FailedMessageRecord>> InspectCommandsAsync(string endpoint, string contract, int limit, bool showPayload, CancellationToken ct) => Inspect($"inspect-commands {endpoint} {contract}", limit);

    public Task<IReadOnlyList<FailedMessageRecord>> InspectSubscriptionFailuresAsync(string contract, string application, int limit, bool showPayload, CancellationToken ct) => Inspect($"inspect-subscription {contract} {application}", limit);

    private Task<IReadOnlyList<FailedMessageRecord>> Inspect(string call, int limit)
    {
        Calls.Add(call);
        if (Throw is not null) throw Throw;
        return Task.FromResult<IReadOnlyList<FailedMessageRecord>>(Records.Take(limit).ToList());
    }

    public Task<FailedMessageCount> CountEventsAsync(string contract, string application, CancellationToken ct) { Calls.Add($"count-events {contract} {application}"); return Throw is not null ? throw Throw : Task.FromResult(Count); }

    public Task<FailedMessageCount> CountCommandsAsync(string endpoint, string contract, CancellationToken ct) { Calls.Add($"count-commands {endpoint} {contract}"); return Throw is not null ? throw Throw : Task.FromResult(Count); }

    public Task<FailedMessageCount> CountSubscriptionFailuresAsync(string contract, string application, CancellationToken ct) { Calls.Add($"count-subscription {contract} {application}"); return Throw is not null ? throw Throw : Task.FromResult(Count); }

    public Task<AwsAdmin.ReplayReport> ReplayEventsAsync(string contract, string application, AwsAdmin.ReplayOptions options, CancellationToken ct) => Replay($"replay-events {contract} {application}", options);

    public Task<AwsAdmin.ReplayReport> ReplayCommandsAsync(string endpoint, string contract, AwsAdmin.ReplayOptions options, CancellationToken ct) => Replay($"replay-commands {endpoint} {contract}", options);

    private Task<AwsAdmin.ReplayReport> Replay(string call, AwsAdmin.ReplayOptions options)
    {
        Calls.Add(call);
        LastReplayOptions = options;
        if (Throw is not null) throw Throw;
        return Task.FromResult(Report ?? new AwsAdmin.ReplayReport([], [], false, null, options.DryRun));
    }
}
