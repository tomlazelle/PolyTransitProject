using System.Security.Cryptography;

namespace PolyTransit.Dashboard.Api.Failed;

/// <summary>What one message's replay came to, in words that never carry broker text.</summary>
public sealed record ReplayRunItem(string MessageId, string Outcome, string? Target, string? Detail, string? Stage, IReadOnlyList<string> Warnings);

/// <summary>The end of a run: one item per message asked for.</summary>
public sealed record ReplayRunResult(IReadOnlyList<ReplayRunItem> Items, bool Incomplete, bool Cancelled, bool AuditRecorded, DateTimeOffset FinishedAt);

/// <summary>One live replay. It belongs to the person who started it, in one environment, and lives only in this process's memory.</summary>
public sealed class ReplayRun(string id, string owner, string environment, string provider, string destination, IReadOnlyList<string> messageIds, DateTimeOffset startedAt, CancellationTokenSource cancellation)
{
    private int _cancelRequested;

    public string Id { get; } = id;

    public string Owner { get; } = owner;

    public string Environment { get; } = environment;

    public string Provider { get; } = provider;

    public string Destination { get; } = destination;

    public IReadOnlyList<string> MessageIds { get; } = messageIds;

    public DateTimeOffset StartedAt { get; } = startedAt;

    public CancellationToken Token => cancellation.Token;

    public bool CancelRequested => Volatile.Read(ref _cancelRequested) == 1;

    public ReplayRunResult? Result { get; private set; }

    /// <summary>Asks the run to stop between messages. The admin libraries never interrupt a send that has started.</summary>
    public void Cancel()
    {
        Interlocked.Exchange(ref _cancelRequested, 1);
        try { cancellation.Cancel(); }
        catch (ObjectDisposedException) { /* the run has already ended */ }
    }

    internal void Complete(ReplayRunResult result)
    {
        Result = result;
        cancellation.Dispose();
    }
}

/// <summary>
/// The live replays this process is running or finished a moment ago (US-013). A run is found only by the person who started it in the environment it ran in; nothing here is shared between host instances,
/// so a restart forgets the report (the audit record stays). One person has at most one run per destination at a time, and the process at most <see cref="MaxActive"/>.
/// </summary>
public sealed class ReplayRuns(TimeProvider clock)
{
    public const int MaxActive = 20;
    public const int MaxKept = 200;
    public static readonly TimeSpan KeepFinished = TimeSpan.FromMinutes(15);

    private readonly object _gate = new();
    private readonly Dictionary<string, ReplayRun> _runs = new(StringComparer.Ordinal);

    public enum StartRefusal { None, AlreadyRunning, Busy }

    public (ReplayRun? Run, StartRefusal Refusal) TryStart(string owner, string environment, string provider, string destination, IReadOnlyList<string> messageIds, CancellationToken stopping)
    {
        lock (_gate)
        {
            Purge();
            var active = _runs.Values.Where(r => r.Result is null).ToList();
            if (active.Any(r => r.Owner == owner && r.Environment == environment && r.Provider == provider && r.Destination == destination)) return (null, StartRefusal.AlreadyRunning);
            if (active.Count >= MaxActive) return (null, StartRefusal.Busy);
            var run = new ReplayRun(NewId(), owner, environment, provider, destination, messageIds, clock.GetUtcNow(), CancellationTokenSource.CreateLinkedTokenSource(stopping));
            _runs[run.Id] = run;
            return (run, StartRefusal.None);
        }
    }

    public ReplayRun? Find(string id, string owner, string environment)
    {
        lock (_gate)
        {
            Purge();
            return _runs.TryGetValue(id, out var run) && run.Owner == owner && run.Environment == environment ? run : null;
        }
    }

    public void Finish(ReplayRun run, ReplayRunResult result)
    {
        lock (_gate) run.Complete(result);
    }

    private void Purge()
    {
        var now = clock.GetUtcNow();
        foreach (var old in _runs.Values.Where(r => r.Result is { } done && now - done.FinishedAt > KeepFinished).ToList()) _runs.Remove(old.Id);
        if (_runs.Count <= MaxKept) return;
        foreach (var old in _runs.Values.Where(r => r.Result is not null).OrderBy(r => r.Result!.FinishedAt).Take(_runs.Count - MaxKept).ToList()) _runs.Remove(old.Id);
    }

    private static string NewId() => Convert.ToBase64String(RandomNumberGenerator.GetBytes(18)).Replace('+', '-').Replace('/', '_');
}
