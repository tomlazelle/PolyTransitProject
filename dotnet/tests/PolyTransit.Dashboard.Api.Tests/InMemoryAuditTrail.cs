using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using PolyTransit.Dashboard.Api.Audit;
using PolyTransit.Dashboard.Audit;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>
/// A stand-in for the PostgreSQL audit store, so the host's own behaviour (what it records, what it refuses, who may read) is tested without a database. The store itself is tested
/// against a real PostgreSQL in <c>PolyTransit.Dashboard.Audit.Tests</c>.
/// </summary>
public sealed class InMemoryAuditTrail : IAuditTrail, IAuditRetention
{
    private readonly object _gate = new();
    private readonly List<AuditRecord> _records = [];
    private long _seq;

    /// <summary>When set, every call fails as an unreachable database would.</summary>
    public volatile bool Unavailable;
    public int Purges;

    public IReadOnlyList<AuditRecord> Records { get { lock (_gate) return [.. _records]; } }

    public Task<IAuditAction> BeginAsync(AuditIntent intent, CancellationToken ct = default)
    {
        if (Unavailable) throw new AuditUnavailableException("The audit store is unavailable.");
        lock (_gate)
        {
            var id = Guid.NewGuid();
            _records.Add(New(id, intent, null));
            return Task.FromResult<IAuditAction>(new Action(this, id));
        }
    }

    public Task RecordDeniedAsync(AuditIntent intent, string? reason, CancellationToken ct = default)
    {
        if (Unavailable) throw new AuditUnavailableException("The audit store is unavailable.");
        lock (_gate) _records.Add(New(Guid.NewGuid(), intent, new AuditCompletion(AuditResults.Denied, Detail: reason)));
        return Task.CompletedTask;
    }

    public Task<AuditPage> QueryAsync(AuditQuery q, CancellationToken ct = default)
    {
        if (Unavailable) throw new AuditUnavailableException("The audit store is unavailable.");
        lock (_gate)
        {
            var matches = _records.AsEnumerable().Reverse()
                .Where(r => (q.Actor is null || r.Actor.Subject == q.Actor) && (q.Action is null || r.Action == q.Action) && (q.Environment is null || r.Environment == q.Environment)
                            && (q.MessageId is null || r.MessageIds.Contains(q.MessageId)) && (q.Before is null || r.Seq < q.Before)
                            && (q.From is null || r.StartedAt >= q.From) && (q.To is null || r.StartedAt < q.To))
                .Take(q.Limit + 1).ToList();
            var more = matches.Count > q.Limit;
            if (more) matches.RemoveAt(matches.Count - 1);
            return Task.FromResult(new AuditPage(matches, more ? matches[^1].Seq : null));
        }
    }

    public Task<AuditRecord?> GetAsync(Guid id, bool includeRepairDiff, CancellationToken ct = default)
    {
        if (Unavailable) throw new AuditUnavailableException("The audit store is unavailable.");
        lock (_gate) return Task.FromResult(_records.FirstOrDefault(r => r.Id == id) is { } r ? r with { Repair = r.Repair is null ? null : r.Repair with { Diff = includeRepairDiff ? r.Repair.Diff : null } } : null);
    }

    public Task<int> PurgeStartedBeforeAsync(DateTimeOffset cutoff, CancellationToken ct = default)
    {
        Interlocked.Increment(ref Purges);
        return Task.FromResult(0);
    }

    private AuditRecord New(Guid id, AuditIntent i, AuditCompletion? done) => new(
        id, Interlocked.Increment(ref _seq), i.Actor, i.Action, i.Environment, i.Provider, i.Destination, i.MessageIds, i.CorrelationId, DateTimeOffset.UtcNow,
        done is null ? null : DateTimeOffset.UtcNow, done?.Result, done?.Outcomes ?? [], done?.Detail, null);

    private void Complete(Guid id, AuditCompletion c)
    {
        lock (_gate)
        {
            var at = _records.FindIndex(r => r.Id == id);
            if (_records[at].Result is not null) throw new InvalidOperationException("already completed");
            var r = _records[at];
            _records[at] = r with
            {
                CompletedAt = DateTimeOffset.UtcNow, Result = c.Result, Outcomes = c.Outcomes ?? [], Detail = c.Detail,
                Repair = c.Repair is null ? null : new RepairAuditRecord(c.Repair.OriginalMessageId, c.Repair.NewMessageId, c.Repair.OriginalSha256, c.Repair.NewSha256, c.Repair.Diff is not null, c.Repair.Diff, null),
            };
        }
    }

    private sealed class Action(InMemoryAuditTrail owner, Guid id) : IAuditAction
    {
        public Guid Id { get; } = id;
        public Task CompleteAsync(AuditCompletion completion, CancellationToken ct = default)
        {
            if (owner.Unavailable) throw new AuditUnavailableException("The audit store is unavailable.");
            owner.Complete(Id, completion);
            return Task.CompletedTask;
        }
    }
}

/// <summary>
/// Sensitive endpoints the way US-012 to US-014 will write them: policy, <c>RequireAudited</c>, intent recorded first, then the provider call, then the outcome. They exist only in these tests.
/// <see cref="ProviderCalls"/> counts the "provider calls" that ran.
/// </summary>
public sealed class TestSensitiveEndpoints : IDashboardEndpointModule
{
    public int ProviderCalls;

    public void Map(IEndpointRouteBuilder endpoints)
    {
        endpoints.MapPost("/api/test/{environment}/{destination}/replay", async (string environment, string destination, [Microsoft.AspNetCore.Mvc.FromQuery] string[] ids, HttpContext http, IAuditTrail audit) =>
        {
            var action = await audit.BeginAsync(http, AuditActions.ReplayExecute, environment, "rabbitmq", destination, ids);   // not recorded: not run
            Interlocked.Increment(ref ProviderCalls);
            await action.CompleteAsync(new AuditCompletion(AuditResults.Accepted, [.. ids.Select(i => new AuditMessageOutcome(i, "replayed"))]), http.RequestAborted);
            return Results.Ok(new { replayed = ids.Length });
        }).RequireAuthorization("replayer").RequireAudited(AuditActions.ReplayExecute);

        endpoints.MapPost("/api/test/{environment}/{destination}/repair", async (string environment, string destination, string id, HttpContext http, IAuditTrail audit) =>
        {
            var action = await audit.BeginAsync(http, AuditActions.Repair, environment, "rabbitmq", destination, [id]);
            Interlocked.Increment(ref ProviderCalls);
            await action.CompleteAsync(new AuditCompletion(AuditResults.Accepted, [new AuditMessageOutcome(id, "reposted")],
                Repair: new RepairAudit(id, id + "-fixed", AuditHash.Sha256Hex("a"u8), AuditHash.Sha256Hex("b"u8), "{\"card\":\"4111\"}")), http.RequestAborted);
            return Results.Ok();
        }).RequireAuthorization("repairer").RequireAudited(AuditActions.Repair);

        // A payload reveal: the response carries the payload, the audit record must not.
        endpoints.MapGet("/api/test/{environment}/{destination}/reveal/{id}", async (string environment, string destination, string id, HttpContext http, IAuditTrail audit) =>
        {
            var action = await audit.BeginAsync(http, AuditActions.PayloadReveal, environment, "rabbitmq", destination, [id]);
            await action.CompleteAsync(new AuditCompletion(AuditResults.Accepted, [new AuditMessageOutcome(id, "revealed")]), http.RequestAborted);
            return Results.Ok(new { payload = "PAYLOAD-SENTINEL-8841" });
        }).RequireAuthorization("payload-reader").RequireAudited(AuditActions.PayloadReveal);
    }
}
