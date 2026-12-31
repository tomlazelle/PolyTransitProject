namespace PolyTransit.Dashboard.Audit;

/// <summary>An action whose intent is on record. Complete it once with the outcome; if the process stops first, it stays visible as incomplete.</summary>
public interface IAuditAction
{
    Guid Id { get; }

    /// <summary>Records the outcome. Throws <see cref="AuditUnavailableException"/> when the store is down (the action already ran: report its result and log this), and <see cref="InvalidOperationException"/> if it was completed before.</summary>
    Task CompleteAsync(AuditCompletion completion, CancellationToken ct = default);
}

/// <summary>The dashboard's audit log. There is no update or delete here: a record is added, completed once and, much later, removed by <see cref="IAuditRetention"/>.</summary>
public interface IAuditTrail
{
    /// <summary>Records the intent. Throws <see cref="AuditUnavailableException"/> when it cannot, and then the action must not run.</summary>
    Task<IAuditAction> BeginAsync(AuditIntent intent, CancellationToken ct = default);

    /// <summary>Records an attempt that was refused before anything ran (result <c>denied</c>), as one finished record.</summary>
    Task RecordDeniedAsync(AuditIntent intent, string? reason, CancellationToken ct = default);

    Task<AuditPage> QueryAsync(AuditQuery query, CancellationToken ct = default);

    /// <summary>One record, with the repair diff decrypted when <paramref name="includeRepairDiff"/> is set. Null when there is none.</summary>
    Task<AuditRecord?> GetAsync(Guid id, bool includeRepairDiff, CancellationToken ct = default);
}

/// <summary>Removes expired records. Separate from <see cref="IAuditTrail"/> because it needs a different database role.</summary>
public interface IAuditRetention
{
    /// <summary>Deletes records whose action started before <paramref name="cutoff"/> and returns how many.</summary>
    Task<int> PurgeStartedBeforeAsync(DateTimeOffset cutoff, CancellationToken ct = default);
}
