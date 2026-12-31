namespace PolyTransit.Dashboard.Audit;

/// <summary>The sensitive actions the dashboard records. The strings are stored and shown; they match the CHECK constraint in <c>docs/dashboard-audit-postgres.sql</c>.</summary>
public static class AuditActions
{
    public const string PayloadReveal = "payload-reveal";
    public const string ReplayDryRun = "replay-dry-run";
    public const string ReplayExecute = "replay-execute";
    public const string Repair = "repair";
    public const string ContractPublish = "contract-publish";
    public const string RetentionPurge = "retention-purge";

    public static readonly IReadOnlyList<string> All = [PayloadReveal, ReplayDryRun, ReplayExecute, Repair, ContractPublish, RetentionPurge];
}

/// <summary>How an action ended. A timeout whose outcome is not known is <see cref="Unknown"/>, never <see cref="Rejected"/>. An action that has not ended has no result: it is incomplete.</summary>
public static class AuditResults
{
    public const string DryRun = "dry-run";
    public const string Accepted = "accepted";
    public const string Unknown = "unknown";
    public const string Rejected = "rejected";
    public const string Denied = "denied";
    public const string Failed = "failed";

    public static readonly IReadOnlyList<string> All = [DryRun, Accepted, Unknown, Rejected, Denied, Failed];
}

/// <summary>Who acted: the stable subject id from the identity provider, a display name and the dashboard roles held at that moment.</summary>
public sealed record AuditActor(string Subject, string? Name, IReadOnlyList<string> Roles);

/// <summary>What is about to happen. Written before a mutating provider call starts, so an action whose intent cannot be recorded does not run.</summary>
public sealed record AuditIntent(
    AuditActor Actor,
    string Action,
    string? Environment,
    string? Provider,
    string? Destination,
    IReadOnlyList<string> MessageIds,
    string CorrelationId);

/// <summary>One message's outcome within an action. <see cref="Detail"/> is a short reason from the facade, never message content.</summary>
public sealed record AuditMessageOutcome(string MessageId, string Outcome, string? Detail = null);

/// <summary>A repair: the original and the new message. Hashes are kept as they are. The diff is message content: it is encrypted before it is stored.</summary>
public sealed record RepairAudit(string OriginalMessageId, string? NewMessageId, string? OriginalSha256, string? NewSha256, string? Diff);

/// <summary>How the action ended.</summary>
public sealed record AuditCompletion(string Result, IReadOnlyList<AuditMessageOutcome>? Outcomes = null, string? Detail = null, RepairAudit? Repair = null);

/// <summary>A stored repair. <see cref="Diff"/> is the decrypted diff, present only when it was asked for and could be decrypted; <see cref="DiffUnavailable"/> says why not.</summary>
public sealed record RepairAuditRecord(string? OriginalMessageId, string? NewMessageId, string? OriginalSha256, string? NewSha256, bool HasDiff, string? Diff, string? DiffUnavailable);

public sealed record AuditRecord(
    Guid Id,
    long Seq,
    AuditActor Actor,
    string Action,
    string? Environment,
    string? Provider,
    string? Destination,
    IReadOnlyList<string> MessageIds,
    string CorrelationId,
    DateTimeOffset StartedAt,
    DateTimeOffset? CompletedAt,
    string? Result,
    IReadOnlyList<AuditMessageOutcome> Outcomes,
    string? Detail,
    RepairAuditRecord? Repair)
{
    /// <summary>Intent recorded, no outcome: the action is still running, or the process stopped before it finished.</summary>
    public bool Incomplete => Result is null;
}

/// <summary>A read filter. Everything is optional; <see cref="Limit"/> is bounded.</summary>
public sealed record AuditQuery(string? Actor = null, string? Action = null, string? Environment = null, DateTimeOffset? From = null, DateTimeOffset? To = null, string? MessageId = null, int Limit = AuditQuery.DefaultLimit, long? Before = null)
{
    public const int DefaultLimit = 50;
    public const int MaxLimit = 200;
}

/// <summary>Newest first. <see cref="NextBefore"/> is the cursor for the next page, or null at the end.</summary>
public sealed record AuditPage(IReadOnlyList<AuditRecord> Items, long? NextBefore);

/// <summary>The audit store could not record an action. The caller must not run the action, and says so. The message never carries database text.</summary>
public sealed class AuditUnavailableException(string message, Exception? inner = null) : Exception(message, inner);
