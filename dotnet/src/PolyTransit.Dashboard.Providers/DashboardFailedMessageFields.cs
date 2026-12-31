using PolyTransit.Transport;

namespace PolyTransit.Dashboard.Providers;

/// <summary>What an adapter could read from a broker message, before the provider adds its own context. Nothing here is guessed: absent is <c>null</c>.</summary>
internal sealed record DashboardFailedMessageFields(
    string? MessageId,
    string OriginalDestination,
    string? Contract,
    string? ContractVersion,
    string? SourceApplication,
    string? ConsumerApplication,
    FailureStage? FailureStage,
    string? NativeReason,
    string? NativeDescription,
    string? Diagnostics,
    DateTimeOffset? FirstFailedAt,
    DateTimeOffset? LastFailedAt,
    int? Attempts,
    string? CorrelationId,
    string? CausationId,
    string? TraceParent,
    int ReplayCount,
    DateTimeOffset? LastReplayedAt,
    string? ReplayedFrom,
    bool PayloadRetrievable,
    int SizeBytes,
    string? Payload)
{
    public DashboardFailedMessage ToMessage(string provider, string environment, FailedMessageDestination destination, string nativeAddress, InspectionEffect effect)
    {
        var quality = new Dictionary<string, FieldQuality>(StringComparer.Ordinal);
        void Field(string name, object? value) => quality[name] = value is null ? FieldQuality.Unavailable : FieldQuality.Exact;
        Field(nameof(MessageId), MessageId);
        Field(nameof(Contract), Contract);
        Field(nameof(ContractVersion), ContractVersion);
        Field(nameof(SourceApplication), SourceApplication);
        Field(nameof(ConsumerApplication), ConsumerApplication);
        Field(nameof(FailureStage), FailureStage);
        Field(nameof(NativeReason), NativeReason);
        Field(nameof(NativeDescription), NativeDescription);
        Field(nameof(Diagnostics), Diagnostics);
        Field(nameof(FirstFailedAt), FirstFailedAt);
        Field(nameof(LastFailedAt), LastFailedAt);
        Field(nameof(Attempts), Attempts);
        Field(nameof(CorrelationId), CorrelationId);
        Field(nameof(CausationId), CausationId);
        Field(nameof(TraceParent), TraceParent);
        if (ReplayCount > 0)
        {
            // Never replayed: there is nothing to know. Replayed: the record should say when and from where.
            Field(nameof(LastReplayedAt), LastReplayedAt);
            Field(nameof(ReplayedFrom), ReplayedFrom);
        }
        return new DashboardFailedMessage(
            provider, environment, destination.Id, nativeAddress, OriginalDestination, MessageId, Contract, ContractVersion, destination.Kind,
            SourceApplication, ConsumerApplication, FailureStage, destination.Source, NativeReason, NativeDescription, Diagnostics, FirstFailedAt, LastFailedAt, Attempts,
            CorrelationId, CausationId, TraceParent, ReplayCount, LastReplayedAt, ReplayedFrom, PayloadRetrievable, SizeBytes, effect, quality, Payload);
    }

    /// <summary>The Azure and AWS admins already return the neutral record: carry its fields over.</summary>
    public static DashboardFailedMessageFields From(FailedMessageRecord r) => new(
        r.MessageId, r.OriginalDestination, r.Contract, r.ContractVersion, r.SourceApplication, r.ConsumerApplication, r.FailureStage, r.NativeReason, r.NativeDescription, r.Diagnostics,
        r.FirstFailedAt, r.LastFailedAt, r.Attempts, r.CorrelationId, r.CausationId, r.TraceParent, r.ReplayCount, r.LastReplayedAt, r.ReplayedFrom, r.PayloadRetrievable, r.SizeBytes, r.Payload);
}
