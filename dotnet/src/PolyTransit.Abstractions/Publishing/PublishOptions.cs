namespace PolyTransit.Publishing;

/// <summary>
/// Optional per-publish settings. Anything left unset is derived (see docs/observability.md): inside a handler the message being
/// handled supplies the correlation and causation ids; elsewhere they stay unset.
/// </summary>
public sealed class PublishOptions
{
    /// <summary>The business workflow this message belongs to. Never a trace id. Empty means "not set".</summary>
    public string? CorrelationId { get; init; }

    /// <summary>The <c>messageId</c> of the message that caused this one. Empty means "not set".</summary>
    public string? CausationId { get; init; }
}
