namespace PolyTransit.Messages;

/// <summary>The message currently being handled in this logical flow of control.</summary>
public sealed record CurrentMessage(Guid MessageId, string? CorrelationId, string? CausationId);

/// <summary>
/// Ambient access to the message being handled. Flows with async calls (an <see cref="AsyncLocal{T}"/>), so a publish from inside a
/// handler inherits correlation and causation without passing anything.
/// </summary>
public static class MessageScope
{
    private static readonly AsyncLocal<CurrentMessage?> Slot = new();

    /// <summary>The message being handled, or <c>null</c> outside a handler.</summary>
    public static CurrentMessage? Current => Slot.Value;

    /// <summary>Makes <paramref name="message"/> current until the returned scope is disposed.</summary>
    public static IDisposable Enter(CurrentMessage message)
    {
        var previous = Slot.Value;
        Slot.Value = message;
        return new Restore(previous);
    }

    private sealed class Restore(CurrentMessage? previous) : IDisposable
    {
        public void Dispose() => Slot.Value = previous;
    }
}

/// <summary>How a published message gets its correlation and causation ids (the same rule in every SDK; conformance/tracing/correlation.json).</summary>
public static class CorrelationRules
{
    /// <summary>
    /// Explicit values win. Otherwise, inside a handler: causation = the inbound message id, correlation = the inbound correlation id,
    /// or the inbound message id when it has none. Outside a handler both stay <c>null</c>. Empty strings mean "not set".
    /// </summary>
    public static (string? CorrelationId, string? CausationId) Resolve(
        CurrentMessage? inbound, string? explicitCorrelationId, string? explicitCausationId)
    {
        var correlation = NullIfEmpty(explicitCorrelationId);
        var causation = NullIfEmpty(explicitCausationId);
        if (inbound is null) return (correlation, causation);

        var inboundId = inbound.MessageId.ToString().ToLowerInvariant();
        return (correlation ?? NullIfEmpty(inbound.CorrelationId) ?? inboundId, causation ?? inboundId);
    }

    private static string? NullIfEmpty(string? value) => string.IsNullOrEmpty(value) ? null : value;
}
