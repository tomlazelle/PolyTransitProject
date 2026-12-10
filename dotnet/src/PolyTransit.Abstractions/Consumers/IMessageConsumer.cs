using PolyTransit.Contracts;

namespace PolyTransit.Consumers;

public interface IMessageConsumer<T>
{
    Task ConsumeAsync(MessageContext<T> context, CancellationToken cancellationToken);
}

public sealed class MessageContext<T>
{
    public required T Message { get; init; }
    public required Guid MessageId { get; init; }
    public required ContractIdentity Contract { get; init; }
    public string? CorrelationId { get; init; }
    public string? CausationId { get; init; }
    public required DateTimeOffset Timestamp { get; init; }
    public required string Source { get; init; }

    /// <summary>The transport headers of the inbound message.</summary>
    public IReadOnlyDictionary<string, string> Headers { get; init; } = new Dictionary<string, string>();
}
