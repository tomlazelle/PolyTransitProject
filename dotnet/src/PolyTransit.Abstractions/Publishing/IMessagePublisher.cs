namespace PolyTransit.Publishing;

public interface IMessagePublisher
{
    Task PublishAsync<T>(T message, CancellationToken cancellationToken = default);

    /// <summary>Publishes with explicit correlation / causation ids (anything unset is derived, see docs/observability.md).</summary>
    Task PublishAsync<T>(T message, PublishOptions publishOptions, CancellationToken cancellationToken = default);
}
