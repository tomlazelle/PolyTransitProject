using PolyTransit.Client.Publishing;
using PolyTransit.Outbox;
using PolyTransit.Publishing;

namespace PolyTransit.Client.Outbox;

/// <summary>
/// The storage-neutral <see cref="IMessageOutbox"/>: prepares the message with the normal publish pipeline (registration, contract validation,
/// envelope, headers) and hands it to the configured <see cref="IOutboxWriter"/>. It never opens a transaction of its own.
/// </summary>
public sealed class MessageOutbox : IMessageOutbox
{
    private readonly MessagePublisher _publisher;
    private readonly IOutboxWriter _writer;

    public MessageOutbox(MessagePublisher publisher, IOutboxWriter writer, IOutboxStore store)
    {
        if (writer.Scope != store.Scope)
            throw new InvalidOperationException(
                $"The outbox writer writes to scope '{writer.Scope}' but the store dispatches scope '{store.Scope}': messages would never be published. Configure one scope for the provider.");
        _publisher = publisher;
        _writer = writer;
    }

    public Task EnqueueAsync<T>(object transaction, T message, OutboxEnqueueOptions? options = null, CancellationToken cancellationToken = default) =>
        EnqueueCoreAsync(transaction, message, endpoint: null, options, cancellationToken);

    public Task EnqueueSendAsync<T>(object transaction, string endpoint, T command, OutboxEnqueueOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        return EnqueueCoreAsync(transaction, command, endpoint, options, cancellationToken);
    }

    private async Task EnqueueCoreAsync<T>(object transaction, T message, string? endpoint, OutboxEnqueueOptions? options, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        if (!_writer.CanJoin(transaction)) throw new OutboxTransactionMismatchException(_writer.Provider, transaction.GetType());   // before any work
        options ??= new OutboxEnqueueOptions();
        var prepared = _publisher.Prepare(message, endpoint, new PublishOptions { CorrelationId = options.CorrelationId, CausationId = options.CausationId });
        await _writer.WriteAsync(transaction, new NewOutboxEntry(
            prepared.MessageId, prepared.Contract, prepared.Endpoint, options.OrderingKey,
            prepared.Headers, System.Text.Encoding.UTF8.GetString(prepared.Body.Span)), cancellationToken);
    }
}
