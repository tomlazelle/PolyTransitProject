using Npgsql;
using PolyTransit.Client.Publishing;
using PolyTransit.Outbox;
using PolyTransit.Publishing;

namespace PolyTransit.Outbox.Postgres;

/// <summary>Per-message options for writing to the outbox.</summary>
public sealed class OutboxEnqueueOptions
{
    /// <summary>Messages with the same key are published one at a time in the order they were written (docs/outbox.md). Null: no ordering.</summary>
    public string? OrderingKey { get; init; }

    public string? CorrelationId { get; init; }

    public string? CausationId { get; init; }
}

/// <summary>
/// Writes messages to the outbox inside <b>your</b> database transaction (docs/outbox.md). The message is validated against its contract
/// now, so a bad message fails the business transaction instead of failing later in the background.
/// </summary>
public interface IPostgresOutbox
{
    /// <summary>Stores an event (the type must be registered with <c>AddPublisher</c>). It is published after <paramref name="transaction"/> commits.</summary>
    Task EnqueueAsync<T>(NpgsqlTransaction transaction, T message, OutboxEnqueueOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>Stores a command to <paramref name="endpoint"/> (the type must be registered with <c>AddCommandSender</c>).</summary>
    Task EnqueueSendAsync<T>(NpgsqlTransaction transaction, string endpoint, T command, OutboxEnqueueOptions? options = null, CancellationToken cancellationToken = default);
}

public sealed class PostgresOutbox(MessagePublisher publisher, PostgresOutboxStore store) : IPostgresOutbox
{
    public Task EnqueueAsync<T>(NpgsqlTransaction transaction, T message, OutboxEnqueueOptions? options = null, CancellationToken cancellationToken = default) =>
        EnqueueCoreAsync(transaction, message, endpoint: null, options, cancellationToken);

    public Task EnqueueSendAsync<T>(NpgsqlTransaction transaction, string endpoint, T command, OutboxEnqueueOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        return EnqueueCoreAsync(transaction, command, endpoint, options, cancellationToken);
    }

    private async Task EnqueueCoreAsync<T>(NpgsqlTransaction transaction, T message, string? endpoint, OutboxEnqueueOptions? options, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        options ??= new OutboxEnqueueOptions();
        var prepared = publisher.Prepare(message, endpoint,
            new PublishOptions { CorrelationId = options.CorrelationId, CausationId = options.CausationId });
        await store.InsertAsync(transaction, new NewOutboxEntry(
            prepared.MessageId, prepared.Contract, prepared.Endpoint, options.OrderingKey,
            prepared.Headers, System.Text.Encoding.UTF8.GetString(prepared.Body.Span)), cancellationToken);
    }
}
