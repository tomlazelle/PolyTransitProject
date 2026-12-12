namespace PolyTransit.Outbox;

/// <summary>Per-message options for writing to the outbox.</summary>
public sealed class OutboxEnqueueOptions
{
    /// <summary>Messages with the same key are published one at a time in the order they were written (docs/outbox.md). Null: no ordering.</summary>
    public string? OrderingKey { get; init; }

    public string? CorrelationId { get; init; }

    public string? CausationId { get; init; }
}

/// <summary>Names a logical outbox. A scope isolates the messages of one application from another's when they share a database (ADR 014).</summary>
public static class OutboxScopes
{
    /// <summary>The scope used when none is configured. Rows written before scopes existed belong to it.</summary>
    public const string Default = "";
}

/// <summary>
/// Application-facing outbox API, independent of the storage technology (docs/outbox.md, ADR 014). The message is validated against its contract now,
/// so a bad message fails the business transaction rather than failing later in the background. The message is stored in the caller's own local
/// transaction and published by the dispatcher after it commits.
/// </summary>
/// <remarks>
/// The <c>transaction</c> argument is the provider's own transaction or session object (for example an <c>NpgsqlTransaction</c>). It is opaque to
/// PolyTransit: the configured provider decides whether it can join it and throws <see cref="OutboxTransactionMismatchException"/> otherwise, before
/// anything is written.
/// </remarks>
public interface IMessageOutbox
{
    /// <summary>Stores an event (the type must be registered with <c>AddPublisher</c>).</summary>
    Task EnqueueAsync<T>(object transaction, T message, OutboxEnqueueOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>Stores a point-to-point command to <paramref name="endpoint"/> (the type must be registered with <c>AddCommandSender</c>).</summary>
    Task EnqueueSendAsync<T>(object transaction, string endpoint, T command, OutboxEnqueueOptions? options = null, CancellationToken cancellationToken = default);
}

/// <summary>
/// The transactional <b>write</b> half of an outbox storage provider: stores a prepared message so that it exists if and only if the caller's transaction
/// commits. The dispatcher-side half is <see cref="IOutboxStore"/>. A provider supplies both, with the same <see cref="Scope"/>.
/// </summary>
public interface IOutboxWriter
{
    /// <summary>Short provider name used in diagnostics (for example <c>postgres</c>).</summary>
    string Provider { get; }

    /// <summary>The logical outbox rows are written to. Must equal <see cref="IOutboxStore.Scope"/>.</summary>
    string Scope { get; }

    /// <summary>True when <paramref name="transaction"/> is a transaction or session this provider can join. Never throws.</summary>
    bool CanJoin(object transaction);

    /// <summary>
    /// Writes <paramref name="entry"/> as part of <paramref name="transaction"/>. Must throw <see cref="OutboxTransactionMismatchException"/> when
    /// <see cref="CanJoin"/> is false, and must never commit, roll back or silently fall back to a separate transaction: that would break atomicity.
    /// </summary>
    Task WriteAsync(object transaction, NewOutboxEntry entry, CancellationToken cancellationToken);
}

/// <summary>The transaction passed to an enqueue is not one the configured outbox provider can join.</summary>
public sealed class OutboxTransactionMismatchException(string provider, Type? actual) : InvalidOperationException(
    $"The outbox provider '{provider}' cannot join a transaction of type {actual?.FullName ?? "null"}. Pass the transaction or session of the same database the outbox is stored in.")
{
    public string Provider { get; } = provider;
}
