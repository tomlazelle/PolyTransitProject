namespace PolyTransit.Inbox;

public enum InboxBeginResult
{
    /// <summary>This caller now owns the message and must run the handler, then <see cref="IInboxStore.CompleteAsync"/> or <see cref="IInboxStore.AbandonAsync"/>.</summary>
    Started,

    /// <summary>The message was already processed successfully. Acknowledge it without running the handler.</summary>
    Duplicate,

    /// <summary>Another worker holds an unexpired lease on it. Do not run the handler; try again later.</summary>
    InProgress,
}

/// <summary>The outcome of a claim attempt. <see cref="Token"/> identifies this claim when <see cref="Result"/> is <see cref="InboxBeginResult.Started"/>.</summary>
public readonly record struct InboxClaim(InboxBeginResult Result, string? Token = null);

/// <summary>
/// Remembers which messages a consumer has already processed, keyed by <c>(consumer, messageId)</c> (docs/idempotency.md).
/// Implementations must make <see cref="TryBeginAsync"/> atomic: of many concurrent callers for one key, exactly one gets
/// <see cref="InboxBeginResult.Started"/>.
/// </summary>
public interface IInboxStore
{
    /// <summary>Claims the message for <paramref name="lease"/>. An expired lease (a crashed worker) can be claimed again.</summary>
    Task<InboxClaim> TryBeginAsync(string consumer, string messageId, TimeSpan lease, CancellationToken cancellationToken);

    /// <summary>Marks the message as processed. Idempotent.</summary>
    Task CompleteAsync(string consumer, string messageId, CancellationToken cancellationToken);

    /// <summary>
    /// Releases this claim after a failed handler so the retry can run it again. Only the claim identified by
    /// <paramref name="token"/> is released: if the lease expired and another worker took over, that worker's claim is left alone.
    /// </summary>
    Task AbandonAsync(string consumer, string messageId, string token, CancellationToken cancellationToken);

    /// <summary>
    /// Deletes processed records older than <paramref name="retention"/> for the given <paramref name="consumers"/> only
    /// (a store may be shared by applications with different retention); returns how many.
    /// </summary>
    Task<int> PurgeAsync(TimeSpan retention, IReadOnlyCollection<string> consumers, CancellationToken cancellationToken);
}
