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

/// <summary>
/// Remembers which messages a consumer has already processed, keyed by <c>(consumer, messageId)</c> (docs/idempotency.md).
/// Implementations must make <see cref="TryBeginAsync"/> atomic: of many concurrent callers for one key, exactly one gets
/// <see cref="InboxBeginResult.Started"/>.
/// </summary>
public interface IInboxStore
{
    /// <summary>Claims the message for <paramref name="lease"/>. An expired lease (a crashed worker) can be claimed again.</summary>
    Task<InboxBeginResult> TryBeginAsync(string consumer, string messageId, TimeSpan lease, CancellationToken cancellationToken);

    /// <summary>Marks the message as processed. Idempotent.</summary>
    Task CompleteAsync(string consumer, string messageId, CancellationToken cancellationToken);

    /// <summary>Releases a claim after a failed handler so the retry can run it again.</summary>
    Task AbandonAsync(string consumer, string messageId, CancellationToken cancellationToken);

    /// <summary>Deletes processed records older than <paramref name="retention"/>; returns how many.</summary>
    Task<int> PurgeAsync(TimeSpan retention, CancellationToken cancellationToken);
}
