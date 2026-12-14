namespace PolyTransit.Outbox;

public enum OutboxState
{
    /// <summary>Waiting to be published (or being published under a lease).</summary>
    Pending,

    /// <summary>The broker confirmed it.</summary>
    Sent,

    /// <summary>Poison: gave up after the maximum attempts. Kept for an operator; blocks its ordering key.</summary>
    Failed,
}

/// <summary>A row a dispatcher has claimed. <see cref="Attempts"/> already counts this claim; only the holder of <see cref="ClaimToken"/> may record the result.</summary>
public sealed record OutboxEntry(
    long Seq, Guid MessageId, string Contract, string? Endpoint, string? OrderingKey,
    IReadOnlyDictionary<string, string> Headers, string Body, int Attempts, string ClaimToken);

/// <summary>A message to store: the envelope JSON and headers exactly as they will go on the wire.</summary>
public sealed record NewOutboxEntry(
    Guid MessageId, string Contract, string? Endpoint, string? OrderingKey, IReadOnlyDictionary<string, string> Headers, string Body);

/// <summary>
/// Durable queue of messages waiting to be published (docs/outbox.md, ADR 004). Writing a row is store-specific (it must join the caller's
/// transaction); this interface is what the dispatcher needs. Implementations must make <see cref="ClaimAsync"/> safe for many concurrent
/// dispatchers: a row is handed to one of them until its lease expires.
/// </summary>
public interface IOutboxStore
{
    /// <summary>
    /// The logical outbox this store serves (<see cref="OutboxScopes"/>). Every operation sees only rows written with the same scope, so two applications
    /// sharing a database never claim, purge, requeue or discard each other's messages. Must equal the paired <see cref="IOutboxWriter.Scope"/>.
    /// </summary>
    string Scope => OutboxScopes.Default;

    /// <summary>
    /// Claims up to <paramref name="batchSize"/> due rows for <paramref name="lease"/>, in sequence order, counting an attempt on each. A row whose ordering key
    /// has an earlier row that is still pending or failed is not returned.
    /// </summary>
    Task<IReadOnlyList<OutboxEntry>> ClaimAsync(int batchSize, TimeSpan lease, CancellationToken cancellationToken);

    /// <summary>The broker confirmed the message. All Mark/Release calls return false when the claim was lost (the lease expired and another dispatcher took the row).</summary>
    Task<bool> MarkSentAsync(OutboxEntry entry, CancellationToken cancellationToken);

    /// <summary>Publishing failed; try again after <paramref name="delay"/>.</summary>
    Task<bool> MarkRetryAsync(OutboxEntry entry, TimeSpan delay, string error, CancellationToken cancellationToken);

    /// <summary>
    /// True when this store implements the not-sent rule of ADR 018: <see cref="MarkNotSentAsync"/> refunds the attempt, so a broker outage is never charged against
    /// <c>MaxAttempts</c>. False (the default) keeps the earlier behavior: every failed publish is an ordinary counted retry. A decorator that wraps a store must forward both members.
    /// </summary>
    bool RefundsNotSent => false;

    /// <summary>
    /// Publishing failed because the broker was unreachable (nothing was sent): retry without charging the attempt, so an outage never poisons committed messages. Only called when
    /// <see cref="RefundsNotSent"/> is true. The store refunds the claim's attempt and delays by a quarter of the row's age, between <paramref name="minDelay"/> and
    /// <paramref name="maxDelay"/> (at least one second). The default records an ordinary retry after <paramref name="scheduledDelay"/>.
    /// </summary>
    Task<bool> MarkNotSentAsync(OutboxEntry entry, TimeSpan scheduledDelay, TimeSpan minDelay, TimeSpan maxDelay, string error, CancellationToken cancellationToken) =>
        MarkRetryAsync(entry, scheduledDelay, error, cancellationToken);

    /// <summary>Give up on the message: it becomes poison and is never retried automatically.</summary>
    Task<bool> MarkFailedAsync(OutboxEntry entry, string error, CancellationToken cancellationToken);

    /// <summary>
    /// Releases the claim without counting a failure (shutdown, or a row held back behind an earlier one of its ordering key).
    /// <paramref name="attempted"/> is false when the row was never handed to the transport, so the claim's attempt is refunded; when true
    /// (a publish may have reached the broker) the attempt stays counted, so a row that keeps being interrupted still reaches the poison threshold.
    /// </summary>
    Task<bool> ReleaseAsync(OutboxEntry entry, bool attempted, CancellationToken cancellationToken);

    /// <summary>Deletes sent rows older than <paramref name="retention"/>; returns how many.</summary>
    Task<int> PurgeSentAsync(TimeSpan retention, CancellationToken cancellationToken);

    /// <summary>Returns a poison message to pending with its attempts reset. False when there is no such failed message.</summary>
    Task<bool> RequeueFailedAsync(Guid messageId, CancellationToken cancellationToken);

    /// <summary>Deletes a poison message (which also unblocks its ordering key). False when there is no such failed message.</summary>
    Task<bool> DiscardFailedAsync(Guid messageId, CancellationToken cancellationToken);
}
