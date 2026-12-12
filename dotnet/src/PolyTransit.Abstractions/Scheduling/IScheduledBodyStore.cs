namespace PolyTransit.Scheduling;

/// <summary>
/// Where the body of a scheduled message is kept when it is too large to store inline in the scheduling engine's own tables
/// (docs/adr/013-scheduled-body-storage.md). The scheduler writes the body here before it creates the schedule and leaves only a small
/// reference with the provider; the dispatcher reads it back by that reference when the schedule is due.
/// A store keeps opaque bytes under a key (the schedule id). It does not interpret them.
/// </summary>
public interface IScheduledBodyStore
{
    /// <summary>The configuration name of this store (<c>server-storage</c>, <c>azure-blob</c>, <c>aws-s3</c>), recorded in each reference.</summary>
    string Type { get; }

    /// <summary>Durably writes the body. Writing the same key again replaces it with identical content; it must not leave a partial body readable.</summary>
    Task WriteAsync(string key, ReadOnlyMemory<byte> body, CancellationToken cancellationToken);

    /// <summary>Returns the body, or null when there is none under the key.</summary>
    Task<byte[]?> ReadAsync(string key, CancellationToken cancellationToken);

    /// <summary>Lists every stored body with when it was written, for cleanup. May be slow on a large store; the order is unspecified.</summary>
    IAsyncEnumerable<StoredBodyInfo> ListAsync(CancellationToken cancellationToken);

    /// <summary>Removes the body. Removing a missing body is not an error.</summary>
    Task DeleteAsync(string key, CancellationToken cancellationToken);
}

/// <summary>A body in a store: its key and when it was last written (UTC).</summary>
public sealed record StoredBodyInfo(string Key, DateTimeOffset WrittenAtUtc);

/// <summary>The message is larger than the configured maximum body size. Nothing was scheduled.</summary>
public sealed class ScheduleBodyTooLargeException(long size, long maxBytes)
    : InvalidOperationException($"The scheduled message body is {size} bytes, over the configured maximum of {maxBytes} bytes.")
{
    public long Size { get; } = size;
    public long MaxBytes { get; } = maxBytes;
}

/// <summary>A schedule's body could not be read back from its body store (missing, corrupted, or no store configured). The dispatch fails and is retried.</summary>
public sealed class ScheduledBodyUnavailableException(string message, Exception? inner = null) : InvalidOperationException(message, inner);
