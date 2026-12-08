namespace PolyTransit.Transport;

/// <summary>
/// The retry policy for a failing consumer: how long to wait before each retry. Transport-neutral and pure, so every SDK
/// can compute the identical ladder (see docs/adr/001-delayed-retry-topology.md and conformance/retry).
/// </summary>
/// <remarks>
/// <para>delay(n) = min(max, round(initial * factor^(n-1))) milliseconds, where n is the failed attempt (1 = first try failed).
/// Rounding is half-up. Attempt <c>maxAttempts</c> failing is not retried; it goes to the error queue.</para>
/// <para>Jitter is "binary": each retry waits either delay(n) or half of it. The broker implements the wait with one queue
/// per distinct delay, so the set of delays must be finite and known when the consumer starts: <see cref="Tiers"/>.</para>
/// <para>An initial delay of zero means immediate redelivery (the pre-PT-101 behaviour, no wait queues).</para>
/// </remarks>
public sealed class RetrySchedule
{
    public RetrySchedule(int maxAttempts, TimeSpan initialDelay, TimeSpan maxDelay, double backoffFactor, bool jitter)
    {
        if (maxAttempts < 1) throw new ArgumentOutOfRangeException(nameof(maxAttempts), "must be at least 1");
        if (initialDelay < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(initialDelay), "must not be negative");
        if (initialDelay > TimeSpan.Zero && maxDelay < initialDelay)
            throw new ArgumentOutOfRangeException(nameof(maxDelay), "must be at least the initial delay");
        if (backoffFactor < 1) throw new ArgumentOutOfRangeException(nameof(backoffFactor), "must be at least 1");

        MaxAttempts = maxAttempts;
        InitialDelay = initialDelay;
        MaxDelay = maxDelay;
        BackoffFactor = backoffFactor;
        Jitter = jitter;
    }

    public int MaxAttempts { get; }
    public TimeSpan InitialDelay { get; }
    public TimeSpan MaxDelay { get; }
    public double BackoffFactor { get; }
    public bool Jitter { get; }

    /// <summary>True when retries are redelivered immediately (no wait queue).</summary>
    public bool IsImmediate => InitialDelay == TimeSpan.Zero;

    /// <summary>The un-jittered delay in whole milliseconds before the retry that follows failed attempt <paramref name="failedAttempt"/> (1-based).</summary>
    public long BaseDelayMs(int failedAttempt)
    {
        if (IsImmediate) return 0;
        var raw = InitialDelay.TotalMilliseconds * Math.Pow(BackoffFactor, failedAttempt - 1);
        var capped = Math.Min(raw, MaxDelay.TotalMilliseconds);
        return Math.Max(1, (long)Math.Floor(capped + 0.5));   // round half up
    }

    /// <summary>The delay to use for a retry. With jitter, a random pick between the base delay and half of it.</summary>
    public long DelayMs(int failedAttempt, Func<double>? random = null)
    {
        var baseDelay = BaseDelayMs(failedAttempt);
        if (!Jitter || IsImmediate) return baseDelay;
        return (random ?? Random.Shared.NextDouble)() < 0.5 ? baseDelay : HalfOf(baseDelay);
    }

    /// <summary>Every delay (ms) this schedule can ever produce: the wait queues a consumer must declare. Empty when immediate.</summary>
    public IReadOnlyList<long> Tiers()
    {
        if (IsImmediate) return [];
        var set = new SortedSet<long>();
        for (var attempt = 1; attempt < MaxAttempts; attempt++)
        {
            var d = BaseDelayMs(attempt);
            set.Add(d);
            if (Jitter) set.Add(HalfOf(d));
        }
        return [.. set];
    }

    private static long HalfOf(long delayMs) => Math.Max(1, delayMs / 2);
}
