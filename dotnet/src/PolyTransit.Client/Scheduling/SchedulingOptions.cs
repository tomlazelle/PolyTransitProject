namespace PolyTransit.Client.Scheduling;

/// <summary>Settings for <see cref="MessageScheduler"/>.</summary>
public sealed class SchedulingOptions
{
    /// <summary>
    /// The identity this service schedules as. It is stored with each schedule and presented on every read, cancel and reschedule, so a provider
    /// that enforces owner checks lets one service see only its own schedules. Null means unowned.
    /// </summary>
    public string? Owner { get; set; }

    /// <summary>
    /// With a body store configured, a message whose canonical envelope is larger than this many bytes is kept in the store and only a reference
    /// goes to the scheduling engine; smaller ones stay inline. Ignored when no body store is registered. Default 256 KiB.
    /// </summary>
    public int InlineMaxBytes { get; set; } = 256 * 1024;

    /// <summary>
    /// The largest canonical envelope that may be scheduled at all, store or no store. A larger message is refused with
    /// <see cref="PolyTransit.Scheduling.ScheduleBodyTooLargeException"/> before anything is written. Default: no limit (the gateway still limits each request by <c>Gateway:MaxBodyBytes</c>).
    /// </summary>
    public long MaxBodyBytes { get; set; } = long.MaxValue;
}
