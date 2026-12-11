namespace PolyTransit.Client.Scheduling;

/// <summary>Settings for <see cref="MessageScheduler"/>.</summary>
public sealed class SchedulingOptions
{
    /// <summary>
    /// The identity this service schedules as. It is stored with each schedule and presented on every read, cancel and reschedule, so a provider
    /// that enforces owner checks lets one service see only its own schedules. Null means unowned.
    /// </summary>
    public string? Owner { get; set; }
}
