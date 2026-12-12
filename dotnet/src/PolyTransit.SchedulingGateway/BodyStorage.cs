using PolyTransit.Client.Scheduling;
using PolyTransit.Scheduling.BodyStore.FileSystem;

namespace PolyTransit.SchedulingGateway;

/// <summary>
/// The <c>Scheduling:BodyStore</c> configuration (docs/scheduling-body-storage.md): <c>Type</c> is <c>inline</c> (the default: bodies stay in the scheduling
/// engine) or <c>server-storage</c> (a directory at <c>Path</c>); <c>InlineMaxBytes</c> and <c>MaxBodyBytes</c> tune the thresholds; <c>Sweeper:Enabled</c> (with optional <c>Interval</c> and <c>MinAge</c>) runs the cleanup sweeper in the gateway.
/// </summary>
internal static class BodyStorage
{
    public static Action<SchedulingOptions> Configure(IServiceCollection services, IConfiguration configuration)
    {
        var section = configuration.GetSection("Scheduling:BodyStore");
        var type = (section["Type"] ?? "inline").Trim().ToLowerInvariant();
        switch (type)
        {
            case "inline": break;
            case FileSystemBodyStore.TypeName:
                services.AddFileSystemBodyStore(o => o.Path = section["Path"] ?? "");
                break;
            default:
                throw new InvalidOperationException($"Scheduling:BodyStore:Type is '{section["Type"]}'. Use 'inline' or 'server-storage' (other stores are not available in this build).");
        }
        var sweepRaw = section["Sweeper:Enabled"];
        if (!string.IsNullOrWhiteSpace(sweepRaw) && !bool.TryParse(sweepRaw, out _))
            throw new InvalidOperationException($"Scheduling:BodyStore:Sweeper:Enabled must be true or false, not '{sweepRaw}'.");
        if (bool.TryParse(sweepRaw, out var sweep) && sweep)
        {
            if (type == "inline") throw new InvalidOperationException("Scheduling:BodyStore:Sweeper:Enabled needs a body store: set Scheduling:BodyStore:Type.");
            var interval = Span(section, "Sweeper:Interval");
            var minAge = Span(section, "Sweeper:MinAge");
            var unknownAge = Span(section, "Sweeper:UnknownMinAge");
            services.AddScheduledBodySweeper(o =>
            {
                if (interval is { } i) o.Interval = i;
                if (minAge is { } m) { o.MinAge = m; if (o.UnknownMinAge < m) o.UnknownMinAge = m; }
                if (unknownAge is { } u) o.UnknownMinAge = u;
            });
        }
        var inlineMax = Positive(section, "InlineMaxBytes");
        var max = Positive(section, "MaxBodyBytes");
        return o =>
        {
            if (inlineMax is { } i) o.InlineMaxBytes = (int)Math.Min(i, int.MaxValue);
            if (max is { } m) o.MaxBodyBytes = m;
        };
    }

    private static TimeSpan? Span(IConfigurationSection section, string key)
    {
        var raw = section[key];
        if (string.IsNullOrWhiteSpace(raw)) return null;
        if (!TimeSpan.TryParse(raw, System.Globalization.CultureInfo.InvariantCulture, out var value) || value < TimeSpan.Zero)
            throw new InvalidOperationException($"Scheduling:BodyStore:{key} must be a time span such as 01:00:00, not '{raw}'.");
        return value;
    }

    private static long? Positive(IConfigurationSection section, string key)
    {
        var raw = section[key];
        if (string.IsNullOrWhiteSpace(raw)) return null;
        if (!long.TryParse(raw, out var value) || value < 1) throw new InvalidOperationException($"Scheduling:BodyStore:{key} must be a positive number of bytes, not '{raw}'.");
        return value;
    }
}
