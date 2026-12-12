using PolyTransit.Client.Scheduling;
using PolyTransit.Scheduling.BodyStore.FileSystem;

namespace PolyTransit.SchedulingGateway;

/// <summary>
/// The <c>Scheduling:BodyStore</c> configuration (docs/scheduling-body-storage.md): <c>Type</c> is <c>inline</c> (the default: bodies stay in the scheduling
/// engine) or <c>server-storage</c> (a directory at <c>Path</c>); <c>InlineMaxBytes</c> and <c>MaxBodyBytes</c> tune the thresholds.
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
        var inlineMax = Positive(section, "InlineMaxBytes");
        var max = Positive(section, "MaxBodyBytes");
        return o =>
        {
            if (inlineMax is { } i) o.InlineMaxBytes = (int)Math.Min(i, int.MaxValue);
            if (max is { } m) o.MaxBodyBytes = m;
        };
    }

    private static long? Positive(IConfigurationSection section, string key)
    {
        var raw = section[key];
        if (string.IsNullOrWhiteSpace(raw)) return null;
        if (!long.TryParse(raw, out var value) || value < 1) throw new InvalidOperationException($"Scheduling:BodyStore:{key} must be a positive number of bytes, not '{raw}'.");
        return value;
    }
}
