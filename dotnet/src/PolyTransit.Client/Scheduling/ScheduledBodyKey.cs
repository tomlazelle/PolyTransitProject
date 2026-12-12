using System.Text;
using PolyTransit.Scheduling;

namespace PolyTransit.Client.Scheduling;

/// <summary>
/// The key a body is stored under: the schedule's owner (base64url, empty for none) and its id, so the cleanup sweeper can ask the provider about a
/// schedule, which is owner-scoped, knowing only the key.
/// </summary>
public static class ScheduledBodyKey
{
    private const int MaxSweepableOwnerBytes = 48;

    /// <summary>
    /// Lower-case hex of the owner (so it survives case-insensitive volumes and short filenames), a dot, then the id. An owner over 48 bytes is replaced by a
    /// hash (<c>x</c> + 16 hex): the key stays unique and short, but the sweeper cannot recover the owner, so such bodies are removed on cancel only.
    /// </summary>
    public static string Create(string? owner, ScheduleId id)
    {
        var bytes = Encoding.UTF8.GetBytes(owner ?? "");
        var prefix = bytes.Length <= MaxSweepableOwnerBytes
            ? Convert.ToHexString(bytes).ToLowerInvariant()
            : "x" + Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(bytes))[..16].ToLowerInvariant();
        return prefix + "." + id.Value;
    }

    public static bool TryParse(string key, out string? owner, out ScheduleId id)
    {
        owner = null; id = default;
        var dot = key.IndexOf('.');
        if (dot < 0 || dot % 2 != 0 || dot > MaxSweepableOwnerBytes * 2 || !ScheduleId.IsValid(key[(dot + 1)..])) return false;
        var hex = key[..dot];
        if (hex.Any(c => c is not ((>= '0' and <= '9') or (>= 'a' and <= 'f')))) return false;
        try
        {
            var text = new UTF8Encoding(false, throwOnInvalidBytes: true).GetString(Convert.FromHexString(hex));
            owner = text.Length == 0 ? null : text;
        }
        catch (Exception ex) when (ex is FormatException or ArgumentException) { return false; }
        id = new ScheduleId(key[(dot + 1)..]);
        return true;
    }
}
