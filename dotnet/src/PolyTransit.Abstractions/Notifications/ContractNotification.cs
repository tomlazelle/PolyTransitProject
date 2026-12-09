using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace PolyTransit.Notifications;

/// <summary>
/// "Contract <c>name:version</c> with this content hash was published." A reference only: it never carries schema bytes, so a
/// receiver must fetch the authoritative contract from the registry. Best effort: it may be duplicated, delayed, reordered or
/// lost (docs/contract-notifications.md).
/// </summary>
public sealed record ContractPublished(string EventId, string Name, string Version, string Hash, DateTimeOffset PublishedAt)
{
    public const string Type = "contract.published";
    /// <summary>The control exchange every registry publishes to and every running instance listens on.</summary>
    public const string ExchangeName = "polytransit.contracts";
}

public enum NotificationParseResult { Event, Ignored, Invalid }

public static partial class ContractNotification
{
    // RFC 3339 date-time: an explicit offset (Z or +hh:mm) is required, so the instant never depends on the reader's time zone.
    [GeneratedRegex(@"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?([Zz]|[+-]\d\d:\d\d)$")]
    private static partial Regex Rfc3339Pattern();

    [GeneratedRegex("^sha256:[0-9a-f]{64}$")]
    private static partial Regex HashPattern();

    /// <summary>Parses a notification body. Unknown extra fields are ignored; an unknown <c>type</c> is <see cref="NotificationParseResult.Ignored"/>.</summary>
    public static NotificationParseResult TryParse(ReadOnlySpan<byte> body, out ContractPublished? notification, out string? error)
    {
        notification = null;
        JsonDocument doc;
        try { doc = JsonDocument.Parse(body.ToArray()); }
        catch (JsonException ex) { error = $"The body is not valid JSON: {ex.Message}"; return NotificationParseResult.Invalid; }

        using (doc)
        {
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) { error = "The body must be a JSON object."; return NotificationParseResult.Invalid; }

            string? Str(string name) => root.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

            var type = Str("type");
            if (type is null) { error = "type is required."; return NotificationParseResult.Invalid; }
            if (type != ContractPublished.Type) { error = null; return NotificationParseResult.Ignored; }

            var eventId = Str("eventId");
            if (eventId is null || !Guid.TryParse(eventId, out _)) { error = "eventId must be a UUID string."; return NotificationParseResult.Invalid; }
            var name = Str("name");
            var version = Str("version");
            try { _ = new PolyTransit.Contracts.ContractIdentity(name ?? "", "1.0"); }
            catch (ArgumentException) { error = "name must be a valid contract name."; return NotificationParseResult.Invalid; }
            try { _ = new PolyTransit.Contracts.ContractIdentity("a.b", version ?? ""); }
            catch (ArgumentException) { error = "version must be dotted numeric, such as 1.0."; return NotificationParseResult.Invalid; }
            var hash = Str("hash");
            if (hash is null || !HashPattern().IsMatch(hash)) { error = "hash must be sha256: followed by 64 lowercase hex digits."; return NotificationParseResult.Invalid; }
            if (Str("publishedAt") is not { } stamp || !Rfc3339Pattern().IsMatch(stamp)
                || !DateTimeOffset.TryParse(stamp, CultureInfo.InvariantCulture, DateTimeStyles.None, out var at))
            { error = "publishedAt must be an RFC 3339 date-time."; return NotificationParseResult.Invalid; }

            error = null;
            notification = new ContractPublished(eventId, name!, version!, hash, at);
            return NotificationParseResult.Event;
        }
    }

    public static byte[] Serialize(ContractPublished e) => JsonSerializer.SerializeToUtf8Bytes(new
    {
        eventId = e.EventId, type = ContractPublished.Type, name = e.Name, version = e.Version, hash = e.Hash,
        publishedAt = e.PublishedAt.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture),
    });
}

/// <summary>Remembers the most recent distinct event ids so a duplicate is not handled twice. Thread-safe.</summary>
public sealed class NotificationDeduper(int capacity = 1024)
{
    private readonly object _lock = new();
    private readonly HashSet<string> _seen = [];
    private readonly Queue<string> _order = new();

    /// <summary>True the first time an id is seen (within the window); a repeat does not refresh its position.</summary>
    public bool TryAdd(string eventId)
    {
        lock (_lock)
        {
            if (!_seen.Add(eventId)) return false;
            _order.Enqueue(eventId);
            while (_order.Count > capacity) _seen.Remove(_order.Dequeue());
            return true;
        }
    }
}
