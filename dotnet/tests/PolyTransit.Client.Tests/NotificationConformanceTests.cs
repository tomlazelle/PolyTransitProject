using System.Text;
using System.Text.Json;
using PolyTransit.Notifications;

namespace PolyTransit.Client.Tests;

/// <summary>Runs /conformance/notifications: parsing and deduplication rules every SDK must share.</summary>
public class NotificationConformanceTests
{
    private static string Dir()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
            if (Directory.Exists(Path.Combine(dir.FullName, "conformance", "notifications")))
                return Path.Combine(dir.FullName, "conformance", "notifications");
        throw new DirectoryNotFoundException("conformance/notifications not found");
    }

    private static IEnumerable<object[]> Cases(string file)
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Dir(), file)));
        foreach (var c in doc.RootElement.GetProperty("cases").EnumerateArray())
            yield return [c.GetProperty("name").GetString()!, c.GetRawText()];
    }

    public static IEnumerable<object[]> ParseCases() => Cases("parse.json");
    public static IEnumerable<object[]> SequenceCases() => Cases("sequence.json");

    [Theory]
    [MemberData(nameof(ParseCases))]
    public void Parse(string name, string json)
    {
        _ = name;
        using var doc = JsonDocument.Parse(json);
        var c = doc.RootElement;
        var bytes = c.TryGetProperty("bodyText", out var t) ? Encoding.UTF8.GetBytes(t.GetString()!) : Encoding.UTF8.GetBytes(c.GetProperty("body").GetRawText());

        var result = ContractNotification.TryParse(bytes, out var e, out var error);

        var expect = c.GetProperty("expect");
        Assert.Equal(expect.GetProperty("result").GetString(), result.ToString().ToLowerInvariant());
        if (expect.TryGetProperty("event", out var ev))
        {
            Assert.NotNull(e);
            Assert.Equal(ev.GetProperty("eventId").GetString(), e!.EventId);
            Assert.Equal(ev.GetProperty("name").GetString(), e.Name);
            Assert.Equal(ev.GetProperty("version").GetString(), e.Version);
            Assert.Equal(ev.GetProperty("hash").GetString(), e.Hash);
        }
        if (expect.TryGetProperty("reasonContains", out var reason))
            Assert.Contains(reason.GetString()!, error, StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [MemberData(nameof(SequenceCases))]
    public void Sequence(string name, string json)
    {
        _ = name;
        using var doc = JsonDocument.Parse(json);
        var c = doc.RootElement;
        var deduper = new NotificationDeduper(c.GetProperty("capacity").GetInt32());
        var delivered = c.GetProperty("deliveries").EnumerateArray()
            .Select(d => d.GetProperty("eventId").GetString()!).Where(deduper.TryAdd).ToArray();
        Assert.Equal(c.GetProperty("delivered").EnumerateArray().Select(x => x.GetString()!).ToArray(), delivered);
    }

    [Fact]
    public void Serialize_round_trips_and_carries_no_schema()
    {
        var e = new ContractPublished(Guid.NewGuid().ToString(), "orders.order-submitted", "1.0", "sha256:" + new string('a', 64), DateTimeOffset.UtcNow);
        var bytes = ContractNotification.Serialize(e);
        Assert.Equal(NotificationParseResult.Event, ContractNotification.TryParse(bytes, out var back, out _));
        Assert.Equal(e.EventId, back!.EventId);
        Assert.DoesNotContain("schema", Encoding.UTF8.GetString(bytes));
    }
}
