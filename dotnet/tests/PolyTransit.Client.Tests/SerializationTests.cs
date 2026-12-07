using System.Text;
using System.Text.Json;
using PolyTransit.Client.Serialization;
using PolyTransit.Messages;

namespace PolyTransit.Client.Tests;

public class SerializationTests
{
    private readonly SystemTextJsonMessageSerializer _sut = new();
    private static string Json(ReadOnlyMemory<byte> b) => Encoding.UTF8.GetString(b.Span);

    [Fact]
    public void Payload_uses_camelCase_canonical_wire_forms()
    {
        var id = Guid.Parse("f779d3b7-7792-4e25-b93f-90eac0658ef4");
        var json = Json(_sut.Serialize(new OrderSubmitted(id, 125.50m,
            new DateTimeOffset(2026, 10, 2, 20, 30, 0, TimeSpan.Zero))));
        Assert.Equal(
            """{"orderId":"f779d3b7-7792-4e25-b93f-90eac0658ef4","total":125.50,"submittedAt":"2026-10-02T20:30:00Z"}""",
            json);
    }

    [Fact]
    public void Non_utc_offsets_are_preserved_and_fractions_trimmed()
    {
        var v = new DateTimeOffset(2026, 10, 2, 20, 30, 0, 500, TimeSpan.FromHours(2));
        var json = Json(_sut.Serialize(new OrderSubmitted(Guid.Empty, 1m, v)));
        Assert.Equal("""{"orderId":"00000000-0000-0000-0000-000000000000","total":1,"submittedAt":"2026-10-02T20:30:00.5+02:00"}""", json);
        Assert.Equal(v, _sut.Deserialize<OrderSubmitted>(Encoding.UTF8.GetBytes(json)).SubmittedAt);
    }

    [Fact]
    public void Roundtrip_preserves_values()
    {
        var m = new OrderSubmitted(Guid.NewGuid(), 125.50m, DateTimeOffset.UtcNow);
        Assert.Equal(m, _sut.Deserialize<OrderSubmitted>(_sut.Serialize(m)));
    }

    [Fact]
    public void Enums_are_camelCase_strings_and_nulls_are_written()
    {
        Assert.Equal("""{"status":"pendingReview","note":null}""",
            Json(_sut.Serialize(new WithEnum(Status.PendingReview, null))));
    }

    [Fact]
    public void No_dotnet_metadata_is_emitted()
    {
        var json = Json(_sut.Serialize(new OrderSubmitted(Guid.NewGuid(), 1m, DateTimeOffset.UtcNow)));
        Assert.DoesNotContain("$type", json);
        Assert.DoesNotContain("Sample", json);
    }

    [Fact]
    public void Unknown_members_are_rejected_on_deserialize() =>
        Assert.Throws<JsonException>(() => _sut.Deserialize<WithEnum>(
            Encoding.UTF8.GetBytes("""{"status":"done","note":null,"extra":1}""")));

    [Fact]
    public void Envelope_serializes_to_language_neutral_shape()
    {
        using var payload = JsonDocument.Parse("""{"orderId":"x"}""");
        var env = new MessageEnvelope
        {
            MessageId = Guid.Parse("a55d10e8-c722-41e8-970a-4e693640ce3d"),
            MessageType = "orders.order-submitted",
            ContractVersion = "1.0",
            Timestamp = new DateTimeOffset(2026, 10, 2, 20, 30, 0, TimeSpan.Zero),
            Source = "sample-producer",
            Payload = payload.RootElement.Clone(),
        };
        using var doc = JsonDocument.Parse(_sut.Serialize(env));
        var names = doc.RootElement.EnumerateObject().Select(p => p.Name).ToArray();
        Assert.Equal(
            ["messageId", "messageType", "contractVersion", "timestamp", "correlationId", "causationId", "source", "payload"],
            names);
        Assert.Equal(JsonValueKind.Null, doc.RootElement.GetProperty("correlationId").ValueKind);
    }
}

public class EnumerationTests
{
    private readonly SystemTextJsonMessageSerializer _sut = new();

    [Fact]
    public void Enumeration_roundtrips_as_display_name()
    {
        var bytes = _sut.Serialize(new WithPriority(Priority.High));
        Assert.Equal("""{"priority":"high"}""", Encoding.UTF8.GetString(bytes.Span));
        Assert.Same(Priority.High, _sut.Deserialize<WithPriority>(bytes).Priority);
    }

    [Fact]
    public void Unknown_display_name_fails() =>
        Assert.Throws<JsonException>(() =>
            _sut.Deserialize<WithPriority>(Encoding.UTF8.GetBytes("""{"priority":"urgent"}""")));

    [Fact]
    public void Lookup_helpers_work()
    {
        Assert.Equal(Priority.Low, PolyTransit.Messages.Enumeration.FromValue<Priority>(1));
        Assert.Equal(Priority.High, PolyTransit.Messages.Enumeration.FromDisplayName<Priority>("high"));
        Assert.Equal(1, PolyTransit.Messages.Enumeration.AbsoluteDifference(Priority.Low, Priority.High));
    }
}
