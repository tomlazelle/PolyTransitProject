using System.Text;
using System.Text.Json;
using PolyTransit.Client.Serialization;
using PolyTransit.Contracts;

namespace PolyTransit.Client.Tests;

/// <summary>
/// PT-404: the generated C# models (conformance/codegen/golden/csharp, compiled into this project) must reproduce the shared
/// payloads through the SDK's own serializer: same names, same optionality, same enum values, nothing added or dropped.
/// </summary>
public class CodeGenRoundTripTests
{
    private static readonly SystemTextJsonMessageSerializer Serializer = new();

    private static string Dir()
    {
        var dir = AppContext.BaseDirectory;
        while (dir is not null && !Directory.Exists(Path.Combine(dir, "conformance", "codegen"))) dir = Path.GetDirectoryName(dir);
        return Path.Combine(dir!, "conformance", "codegen", "roundtrip");
    }

    public static IEnumerable<object[]> Fixtures() => Directory.GetFiles(Dir(), "*.json").Order().Select(f => new object[] { Path.GetFileName(f) });

    private static Type TypeNamed(string name) =>
        typeof(CodeGenRoundTripTests).Assembly.GetType($"PolyTransit.Conformance.Generated.{name}") ?? throw new InvalidOperationException($"Generated type {name} not found.");

    private static bool Same(JsonElement a, JsonElement b)
    {
        if (a.ValueKind != b.ValueKind) return false;
        switch (a.ValueKind)
        {
            case JsonValueKind.Object:
                var pa = a.EnumerateObject().OrderBy(p => p.Name, StringComparer.Ordinal).ToList();
                var pb = b.EnumerateObject().OrderBy(p => p.Name, StringComparer.Ordinal).ToList();
                return pa.Count == pb.Count && pa.Zip(pb).All(t => t.First.Name == t.Second.Name && Same(t.First.Value, t.Second.Value));
            case JsonValueKind.Array:
                var xa = a.EnumerateArray().ToList(); var xb = b.EnumerateArray().ToList();
                return xa.Count == xb.Count && xa.Zip(xb).All(t => Same(t.First, t.Second));
            case JsonValueKind.Number: return a.GetDecimal() == b.GetDecimal();
            case JsonValueKind.String: return a.GetString() == b.GetString();
            default: return true;
        }
    }

    [Theory]
    [MemberData(nameof(Fixtures))]
    public void Payloads_survive_the_generated_model_unchanged(string file)
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Dir(), file)));
        var type = TypeNamed(doc.RootElement.GetProperty("type").GetString()!);
        foreach (var payload in doc.RootElement.GetProperty("payloads").EnumerateArray())
        {
            var bytes = Encoding.UTF8.GetBytes(payload.GetRawText());
            var model = typeof(SystemTextJsonMessageSerializer).GetMethod(nameof(SystemTextJsonMessageSerializer.Deserialize))!
                .MakeGenericMethod(type).Invoke(Serializer, [new ReadOnlyMemory<byte>(bytes)])!;
            var written = (ReadOnlyMemory<byte>)typeof(SystemTextJsonMessageSerializer).GetMethod(nameof(SystemTextJsonMessageSerializer.Serialize))!
                .MakeGenericMethod(type).Invoke(Serializer, [model])!;
            using var back = JsonDocument.Parse(written);
            Assert.True(Same(payload, back.RootElement), $"{file}: wrote {Encoding.UTF8.GetString(written.Span)} for {payload.GetRawText()}");
        }
    }

    [Fact]
    public void Properties_the_schema_does_not_forbid_are_skipped_not_rejected()
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Dir(), "open-object.json")));
        foreach (var payload in doc.RootElement.GetProperty("ignoresExtra").EnumerateArray())
            Assert.NotNull(Serializer.Deserialize<PolyTransit.Conformance.Generated.OpenObject>(Encoding.UTF8.GetBytes(payload.GetRawText())));
    }

    [Fact]
    public void Properties_the_schema_forbids_are_still_rejected()
    {
        var json = """{"id":"6f1c2b0e-3b0a-4d57-9d51-0f3a1c2b3d4e","unknown":1}""";
        Assert.Throws<JsonException>(() => Serializer.Deserialize<PolyTransit.Conformance.Generated.MultiVersionV1_0>(Encoding.UTF8.GetBytes(json)));
    }

    [Fact]
    public void A_required_property_that_is_absent_is_rejected_even_when_its_default_would_be_valid()
    {
        var json = """{"id":"6f1c2b0e-3b0a-4d57-9d51-0f3a1c2b3d4e","name":"n","bigCount":0,"amount":0,"active":true,"status":"done","createdAt":"2026-03-04T05:06:07Z","deletedAt":null,"tags":[],"lines":[]}""";
        Assert.Throws<JsonException>(() => Serializer.Deserialize<PolyTransit.Conformance.Generated.AllConstructs>(Encoding.UTF8.GetBytes(json)));   // no "count"
        var nullable = json.Replace("\"deletedAt\":null,", "").Replace("\"bigCount\"", "\"count\":0,\"bigCount\"");
        Assert.Throws<JsonException>(() => Serializer.Deserialize<PolyTransit.Conformance.Generated.AllConstructs>(Encoding.UTF8.GetBytes(nullable))); // no "deletedAt"
    }

    [Fact]
    public void An_unlisted_enum_value_does_not_deserialize()
    {
        var json = """{"id":"6f1c2b0e-3b0a-4d57-9d51-0f3a1c2b3d4e","name":"n","count":0,"bigCount":0,"amount":0,"active":true,"status":"cancelled","createdAt":"2026-03-04T05:06:07Z","deletedAt":null,"tags":[],"lines":[]}""";
        Assert.Throws<JsonException>(() => Serializer.Deserialize<PolyTransit.Conformance.Generated.AllConstructs>(Encoding.UTF8.GetBytes(json)));
    }

    [Fact]
    public void The_contract_identity_comes_from_the_schema()
    {
        var a = (MessageContractAttribute)Attribute.GetCustomAttribute(typeof(PolyTransit.Conformance.Generated.MultiVersionV2_0), typeof(MessageContractAttribute))!;
        Assert.Equal(("codegen.multi-version", "2.0"), (a.Name, a.Version));
    }
}
