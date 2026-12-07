using System.Text.Json;
using System.Text.Json.Serialization;
using PolyTransit.Serialization;

namespace PolyTransit.Client.Serialization;

/// <summary>
/// Framework-controlled System.Text.Json settings (wire rules, protocol v1):
/// UTF-8, camelCase properties, ISO-8601 dates (UTC as "Z"), GUIDs as canonical strings, decimals as JSON numbers,
/// CLR enums as camelCase strings, Enumeration classes as their DisplayName, nulls always written (never omitted), no $type or other .NET metadata.
/// </summary>
public sealed class SystemTextJsonMessageSerializer : IMessageSerializer
{
    public static JsonSerializerOptions Options { get; } = CreateOptions();

    public ReadOnlyMemory<byte> Serialize<T>(T value) =>
        JsonSerializer.SerializeToUtf8Bytes(value, Options);

    public T Deserialize<T>(ReadOnlyMemory<byte> data) =>
        JsonSerializer.Deserialize<T>(data.Span, Options)
        ?? throw new JsonException($"Payload deserialized to null for {typeof(T).Name}.");

    private static JsonSerializerOptions CreateOptions()
    {
        var options = new JsonSerializerOptions(JsonSerializerDefaults.Web)
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            DefaultIgnoreCondition = JsonIgnoreCondition.Never,
            UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
            WriteIndented = false,
            // Wire bodies are never embedded in HTML; avoid gratuitous \uXXXX escapes (e.g. "+") for cleaner cross-language output.
            Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        };
        options.Converters.Add(new JsonStringEnumConverter(JsonNamingPolicy.CamelCase));
        options.Converters.Add(new EnumerationJsonConverterFactory());
        options.Converters.Add(new DateTimeOffsetJsonConverter());
        options.TypeInfoResolver = new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver();
        options.MakeReadOnly();
        return options;
    }
}
