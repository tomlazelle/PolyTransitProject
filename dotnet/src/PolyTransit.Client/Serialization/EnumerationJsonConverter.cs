using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization;
using PolyTransit.Messages;

namespace PolyTransit.Client.Serialization;

/// <summary>
/// Wire form of an <see cref="Enumeration"/> is its DisplayName string (language-neutral, schema-friendly "enum").
/// Unknown names fail deserialization. Enumeration types need a public parameterless constructor.
/// </summary>
public sealed class EnumerationJsonConverterFactory : JsonConverterFactory
{
    public override bool CanConvert(Type typeToConvert) =>
        typeof(Enumeration).IsAssignableFrom(typeToConvert) && !typeToConvert.IsAbstract;

    public override JsonConverter CreateConverter(Type typeToConvert, JsonSerializerOptions options) =>
        (JsonConverter)Activator.CreateInstance(typeof(EnumerationJsonConverter<>).MakeGenericType(typeToConvert))!;
}

internal sealed class EnumerationJsonConverter<T> : JsonConverter<T> where T : Enumeration
{
    private static readonly ConcurrentDictionary<string, T> ByName = new(
        Enumeration.GetAll(typeof(T)).Cast<T>().ToDictionary(e => e.DisplayName));

    public override T? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType != JsonTokenType.String)
            throw new JsonException($"Expected a string for {typeof(T).Name}.");
        var name = reader.GetString()!;
        return ByName.TryGetValue(name, out var value)
            ? value
            : throw new JsonException($"'{name}' is not a valid {typeof(T).Name}.");
    }

    public override void Write(Utf8JsonWriter writer, T value, JsonSerializerOptions options) =>
        writer.WriteStringValue(value.DisplayName);
}
