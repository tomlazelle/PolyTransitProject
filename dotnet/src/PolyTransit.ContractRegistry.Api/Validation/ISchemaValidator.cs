using System.Text.Json;

namespace PolyTransit.ContractRegistry.Api.Validation;

/// <summary>Checks that a document is itself a valid JSON Schema. Isolates the JSON Schema library.</summary>
public interface ISchemaValidator
{
    IReadOnlyCollection<string> Validate(JsonElement schema);
}
