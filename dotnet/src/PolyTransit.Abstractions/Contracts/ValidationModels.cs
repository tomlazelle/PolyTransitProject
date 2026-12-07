namespace PolyTransit.Contracts;

public sealed record ValidationError(string Path, string Message);

public sealed record ValidationResult(bool IsValid, IReadOnlyCollection<ValidationError> Errors)
{
    public static ValidationResult Valid { get; } = new(true, Array.Empty<ValidationError>());

    public static ValidationResult Invalid(IReadOnlyCollection<ValidationError> errors) => new(false, errors);
}

/// <summary>Validates a payload against a contract. Isolates the framework from the JSON Schema library.</summary>
public interface IMessageValidator
{
    ValidationResult Validate(ReadOnlyMemory<byte> payload);
}
