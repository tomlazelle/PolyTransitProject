namespace PolyTransit.Contracts;

public sealed class ContractValidationException : Exception
{
    public ContractValidationException(
        ContractIdentity contract,
        string? messageType,
        IReadOnlyCollection<ValidationError> errors)
        : base(BuildMessage(contract, messageType, errors))
    {
        Contract = contract;
        MessageType = messageType;
        Errors = errors;
    }

    public ContractIdentity Contract { get; }

    /// <summary>Local (SDK-side) type name, for diagnostics only; never on the wire.</summary>
    public string? MessageType { get; }

    public IReadOnlyCollection<ValidationError> Errors { get; }

    private static string BuildMessage(
        ContractIdentity contract, string? messageType, IReadOnlyCollection<ValidationError> errors)
    {
        var lines = new List<string>
        {
            "Message failed contract validation.",
            "",
            "Contract:",
            contract.ToString(),
        };
        if (messageType is not null)
        {
            lines.Add("");
            lines.Add("Local message type:");
            lines.Add(messageType);
        }
        lines.Add("");
        lines.Add("Errors:");
        lines.AddRange(errors.Select(e => $"{e.Path} - {e.Message}"));
        return string.Join(Environment.NewLine, lines);
    }
}
