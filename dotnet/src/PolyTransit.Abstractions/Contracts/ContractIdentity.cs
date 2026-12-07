using System.Text.RegularExpressions;

namespace PolyTransit.Contracts;

/// <summary>Language-neutral contract identity: <c>name:version</c>, e.g. <c>orders.order-submitted:1.0</c>.</summary>
public sealed partial record ContractIdentity
{
    public ContractIdentity(string name, string version)
    {
        if (string.IsNullOrWhiteSpace(name))
            throw new ArgumentException("Contract name is required.", nameof(name));
        if (string.IsNullOrWhiteSpace(version))
            throw new ArgumentException("Contract version is required.", nameof(version));
        if (!NamePattern().IsMatch(name))
            throw new ArgumentException(
                $"Contract name '{name}' is invalid. Use lowercase '<domain>.<message-name>' (letters, digits, '-', '.').",
                nameof(name));
        if (!VersionPattern().IsMatch(version))
            throw new ArgumentException(
                $"Contract version '{version}' is invalid. Use dotted numeric form such as '1.0' or '2.3.1'.",
                nameof(version));

        Name = name;
        Version = version;
    }

    public string Name { get; }
    public string Version { get; }

    public override string ToString() => $"{Name}:{Version}";

    public static ContractIdentity Parse(string value)
    {
        if (!TryParse(value, out var identity))
            throw new FormatException($"'{value}' is not a valid contract identity (expected 'name:version').");
        return identity;
    }

    public static bool TryParse(string? value, out ContractIdentity identity)
    {
        identity = null!;
        if (string.IsNullOrWhiteSpace(value)) return false;
        var idx = value.LastIndexOf(':');
        if (idx <= 0 || idx == value.Length - 1) return false;
        try
        {
            identity = new ContractIdentity(value[..idx], value[(idx + 1)..]);
            return true;
        }
        catch (ArgumentException)
        {
            return false;
        }
    }

    // <domain>.<message-name>: at least two dot-separated lowercase segments.
    [GeneratedRegex(@"^[a-z][a-z0-9-]*(\.[a-z][a-z0-9-]*)+$")]
    private static partial Regex NamePattern();

    [GeneratedRegex(@"^\d+(\.\d+)+$")]
    private static partial Regex VersionPattern();
}
