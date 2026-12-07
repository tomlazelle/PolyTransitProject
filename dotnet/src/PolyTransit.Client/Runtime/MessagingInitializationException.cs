using System.Text;

namespace PolyTransit.Client.Runtime;

public sealed record InitializationFailure(
    string Reason,
    string? Contract = null,
    string? LocalType = null,
    string? Detail = null);

/// <summary>Messaging could not become ready. Every failure names the contract or dependency involved.</summary>
public sealed class MessagingInitializationException : Exception
{
    public MessagingInitializationException(IReadOnlyList<InitializationFailure> failures, Exception? inner = null)
        : base(BuildMessage(failures), inner) => Failures = failures;

    public IReadOnlyList<InitializationFailure> Failures { get; }

    private static string BuildMessage(IReadOnlyList<InitializationFailure> failures)
    {
        var sb = new StringBuilder("Messaging initialization failed.");
        foreach (var f in failures)
        {
            sb.AppendLine().AppendLine().Append(f.Reason);
            if (f.Contract is not null) sb.AppendLine().AppendLine().AppendLine("Contract:").Append(f.Contract);
            if (f.LocalType is not null) sb.AppendLine().AppendLine().AppendLine("Local message type:").Append(f.LocalType);
            if (f.Detail is not null) sb.AppendLine().AppendLine().AppendLine("Detail:").Append(f.Detail);
        }
        return sb.ToString();
    }
}
