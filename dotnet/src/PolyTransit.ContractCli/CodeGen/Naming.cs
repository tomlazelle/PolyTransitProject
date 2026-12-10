using System.Text;
using System.Text.RegularExpressions;

namespace PolyTransit.ContractCli.CodeGen;

/// <summary>Deterministic identifier conversion. The wire name is always kept separately; these only choose source identifiers.</summary>
public static partial class Naming
{
    [GeneratedRegex("[^A-Za-z0-9]+")] private static partial Regex NonAlnum();
    [GeneratedRegex("(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")] private static partial Regex WordBoundary();

    /// <summary><c>order-placed</c> and <c>orderPlaced</c> become <c>OrderPlaced</c>; only the first letter of each part is raised.</summary>
    public static string Pascal(string s)
    {
        var sb = new StringBuilder();
        foreach (var part in NonAlnum().Split(s).Where(p => p.Length > 0))
            sb.Append(char.ToUpperInvariant(part[0])).Append(part, 1, part.Length - 1);
        return sb.ToString();
    }

    /// <summary><c>orderId</c> and <c>order-id</c> become <c>order_id</c>.</summary>
    public static string Snake(string s) =>
        string.Join('_', NonAlnum().Split(s).Where(p => p.Length > 0).SelectMany(p => WordBoundary().Split(p)).Select(w => w.ToLowerInvariant()));

    public static string Kebab(string s) => Snake(s).Replace('_', '-');

    public static string UpperSnake(string s) => Snake(s).ToUpperInvariant();

    /// <summary>A C#/Python/TypeScript identifier cannot start with a digit.</summary>
    public static string Safe(string id) => id.Length > 0 && char.IsDigit(id[0]) ? "_" + id : id;
}
