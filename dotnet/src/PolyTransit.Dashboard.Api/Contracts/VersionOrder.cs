namespace PolyTransit.Dashboard.Api.Contracts;

/// <summary>Orders dotted version numbers by their numbers, as the registry does ("1.10" after "1.9").</summary>
internal sealed class VersionOrder : IComparer<string>
{
    public static readonly VersionOrder Instance = new();

    public int Compare(string? x, string? y)
    {
        var (a, b) = (Parts(x), Parts(y));
        for (var i = 0; i < Math.Max(a.Length, b.Length); i++)
        {
            var c = (i < a.Length ? a[i] : System.Numerics.BigInteger.Zero).CompareTo(i < b.Length ? b[i] : System.Numerics.BigInteger.Zero);
            if (c != 0) return c;
        }
        return string.CompareOrdinal(x, y);
    }

    // Any number of digits (BigInteger), read the same way on every machine.
    private static System.Numerics.BigInteger[] Parts(string? v) =>
        (v ?? "").Split('.').Select(p => System.Numerics.BigInteger.TryParse(p, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var n) ? n : System.Numerics.BigInteger.Zero).ToArray();
}
