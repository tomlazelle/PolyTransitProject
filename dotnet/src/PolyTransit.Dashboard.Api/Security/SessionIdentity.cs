using System.Security.Claims;

namespace PolyTransit.Dashboard.Api.Security;

/// <summary>The principal the dashboard works with: who (subject, name) and which dashboard roles. Nothing else from the identity provider is kept.</summary>
public static class SessionIdentity
{
    public const string Subject = "sub";
    public const string Name = "name";

    public static ClaimsPrincipal Create(string subject, string? name, IEnumerable<string> roles)
    {
        // NameIdentifier is what the CSRF token is bound to: it must not change when roles do.
        var claims = new List<Claim> { new(Subject, subject), new(ClaimTypes.NameIdentifier, subject) };
        if (!string.IsNullOrWhiteSpace(name)) claims.Add(new Claim(Name, name));
        claims.AddRange(roles.Select(r => new Claim(ClaimTypes.Role, r)));
        return new ClaimsPrincipal(new ClaimsIdentity(claims, "dashboard", Name, ClaimTypes.Role));
    }

    /// <summary>The values of a role claim, one per entry: a provider may send one space-delimited string instead of a list.</summary>
    public static IReadOnlyList<string> SplitClaimValues(IEnumerable<string> values) =>
        [.. values.SelectMany(v => v.Split(' ', StringSplitOptions.RemoveEmptyEntries)).Distinct(StringComparer.Ordinal)];

    public static string? SubjectOf(ClaimsPrincipal user) => user.FindFirstValue(Subject);

    public static IReadOnlyList<string> RolesOf(ClaimsPrincipal user) => [.. user.FindAll(ClaimTypes.Role).Select(c => c.Value).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal)];
}
