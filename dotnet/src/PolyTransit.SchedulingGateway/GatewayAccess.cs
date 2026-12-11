using System.Security.Claims;

namespace PolyTransit.SchedulingGateway;

public enum ScheduleAction { Create, Read, Cancel, Reschedule }

public enum AccessDecision { Allowed, Forbidden, NoOwner }

/// <summary>
/// Scope, namespace and owner rules (docs/adr/012-scheduling-gateway.md). Scopes come from the <c>scope</c> claim (space separated; <c>scp</c> also read):
/// <c>schedules:create</c>, <c>schedules:read</c>, <c>schedules:cancel</c>, <c>schedules:reschedule</c>, or <c>schedules:manage</c> for all four. The
/// <c>namespaces</c> claim lists the contract namespaces (the part of a contract name before the first dot) the caller may schedule, read and manage;
/// <c>*</c> means all. The <b>owner</b> of a schedule is the <c>tenant</c> claim, or the <c>sub</c> claim without one: a caller sees and changes only its
/// own schedules, whatever its scopes.
/// </summary>
public sealed class GatewayAccess(GatewayAuthOptions auth)
{
    public const string Manage = "schedules:manage";
    public const string AnyNamespace = "*";

    public bool Enabled => auth.Mode == AuthMode.Jwt;

    public static string ScopeOf(ScheduleAction action) => action switch
    {
        ScheduleAction.Create => "schedules:create",
        ScheduleAction.Read => "schedules:read",
        ScheduleAction.Cancel => "schedules:cancel",
        _ => "schedules:reschedule",
    };

    public static string NamespaceOf(string contractName)
    {
        var dot = contractName.IndexOf('.');
        return dot > 0 ? contractName[..dot] : contractName;
    }

    public AccessDecision Check(ClaimsPrincipal user, ScheduleAction action, string? contractName)
    {
        if (!Enabled) return AccessDecision.Allowed;
        var scopes = Values(user, "scope", "scp");
        if (!scopes.Contains(Manage) && !scopes.Contains(ScopeOf(action))) return AccessDecision.Forbidden;
        if (OwnerOf(user) is null) return AccessDecision.NoOwner;
        if (contractName is null) return AccessDecision.Allowed;
        var namespaces = Values(user, "namespaces");
        return namespaces.Contains(AnyNamespace) || namespaces.Contains(NamespaceOf(contractName)) ? AccessDecision.Allowed : AccessDecision.Forbidden;
    }

    /// <summary>The owner string every provider call carries. Disabled mode (development) uses a fixed owner.</summary>
    public string? OwnerOf(ClaimsPrincipal user)
    {
        if (!Enabled) return "development";
        // Prefixed so a tenant name and a subject id can never be the same owner.
        if (user.FindFirstValue("tenant") is { } tenant && !string.IsNullOrWhiteSpace(tenant)) return "tenant:" + tenant;
        return user.FindFirstValue("sub") is { } sub && !string.IsNullOrWhiteSpace(sub) ? "sub:" + sub : null;
    }

    private static HashSet<string> Values(ClaimsPrincipal user, params string[] types) =>
        user.Claims.Where(c => types.Contains(c.Type)).SelectMany(c => c.Value.Split(' ', StringSplitOptions.RemoveEmptyEntries)).ToHashSet(StringComparer.Ordinal);
}
