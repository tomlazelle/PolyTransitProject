namespace PolyTransit.Dashboard.Api.Configuration;

/// <summary>The roles an operator can hold. They are the dashboard's, not the identity provider's: configuration maps provider claim values to them.</summary>
public static class DashboardRoles
{
    public const string Viewer = "viewer";
    public const string PayloadReader = "payload-reader";
    public const string Replayer = "replayer";
    public const string Repairer = "repairer";
    public const string ContractPublisher = "contract-publisher";
    public const string AuditReader = "audit-reader";

    public static readonly IReadOnlyList<string> All = [Viewer, PayloadReader, Replayer, Repairer, ContractPublisher, AuditReader];

    /// <summary>Roles that may list, count and inspect failed messages without a payload. Contract publishing and audit reading do not imply it.</summary>
    public static readonly IReadOnlyList<string> Readers = [Viewer, PayloadReader, Replayer, Repairer];
}

/// <summary>Authorization policy names, one per capability. A role never implies another: a replayer who may also read says so through <see cref="DashboardRoles.Readers"/>.</summary>
public static class DashboardPolicies
{
    public const string Read = "read";
    public const string PayloadReader = DashboardRoles.PayloadReader;
    public const string Replayer = DashboardRoles.Replayer;
    public const string Repairer = DashboardRoles.Repairer;
    public const string ContractPublisher = DashboardRoles.ContractPublisher;
    public const string AuditReader = DashboardRoles.AuditReader;
}
