using System.Net;
using System.Text.Json;
using System.Text.RegularExpressions;
using PolyTransit.Contracts;
using PolyTransit.Dashboard.Api.Audit;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Api.Environments;
using PolyTransit.Dashboard.Api.Security;
using PolyTransit.Dashboard.Audit;

namespace PolyTransit.Dashboard.Api.Contracts;

/// <summary>The body of a preview or a publish. The two are the same shape on purpose: a publish says which preview it confirms (<see cref="ExpectedHash"/>).</summary>
public sealed record PublishRequest(string? Name, string? Version, string? SchemaType, string? SchemaVersion, JsonElement? Schema, string? ExpectedHash);

/// <summary>
/// The contract catalog (US-011): the Contract Registry's contracts, versions, schemas and compatibility results, read through the registry's HTTP API with the dashboard's own credential,
/// and publishing a new immutable version. Reading needs a reader role; publishing needs <c>contract-publisher</c>, which no other role implies.
/// </summary>
public sealed class ContractEndpoints : IDashboardEndpointModule
{
    private static readonly Regex EnvironmentName = new(@"^[a-z0-9][a-z0-9-]{0,62}\z", RegexOptions.Compiled);
    // \z, not $: in .NET a $ also matches before a final newline, which would let "orders\n" through.
    private static readonly Regex NamespacePattern = new(@"^[a-z][a-z0-9-]{0,199}\z", RegexOptions.Compiled);
    private static readonly Regex SchemaKind = new(@"^[a-z0-9][a-z0-9.-]{0,31}\z", RegexOptions.Compiled);
    private static readonly Regex Hash = new(@"^[A-Za-z0-9:+/=_-]{1,128}\z", RegexOptions.Compiled);

    private const string DefaultSchemaType = "json-schema";
    private const string DefaultSchemaVersion = "2020-12";
    private const int MaxContracts = 300;
    private const int MaxSearch = 100;

    public static void AddServices(IServiceCollection services)
    {
        services.AddSingleton<RegistryGateway>();
        // Redirects are never followed: the registry token must not be sent to an address the configuration did not name.
        services.AddHttpClient(RegistryGateway.ClientName, c => c.Timeout = Timeout.InfiniteTimeSpan)   // the gateway applies the configured timeout itself
            .ConfigurePrimaryHttpMessageHandler(() => new SocketsHttpHandler { AllowAutoRedirect = false, UseCookies = false, PooledConnectionLifetime = TimeSpan.FromMinutes(5) });
        services.AddSingleton<IDashboardEndpointModule, ContractEndpoints>();
    }

    public void Map(IEndpointRouteBuilder app)
    {
        const string root = "/api/environments/{environment}/contracts";

        app.MapGet(root, async (string environment, string? q, string? @namespace, HttpContext http, EnvironmentCatalog catalog, RegistryGateway registry) =>
        {
            if (Registry(environment, http, catalog, out var config, out var refusal) is null) return refusal!;
            if (q is { Length: > MaxSearch } || (@namespace is not null && !NamespacePattern.IsMatch(@namespace))) return Problem(400, "The search is not valid.");
            var reply = await registry.ListAsync(config!, http.RequestAborted);
            return reply.IsOk ? Results.Ok(Catalog(reply.Value!, q?.Trim(), @namespace)) : Failure(reply);
        }).RequireAuthorization(DashboardPolicies.Read);

        // The literal "changes" and "preview" segments win over the {version} / {name} parameters, so no contract version or name can shadow them.
        app.MapGet(root + "/{name}/changes", async (string environment, string name, HttpContext http, EnvironmentCatalog catalog, RegistryGateway registry) =>
        {
            if (Registry(environment, http, catalog, out var config, out var refusal) is null) return refusal!;
            if (!ValidName(name)) return Problem(400, "That is not a valid contract name.");
            var reply = await registry.ChangesAsync(config!, name, http.RequestAborted);
            return reply.IsOk ? Results.Ok(new { name, versions = reply.Value }) : Failure(reply);
        }).RequireAuthorization(DashboardPolicies.Read);

        app.MapGet(root + "/{name}/{version}", async (string environment, string name, string version, HttpContext http, EnvironmentCatalog catalog, RegistryGateway registry) =>
        {
            if (Registry(environment, http, catalog, out var config, out var refusal) is null) return refusal!;
            if (!TryIdentity(name, version, out var identity)) return Problem(400, "That is not a valid contract name and version.");
            var detail = await registry.GetAsync(config!, identity!, http.RequestAborted);
            if (!detail.IsOk) return Failure(detail);
            // The example is a convenience: when the registry cannot make one, the contract is still shown.
            var example = await registry.ExampleAsync(config!, identity!, http.RequestAborted);
            return Results.Ok(new { contract = detail.Value, example = example.IsOk ? example.Value : null, exampleAvailable = example.IsOk });
        }).RequireAuthorization(DashboardPolicies.Read);

        // Everything the registry would check, with nothing stored: the operator reads the result, then confirms with the returned hash.
        app.MapPost(root + "/preview", async (string environment, PublishRequest request, HttpContext http, EnvironmentCatalog catalog, RegistryGateway registry) =>
        {
            if (Registry(environment, http, catalog, out var config, out var refusal) is null) return refusal!;
            if (!Candidate(request, requireHash: false, out var candidate, out var errors)) return Invalid(errors);
            var check = await CheckAsync(registry, config!, candidate!, http.RequestAborted);
            if (check.Failure is { } failure) return failure;
            return Results.Ok(new
            {
                name = candidate!.Identity.Name, version = candidate.Identity.Version,
                outcome = check.Dry!.Outcome, hash = check.Dry.Hash,
                compatibility = check.Compatibility,
                comparedWithPrevious = check.Compatibility is not null,
            });
        }).RequireAuthorization(DashboardPolicies.ContractPublisher).RequireAudited(AuditActions.ContractPublish);

        app.MapPost(root, async (string environment, PublishRequest request, HttpContext http, EnvironmentCatalog catalog, RegistryGateway registry, IAuditTrail trail, ILogger<ContractEndpoints> log) =>
        {
            if (Registry(environment, http, catalog, out var config, out var refusal) is not { } entry) return refusal!;
            if (!Candidate(request, requireHash: true, out var candidate, out var errors)) return Invalid(errors);

            // The intent is recorded before the registry is called; if it cannot be, nothing is published (503).
            var action = await trail.BeginAsync(http, AuditActions.ContractPublish, entry.Name, provider: null, destination: candidate!.Identity.ToString(), messageIds: []);
            var (result, detail, answer) = (AuditResults.Failed, "interrupted", (IResult?)null);
            try
            {
                // Re-check at confirmation: the registry's own checks run again, and what is published must be exactly what was previewed.
                var check = await CheckAsync(registry, config!, candidate, http.RequestAborted);
                if (check.Refusal is { } refused) (result, detail, answer) = (ResultOf(refused), CodeOf(refused), check.Failure);
                else if (check.Dry!.Hash != request.ExpectedHash)
                    (result, detail, answer) = (AuditResults.Rejected, "preview-changed", Problem(409, "The schema is not the one that was previewed. Preview it again.", "preview-changed"));
                else
                {
                    // Once started, the write is not cancelled by the browser going away: its outcome would be unknown.
                    var published = await registry.PublishAsync(config!, candidate, CancellationToken.None);
                    if (published.IsOk)
                        (result, detail, answer) = (AuditResults.Accepted, (published.Value!.Created ? "created " : "already-registered ") + published.Value.Hash,
                            Results.Json(new { name = candidate.Identity.Name, version = candidate.Identity.Version, hash = published.Value.Hash, created = published.Value.Created }, statusCode: published.Value.Created ? 201 : 200));
                    else (result, detail, answer) = (ResultOf(published.Outcome), CodeOf(published.Outcome), Failure(published));
                }
            }
            finally
            {
                try { await action.CompleteAsync(new AuditCompletion(result, Detail: detail), CancellationToken.None); }
                catch (AuditUnavailableException) { log.LogError("The outcome of a contract publish could not be audited."); }   // the action already ran: its answer still goes back
            }
            return answer!;
        }).RequireAuthorization(DashboardPolicies.ContractPublisher).RequireAudited(AuditActions.ContractPublish);
    }

    /// <summary>What a preview and a publish both establish: the registry's own checks (a dry run), and the compatibility with the version before. Anything that cannot be checked stops the publish.</summary>
    private sealed record Checked(DryRunResult? Dry, RegistryCompatibility? Compatibility, RegistryOutcome? Refusal, IResult? Failure);

    private static async Task<Checked> CheckAsync(RegistryGateway registry, DashboardRegistryConfig config, ContractCandidate candidate, CancellationToken ct)
    {
        var dry = await registry.DryRunAsync(config, candidate, ct);
        if (!dry.IsOk) return new Checked(null, null, dry.Outcome, Failure(dry));
        // Identical to what is already published: nothing will be written, so there is nothing to be compatible with (it was judged when it went in).
        if (dry.Value!.Outcome == "alreadyRegistered") return new Checked(dry.Value, null, null, null);

        // Compared with the highest version below this one, as the registry does when it enforces a mode. Looked up here so a registry set to "none" is still checked: the operator is told before they confirm.
        var versions = await registry.ChangesAsync(config, candidate.Identity.Name, ct);
        if (!versions.IsOk && versions.Outcome != RegistryOutcome.NotFound) return new Checked(null, null, versions.Outcome, Failure(versions));
        var earlier = (versions.Value ?? []).Select(v => v.Version).Where(v => VersionOrder.Instance.Compare(v, candidate.Identity.Version) < 0).OrderBy(v => v, VersionOrder.Instance).LastOrDefault();
        if (earlier is null) return new Checked(dry.Value, null, null, null);   // a first version has nothing to be compatible with

        var compared = await registry.CompareAsync(config, candidate, earlier, ct);
        if (!compared.IsOk) return new Checked(null, null, compared.Outcome, Failure(compared));
        if (compared.Value!.Verdict == "incompatible")
            return new Checked(null, compared.Value, RegistryOutcome.Incompatible, Failure(new RegistryReply<object>(RegistryOutcome.Incompatible, null, [$"{candidate.Identity} is not compatible with {candidate.Identity.Name}:{earlier}."], compared.Value)));
        return new Checked(dry.Value, compared.Value, null, null);
    }

    // ---- request checks ---------------------------------------------------------------------------------------------------------------------

    /// <summary>The configured environment this user may see, and its registry. Anything else is a refusal, which looks the same for an unknown environment and one the user may not see.</summary>
    private static EnvironmentEntry? Registry(string environment, HttpContext http, EnvironmentCatalog catalog, out DashboardRegistryConfig? config, out IResult? refusal)
    {
        var entry = EnvironmentName.IsMatch(environment) ? catalog.Find(environment, SessionIdentity.RolesOf(http.User)) : null;
        config = entry?.Registry;
        refusal = entry is null ? Results.NotFound() : config is null ? Problem(404, "No contract registry is configured for this environment.", "registry-not-configured") : null;
        return refusal is null ? entry : null;
    }

    private static bool ValidName(string name) => name.Length <= 200 && PlainAscii(name) && ContractIdentity.TryParse(name + ":1.0", out _);

    internal static bool TryIdentity(string name, string version, out ContractIdentity? identity)
    {
        identity = null;
        // The identity rules end their patterns with $ and use \d, which let a trailing newline and non-ASCII digits through; neither belongs in a path, an audit record or a registry body.
        return name.Length <= 200 && version.Length <= 50 && PlainAscii(name) && PlainAscii(version) && ContractIdentity.TryParse($"{name}:{version}", out identity);
    }

    private static bool PlainAscii(string value) => value.All(c => c is > ' ' and < '\u007f');

    /// <summary>Checks what a browser sent before anything leaves for the registry. The registry checks again; this keeps malformed or oversized input from being sent at all.</summary>
    private static bool Candidate(PublishRequest request, bool requireHash, out ContractCandidate? candidate, out List<string> errors)
    {
        candidate = null;
        errors = [];
        if (request is null) { errors.Add("A request body is required."); return false; }
        ContractIdentity? identity = null;
        if (request.Name is null || request.Version is null || !TryIdentity(request.Name, request.Version, out identity))
            errors.Add("name and version must be a lowercase '<domain>.<name>' and a dotted number such as 1.0.");
        var type = request.SchemaType ?? DefaultSchemaType;
        var schemaVersion = request.SchemaVersion ?? DefaultSchemaVersion;
        if (!SchemaKind.IsMatch(type) || !SchemaKind.IsMatch(schemaVersion)) errors.Add("schemaType and schemaVersion are not valid.");
        if (request.Schema is not { ValueKind: JsonValueKind.Object } schema) errors.Add("schema must be a JSON object.");
        if (requireHash && (request.ExpectedHash is null || !Hash.IsMatch(request.ExpectedHash))) errors.Add("expectedHash is required: preview the schema first and send the hash it returned.");
        if (errors.Count > 0) return false;
        candidate = new ContractCandidate(identity!, type, schemaVersion, request.Schema!.Value.Clone());
        return true;
    }

    // ---- answers ----------------------------------------------------------------------------------------------------------------------------

    private static object Catalog(IReadOnlyList<ContractSummary> all, string? q, string? @namespace)
    {
        static string NamespaceOf(string name) => name[..name.IndexOf('.')];
        var matches = all.GroupBy(s => s.Name, StringComparer.Ordinal)
            .Where(g => (@namespace is null || NamespaceOf(g.Key) == @namespace)
                        && (string.IsNullOrEmpty(q) || g.Key.Contains(q, StringComparison.OrdinalIgnoreCase) || g.Any(s => s.Version.Contains(q, StringComparison.OrdinalIgnoreCase))))
            .OrderBy(g => g.Key, StringComparer.Ordinal).ToList();
        return new
        {
            contracts = matches.Take(MaxContracts).Select(g =>
            {
                var versions = g.OrderBy(s => s.Version, VersionOrder.Instance).ToList();
                return new
                {
                    name = g.Key, @namespace = NamespaceOf(g.Key), latest = versions[^1].Version,
                    versions = versions.Select(s => new { version = s.Version, schemaType = s.SchemaType, schemaVersion = s.SchemaVersion, hash = s.Hash }),
                };
            }),
            namespaces = all.Select(s => NamespaceOf(s.Name)).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal),
            total = matches.Count,
            truncated = matches.Count > MaxContracts,
        };
    }

    private static IResult Problem(int status, string title, string? code = null) =>
        Results.Problem(statusCode: status, title: title, extensions: code is null ? null : new Dictionary<string, object?> { ["code"] = code });

    private static IResult Invalid(IReadOnlyList<string> errors) =>
        Results.Problem(statusCode: 400, title: "The request is not valid.", extensions: new Dictionary<string, object?> { ["code"] = "invalid-request", ["errors"] = errors });

    private static string ResultOf(RegistryOutcome outcome) => outcome switch
    {
        RegistryOutcome.Unknown => AuditResults.Unknown,
        RegistryOutcome.Unavailable => AuditResults.Failed,
        _ => AuditResults.Rejected,
    };

    /// <summary>A short fixed code for the audit record: never the registry's own words.</summary>
    private static string CodeOf(RegistryOutcome outcome) => outcome switch
    {
        RegistryOutcome.Incompatible => "incompatible",
        RegistryOutcome.VersionExists => "version-exists",
        RegistryOutcome.Invalid => "invalid-contract",
        RegistryOutcome.AccessRefused => "registry-access-refused",
        RegistryOutcome.CredentialRejected => "registry-credential-rejected",
        RegistryOutcome.Unknown => "registry-outcome-unknown",
        RegistryOutcome.NotFound => "not-found",
        _ => "registry-unavailable",
    };

    /// <summary>The registry's failure as an HTTP answer. A registry 401 is never returned as 401 (the browser would treat the user as signed out); the registry's own error text is returned only where it explains a refusal.</summary>
    private static IResult Failure<T>(RegistryReply<T> reply) => reply.Outcome switch
    {
        RegistryOutcome.NotFound => Results.NotFound(),
        RegistryOutcome.CredentialRejected => Problem(502, "The registry did not accept the dashboard's credential. Whoever runs the dashboard needs to renew it.", "registry-credential-rejected"),
        RegistryOutcome.AccessRefused => Problem(403, "The dashboard's registry credential may not do this.", "registry-access-refused"),
        RegistryOutcome.Unknown => Problem(502, "The registry did not answer, so it is not known whether the contract was published. Check the catalog before trying again.", "registry-outcome-unknown"),
        RegistryOutcome.Invalid => Results.Problem(statusCode: 422, title: "The registry refused this contract.", extensions: new Dictionary<string, object?> { ["code"] = "invalid-contract", ["errors"] = reply.Messages ?? [] }),
        RegistryOutcome.Incompatible => Results.Problem(statusCode: 409, title: "This schema is not compatible with the published versions, so nothing was published.",
            extensions: new Dictionary<string, object?> { ["code"] = "incompatible-contract", ["errors"] = reply.Messages ?? [], ["compatibility"] = reply.Compatibility }),
        RegistryOutcome.VersionExists => Results.Problem(statusCode: 409, title: "This version already exists with different content. Published versions never change: publish a new version.",
            extensions: new Dictionary<string, object?> { ["code"] = "version-exists", ["errors"] = reply.Messages ?? [] }),
        _ => Problem(502, "The contract registry could not be reached.", "registry-unavailable"),
    };
}
