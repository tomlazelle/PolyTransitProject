using System.Reflection;
using System.Security.Claims;
using System.Text.Json;
using PolyTransit.ContractRegistry.Api.Compatibility;
using PolyTransit.ContractRegistry.Api.Endpoints;
using PolyTransit.ContractRegistry.Api.Models;
using PolyTransit.ContractRegistry.Api.Security;
using PolyTransit.ContractRegistry.Api.Services;
using PolyTransit.Contracts;

namespace PolyTransit.ContractRegistry.Api.Catalog;

/// <summary>
/// Read-only discovery of published contracts (PT-403, docs/catalog.md). The two JSON endpoints follow the same read rules as the rest of the
/// registry (scope <c>contracts:read</c> and the contract's namespace). The browser UI is optional: it exists only when <c>Catalog:Enabled</c>
/// is true, and it contains no data: it is a client of the JSON API, so every request it makes is authorized by the caller's own token.
/// </summary>
public static class CatalogEndpoints
{
    public static IEndpointRouteBuilder MapCatalogEndpoints(this IEndpointRouteBuilder root)
    {
        var app = root.MapGroup("");
        if (root.ServiceProvider.GetRequiredService<RegistryAccess>().Enabled) app.RequireAuthorization();

        // A sample payload built from the schema alone.
        app.MapGet("/contracts/{name}/{version}/example", async (
            string name, string version, ContractService service, RegistryAccess access, ClaimsPrincipal user, CancellationToken ct) =>
        {
            if (access.Check(user, Permission.Read, name) != AccessDecision.Allowed) return ContractEndpoints.Forbidden(Permission.Read, name);
            if (!ContractIdentity.TryParse($"{name}:{version}", out var identity))
                return Results.Problem($"'{name}:{version}' is not a valid contract identity.", statusCode: 400);
            var contract = await service.GetAsync(identity, ct);
            if (contract is null) return Results.Problem($"Contract {identity} was not found.", statusCode: 404);
            var result = ExampleGenerator.Generate(contract.Schema);
            return Results.Ok(new { name = identity.Name, version = identity.Version, example = result.Example, source = result.Source, verified = result.Verified });
        });

        // Every version of one contract, oldest first, with what changed from the version before it.
        app.MapGet("/contracts/{name}/changes", async (
            string name, ContractService service, RegistryAccess access, ClaimsPrincipal user, CancellationToken ct) =>
        {
            if (access.Check(user, Permission.Read, name) != AccessDecision.Allowed) return ContractEndpoints.Forbidden(Permission.Read, name);
            var versions = (await service.GetVersionsAsync(name, ct))
                .OrderBy(c => c.Identity.Version, Comparer<string>.Create(CompatibilityChecker.CompareVersions)).ToList();
            if (versions.Count == 0) return Results.Problem($"No contract named '{name}' was found.", statusCode: 404);
            var entries = new List<VersionChange>();
            for (var i = 0; i < versions.Count; i++)
            {
                var current = versions[i];
                var previous = i > 0 ? versions[i - 1] : null;
                entries.Add(new VersionChange(
                    current.Identity.Version, current.Hash, previous?.Identity.Version,
                    previous is null ? null : Summarize(previous.Schema, current.Schema),
                    previous is null ? null : CompatibilityChecker.Check(CompatibilityMode.Full, previous.Identity.Version, previous.Schema, current.Schema)));
            }
            return Results.Ok(new { name, versions = entries });
        });

        return root;
    }

    /// <summary>Top-level differences, for a reader who wants the gist before the compatibility findings.</summary>
    public static ChangeSummary Summarize(JsonElement previous, JsonElement current)
    {
        static HashSet<string> Names(JsonElement schema, string keyword)
        {
            var names = new HashSet<string>(StringComparer.Ordinal);
            if (schema.ValueKind != JsonValueKind.Object || !schema.TryGetProperty(keyword, out var value)) return names;
            if (value.ValueKind == JsonValueKind.Object) foreach (var p in value.EnumerateObject()) names.Add(p.Name);
            else if (value.ValueKind == JsonValueKind.Array) foreach (var item in value.EnumerateArray()) if (item.ValueKind == JsonValueKind.String) names.Add(item.GetString()!);
            return names;
        }
        string[] Diff(HashSet<string> a, HashSet<string> b) => a.Where(x => !b.Contains(x)).Order(StringComparer.Ordinal).ToArray();
        var (oldProps, newProps) = (Names(previous, "properties"), Names(current, "properties"));
        var (oldRequired, newRequired) = (Names(previous, "required"), Names(current, "required"));
        return new ChangeSummary(Diff(newProps, oldProps), Diff(oldProps, newProps), Diff(newRequired, oldRequired), Diff(oldRequired, newRequired));
    }

    // ---- the optional browser UI ------------------------------------------------------------------------------------------------------

    private static readonly string[] Assets = ["index.html", "catalog.js", "catalog.css"];
    private const string ContentSecurityPolicy =
        "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

    public static bool IsEnabled(IConfiguration configuration) =>
        configuration["Catalog:Enabled"] is { Length: > 0 } value
            ? bool.TryParse(value, out var enabled) ? enabled : throw new InvalidOperationException($"Configuration 'Catalog:Enabled' is '{value}'; use true or false.")
            : false;

    /// <summary>Serves the UI under /catalog/. The files are public and static: they carry no contract data and no credentials.</summary>
    public static IEndpointRouteBuilder MapCatalogUi(this IEndpointRouteBuilder app)
    {
        var assembly = Assembly.GetExecutingAssembly();
        // One route for /catalog and everything under it: /catalog and /catalog/ are the same route pattern, so they cannot be mapped separately.
        app.MapGet("/catalog/{**file}", (string? file, HttpContext http) =>
        {
            if (string.IsNullOrEmpty(file) && !http.Request.Path.Value!.EndsWith('/'))
                return Results.Redirect(http.Request.PathBase + "/catalog/", permanent: false);   // relative links in the page need the trailing slash
            var asset = string.IsNullOrEmpty(file) ? "index.html" : file;
            if (!Assets.Contains(asset)) return Results.NotFound();
            var type = asset.EndsWith(".html") ? "text/html; charset=utf-8" : asset.EndsWith(".js") ? "text/javascript; charset=utf-8" : "text/css; charset=utf-8";
            var headers = http.Response.Headers;
            headers.ContentSecurityPolicy = ContentSecurityPolicy;
            headers.XContentTypeOptions = "nosniff";
            headers["Referrer-Policy"] = "no-referrer";
            headers.CacheControl = "no-cache";
            using var stream = assembly.GetManifestResourceStream("catalog/" + asset) ?? throw new InvalidOperationException($"Embedded UI file {asset} is missing.");
            using var buffer = new MemoryStream();
            stream.CopyTo(buffer);
            return Results.Bytes(buffer.ToArray(), type);
        }).AllowAnonymous();
        return app;
    }
}

public sealed record ChangeSummary(string[] PropertiesAdded, string[] PropertiesRemoved, string[] RequiredAdded, string[] RequiredRemoved);

public sealed record VersionChange(string Version, string Hash, string? Previous, ChangeSummary? Summary, CompatibilityReport? Compatibility);
