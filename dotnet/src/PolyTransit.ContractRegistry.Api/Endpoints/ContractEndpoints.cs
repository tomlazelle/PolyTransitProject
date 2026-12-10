using System.Text.Json;
using PolyTransit.ContractRegistry.Api.Compatibility;
using System.Security.Claims;
using PolyTransit.ContractRegistry.Api.Models;
using PolyTransit.ContractRegistry.Api.Security;
using PolyTransit.ContractRegistry.Api.Services;
using PolyTransit.Contracts;

namespace PolyTransit.ContractRegistry.Api.Endpoints;

public static class ContractEndpoints
{
    internal static IResult Forbidden(Permission permission, string? contract) =>
        Results.Problem(
            permission == Permission.Read
                ? $"The token may not read {(contract is null ? "contracts" : $"contracts in namespace '{RegistryAccess.NamespaceOf(contract)}'")}. Required: scope contracts:read (or contracts:manage) and the namespace."
                : $"The token may not publish {(contract is null ? "contracts" : $"to namespace '{RegistryAccess.NamespaceOf(contract)}'")}. Required: scope contracts:publish (or contracts:manage) and the namespace.",
            statusCode: 403, extensions: new Dictionary<string, object?> { ["code"] = "forbidden" });

    public static IEndpointRouteBuilder MapContractEndpoints(this IEndpointRouteBuilder root)
    {
        var app = root.MapGroup("");
        if (root.ServiceProvider.GetRequiredService<RegistryAccess>().Enabled) app.RequireAuthorization(); // 401 without a valid token

        app.MapGet("/contracts/{name}/{version}", async (
            string name, string version, ContractService service, RegistryAccess access, ClaimsPrincipal user, CancellationToken ct) =>
        {
            if (access.Check(user, Permission.Read, name) != AccessDecision.Allowed) return Forbidden(Permission.Read, name);
            if (!ContractIdentity.TryParse($"{name}:{version}", out var identity))
                return Results.Problem($"'{name}:{version}' is not a valid contract identity.", statusCode: 400);
            var contract = await service.GetAsync(identity, ct);
            return contract is null
                ? Results.Problem($"Contract {identity} was not found.", statusCode: 404)
                : Results.Ok(ContractResponse.From(contract));
        });

        app.MapGet("/contracts", async (ContractService service, RegistryAccess access, ClaimsPrincipal user, CancellationToken ct) =>
        {
            if (access.Check(user, Permission.Read, null) != AccessDecision.Allowed) return Forbidden(Permission.Read, null);
            var visible = access.Namespaces(user);
            return Results.Ok((await service.GetAllAsync(ct))
                .Where(c => visible.Allows(RegistryAccess.NamespaceOf(c.Identity.Name))).Select(ContractResponse.From));
        });

        app.MapPost("/contracts", async (
            RegisterContractRequest request, ContractService service, RegistryAccess access, ClaimsPrincipal user,
            CancellationToken ct, bool dryRun = false) =>
        {
            if (access.Check(user, Permission.Publish, request.Name) != AccessDecision.Allowed)
                return Forbidden(Permission.Publish, request.Name);
            // ?dryRun=true runs every check (validity, immutability, compatibility) and stores nothing.
            var result = await service.RegisterAsync(request, ct, dryRun);
            return result.Outcome switch
            {
                // The hash is the artifact identity the registry would store (or already holds): compare it with the version-controlled file.
                RegisterOutcome.Created when dryRun => Results.Ok(new { dryRun = true, outcome = "created", hash = result.Contract!.Hash }),
                RegisterOutcome.AlreadyRegistered when dryRun => Results.Ok(new { dryRun = true, outcome = "alreadyRegistered", hash = result.Contract!.Hash }),
                RegisterOutcome.Created => Results.Created(
                    $"/contracts/{result.Contract!.Identity.Name}/{result.Contract.Identity.Version}",
                    ContractResponse.From(result.Contract)),
                RegisterOutcome.AlreadyRegistered => Results.Ok(ContractResponse.From(result.Contract!)),
                RegisterOutcome.Incompatible => Results.Problem(
                    string.Join(" ", result.Errors!), statusCode: 409,
                    extensions: new Dictionary<string, object?>
                    {
                        ["code"] = "incompatible-contract",
                        ["compatibility"] = result.Compatibility,
                    }),
                RegisterOutcome.Conflict => Results.Problem(
                    string.Join(" ", result.Errors!), statusCode: 409),
                _ => Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    ["contract"] = result.Errors!.ToArray(),
                }),
            };
        });

        // Non-mutating compatibility check of a candidate schema against a published version.
        app.MapPost("/contracts/{name}/compatibility", async (
            string name, CompatibilityRequest request, ContractService service, RegistryAccess access, ClaimsPrincipal user,
            CancellationToken ct) =>
        {
            if (access.Check(user, Permission.Read, name) != AccessDecision.Allowed) return Forbidden(Permission.Read, name);
            CompatibilityMode? mode = null;
            if (request.Mode is not null)
            {
                mode = CompatibilityPolicy.Parse(request.Mode);
                if (mode is null)
                    return Results.Problem("mode must be one of none, backward, forward, full.", statusCode: 400);
            }
            var (report, errors, notFound) = await service.CheckCompatibilityAsync(name, request.Schema, request.Against, mode, ct, request.PreviousSchema);
            if (notFound)
                return Results.Problem($"No published version {request.Against ?? "(any)"} of '{name}' to compare with.", statusCode: 404);
            return report is null
                ? Results.ValidationProblem(new Dictionary<string, string[]> { ["schema"] = errors.ToArray() })
                : Results.Ok(report);
        });

        return root;
    }
}

public sealed record CompatibilityRequest(JsonElement? Schema, string? Against, string? Mode, JsonElement? PreviousSchema = null);
