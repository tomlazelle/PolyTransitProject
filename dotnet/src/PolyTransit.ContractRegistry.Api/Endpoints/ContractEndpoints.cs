using PolyTransit.ContractRegistry.Api.Models;
using PolyTransit.ContractRegistry.Api.Services;
using PolyTransit.Contracts;

namespace PolyTransit.ContractRegistry.Api.Endpoints;

public static class ContractEndpoints
{
    public static IEndpointRouteBuilder MapContractEndpoints(this IEndpointRouteBuilder app)
    {
        app.MapGet("/contracts/{name}/{version}", async (
            string name, string version, ContractService service, CancellationToken ct) =>
        {
            if (!ContractIdentity.TryParse($"{name}:{version}", out var identity))
                return Results.Problem($"'{name}:{version}' is not a valid contract identity.", statusCode: 400);
            var contract = await service.GetAsync(identity, ct);
            return contract is null
                ? Results.Problem($"Contract {identity} was not found.", statusCode: 404)
                : Results.Ok(ContractResponse.From(contract));
        });

        app.MapGet("/contracts", async (ContractService service, CancellationToken ct) =>
            Results.Ok((await service.GetAllAsync(ct)).Select(ContractResponse.From)));

        app.MapPost("/contracts", async (
            RegisterContractRequest request, ContractService service, CancellationToken ct) =>
        {
            var result = await service.RegisterAsync(request, ct);
            return result.Outcome switch
            {
                RegisterOutcome.Created => Results.Created(
                    $"/contracts/{result.Contract!.Identity.Name}/{result.Contract.Identity.Version}",
                    ContractResponse.From(result.Contract)),
                RegisterOutcome.AlreadyRegistered => Results.Ok(ContractResponse.From(result.Contract!)),
                RegisterOutcome.Conflict => Results.Problem(
                    string.Join(" ", result.Errors!), statusCode: 409),
                _ => Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    ["contract"] = result.Errors!.ToArray(),
                }),
            };
        });

        return app;
    }
}
