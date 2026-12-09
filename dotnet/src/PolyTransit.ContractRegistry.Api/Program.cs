using PolyTransit.ContractRegistry.Api.Compatibility;
using PolyTransit.ContractRegistry.Api.Endpoints;
using PolyTransit.ContractRegistry.Api.Persistence;
using PolyTransit.ContractRegistry.Api.Services;
using PolyTransit.ContractRegistry.Api.Validation;

var builder = WebApplication.CreateBuilder(args);

builder.Services.ConfigureHttpJsonOptions(o =>
    o.SerializerOptions.Converters.Add(new System.Text.Json.Serialization.JsonStringEnumConverter(System.Text.Json.JsonNamingPolicy.CamelCase)));

builder.Services.AddSingleton<ISchemaValidator, JsonSchemaNetSchemaValidator>();
builder.Services.AddSingleton<IContractRepository>(sp =>
    new SqliteContractRepository(
        builder.Configuration.GetConnectionString("Registry") ?? "Data Source=contracts.db"));
builder.Services.AddSingleton(sp => new CompatibilityPolicy(sp.GetRequiredService<IConfiguration>()));
builder.Services.AddSingleton<ContractService>();
builder.Services.AddSingleton<ContractSeeder>();

var app = builder.Build();
_ = app.Services.GetRequiredService<CompatibilityPolicy>(); // an invalid Compatibility setting fails startup, not the first request

// Optional bootstrap: Seeding:Directory points at a folder of canonical schemas (see ContractSeeder).
if (builder.Configuration["Seeding:Directory"] is { Length: > 0 } seedDirectory)
    await app.Services.GetRequiredService<ContractSeeder>().SeedAsync(seedDirectory, CancellationToken.None);

app.MapGet("/health", () => Results.Ok(new { status = "ok" }));
app.MapContractEndpoints();
app.Run();

// Exposed for WebApplicationFactory in tests.
public partial class Program;
