using Microsoft.AspNetCore.Authentication.JwtBearer;
using PolyTransit.ContractRegistry.Api.Catalog;
using PolyTransit.ContractRegistry.Api.Compatibility;
using PolyTransit.ContractRegistry.Api.Notifications;
using PolyTransit.ContractRegistry.Api.Security;
using PolyTransit.ContractRegistry.Api.Endpoints;
using PolyTransit.ContractRegistry.Api.Persistence;
using PolyTransit.ContractRegistry.Api.Services;
using PolyTransit.ContractRegistry.Api.Validation;

var builder = WebApplication.CreateBuilder(args);

builder.Services.ConfigureHttpJsonOptions(o =>
    o.SerializerOptions.Converters.Add(new System.Text.Json.Serialization.JsonStringEnumConverter(System.Text.Json.JsonNamingPolicy.CamelCase)));

builder.Services.AddSingleton<ISchemaValidator, JsonSchemaNetSchemaValidator>();
// Storage is configuration, not a default compiled into the image (docs/registry-docker.md): an unset or unknown provider fails startup.
builder.Services.AddSingleton(sp => RegistryStorageOptions.From(sp.GetRequiredService<IConfiguration>(), sp.GetRequiredService<IHostEnvironment>()));
builder.Services.AddSingleton<IContractRepository>(sp => sp.GetRequiredService<RegistryStorageOptions>().CreateRepository());
builder.Services.AddSingleton(sp => new CompatibilityPolicy(sp.GetRequiredService<IConfiguration>()));
builder.Services.AddSingleton<IContractNotifier>(sp =>
    sp.GetRequiredService<IConfiguration>()["Notifications:AmqpUrl"] is { Length: > 0 } url
        ? new RabbitMqContractNotifier(new Uri(url), sp.GetRequiredService<ILogger<RabbitMqContractNotifier>>())
        : new NoopContractNotifier());
builder.Services.AddSingleton(sp => RegistryLimits.From(sp.GetRequiredService<IConfiguration>())); // an invalid limit fails startup
builder.Services.AddSingleton(sp => new ContractService(
    sp.GetRequiredService<IContractRepository>(), sp.GetRequiredService<ISchemaValidator>(), sp.GetRequiredService<CompatibilityPolicy>(),
    sp.GetRequiredService<IContractNotifier>(), sp.GetRequiredService<RegistryLimits>()));
builder.Services.AddSingleton<ContractSeeder>();

// Authentication is a deliberate choice (see docs/registry-security.md): the registry refuses to start without Auth:Mode.
builder.Services.AddSingleton(sp => RegistryAuthOptions.From(sp.GetRequiredService<IConfiguration>(), sp.GetRequiredService<IHostEnvironment>()));
builder.Services.AddSingleton<RegistryAccess>();
builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme).AddJwtBearer();
builder.Services.AddOptions<JwtBearerOptions>(JwtBearerDefaults.AuthenticationScheme)
    .Configure<RegistryAuthOptions>((o, auth) => auth.Configure(o));
builder.Services.AddAuthorization();

var app = builder.Build();
var auth = app.Services.GetRequiredService<RegistryAuthOptions>(); // an invalid Auth setting fails startup
if (auth.Mode == AuthMode.Jwt) // also initializes the bearer options now (e.g. an http Authority without RequireHttpsMetadata=false), not on the first request
    _ = app.Services.GetRequiredService<Microsoft.Extensions.Options.IOptionsMonitor<JwtBearerOptions>>().Get(JwtBearerDefaults.AuthenticationScheme);
_ = app.Services.GetRequiredService<IContractRepository>(); // a missing or unknown Registry:Storage setting fails startup, not the first request
_ = app.Services.GetRequiredService<IContractNotifier>(); // an invalid Notifications:AmqpUrl fails startup (it does not connect)
_ = app.Services.GetRequiredService<CompatibilityPolicy>(); // an invalid Compatibility setting fails startup, not the first request

// Optional bootstrap: Seeding:Directory points at a folder of canonical schemas (see ContractSeeder).
if (builder.Configuration["Seeding:Directory"] is { Length: > 0 } seedDirectory)
    await app.Services.GetRequiredService<ContractSeeder>().SeedAsync(seedDirectory, CancellationToken.None);

if (auth.Mode == AuthMode.Jwt)
{
    app.UseAuthentication();
    app.UseAuthorization();
}
else
    app.Logger.LogWarning("Registry authentication is DISABLED (Auth:Mode=Disabled). Development only: anyone who can reach this port can publish contracts.");

// After authentication: an anonymous caller gets 401, never a limit message.
var limits = app.Services.GetRequiredService<RegistryLimits>();
app.Use(async (context, next) =>
{
    // Refused before any body is read: by Content-Length here, and by the server's own limit for chunked bodies.
    if (context.Request.ContentLength > limits.MaxBodyBytes)
    {
        context.Response.StatusCode = StatusCodes.Status413PayloadTooLarge;
        await context.Response.WriteAsJsonAsync(new { title = "Request body too large.", status = 413, detail = $"The body may be at most {limits.MaxBodyBytes} bytes (Registry:Limits:MaxBodyBytes)." });
        return;
    }
    if (context.Features.Get<Microsoft.AspNetCore.Http.Features.IHttpMaxRequestBodySizeFeature>() is { IsReadOnly: false } feature) feature.MaxRequestBodySize = limits.MaxBodyBytes;
    await next();
});


app.MapGet("/health", () => Results.Ok(new { status = "ok" })).AllowAnonymous();
app.MapContractEndpoints();
app.MapCatalogEndpoints();
if (CatalogEndpoints.IsEnabled(app.Configuration)) app.MapCatalogUi(); // optional: a headless registry serves no UI at all
app.Run();

// Exposed for WebApplicationFactory in tests.
public partial class Program;
