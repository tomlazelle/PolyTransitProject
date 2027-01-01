using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.AspNetCore.HttpOverrides;
using PolyTransit.Dashboard.Api.Audit;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Api.Contracts;
using PolyTransit.Dashboard.Api.Endpoints;
using PolyTransit.Dashboard.Api.Environments;
using PolyTransit.Dashboard.Api.Security;

var builder = WebApplication.CreateBuilder(args);

// Secrets may be mounted as files (one file per setting, named like the setting with __ for the colon): DASHBOARD_SECRETS_DIR points at the folder.
if (Environment.GetEnvironmentVariable("DASHBOARD_SECRETS_DIR") is { Length: > 0 } secrets && Directory.Exists(secrets))
    builder.Configuration.AddKeyPerFile(secrets, optional: true);

builder.Services.ConfigureHttpJsonOptions(o => o.SerializerOptions.Converters.Add(new JsonStringEnumConverter(JsonNamingPolicy.CamelCase)));
builder.Services.AddSingleton(TimeProvider.System);
// Read once, at first use: an invalid setting fails startup (resolved below), not the first request.
builder.Services.AddSingleton(sp => DashboardOptions.From(sp.GetRequiredService<IConfiguration>()));
builder.Services.AddSingleton<IFailedMessageProviderFactory, FailedMessageProviderFactory>();
builder.Services.AddSingleton<EnvironmentCatalog>();
builder.Services.AddSingleton<OverviewService>();
ContractEndpoints.AddServices(builder.Services);
PolyTransit.Dashboard.Api.Failed.FailedMessageEndpoints.AddServices(builder.Services);
PolyTransit.Dashboard.Api.Failed.ReplayEndpoints.AddServices(builder.Services);
PolyTransit.Dashboard.Api.Failed.RepairEndpoints.AddServices(builder.Services);
PolyTransit.Dashboard.Api.Metrics.MetricsEndpoints.AddServices(builder.Services);
DashboardAudit.AddServices(builder.Services);
DashboardAuthentication.Add(builder.Services);
RequestProtection.AddServices(builder.Services);

var app = builder.Build();
var options = app.Services.GetRequiredService<DashboardOptions>();           // a missing or malformed setting fails startup, naming the setting
_ = app.Services.GetRequiredService<PolyTransit.Dashboard.Audit.IAuditTrail>();         // the audit keys and connection settings are checked now too (no database is contacted)
_ = app.Services.GetRequiredService<EnvironmentCatalog>();                    // so does a destination that does not fit its provider (no broker is contacted)
_ = app.Services.GetRequiredService<Microsoft.Extensions.Options.IOptionsMonitor<Microsoft.AspNetCore.Authentication.OpenIdConnect.OpenIdConnectOptions>>()
    .Get(Microsoft.AspNetCore.Authentication.OpenIdConnect.OpenIdConnectDefaults.AuthenticationScheme);   // initialises the sign-in options now

if (options.TrustForwardedHeaders)
{
    var forwarded = new ForwardedHeadersOptions { ForwardedHeaders = ForwardedHeaders.XForwardedFor | ForwardedHeaders.XForwardedProto };
    forwarded.KnownIPNetworks.Clear();
    forwarded.KnownProxies.Clear();
    foreach (var proxy in options.TrustedProxies) forwarded.KnownProxies.Add(proxy);   // only these may set the forwarded headers
    app.UseForwardedHeaders(forwarded);
}
if (!app.Environment.IsDevelopment()) app.UseHsts();

app.UseSecurityHeaders();
app.UseBodyLimit(options.Limits);
app.UseExceptionHandler(handler => handler.Run(async context =>
{
    // Never the exception text: it can quote a broker's reply.
    var failure = context.Features.Get<Microsoft.AspNetCore.Diagnostics.IExceptionHandlerFeature>()?.Error;
    // A body over the limit that Kestrel meets while reading is the client's fault (413), not the server's.
    var status = failure switch
    {
        BadHttpRequestException bad => bad.StatusCode,
        PolyTransit.Dashboard.Audit.AuditUnavailableException => StatusCodes.Status503ServiceUnavailable,
        _ => StatusCodes.Status500InternalServerError,
    };
    context.Response.StatusCode = status;
    // An action whose intent cannot be recorded does not run: say so, without the database's own words.
    var title = failure is PolyTransit.Dashboard.Audit.AuditUnavailableException ? "The audit store is unavailable, so this action was not run."
        : status == 500 ? "The request failed." : "The request was refused.";
    await context.Response.WriteAsJsonAsync(new { title, status });
}));

var webRoot = app.Environment.WebRootPath;
var hasUi = webRoot is not null && Directory.Exists(webRoot);
// The built React app (US-010), served from the same origin. Its scripts and styles have content-hashed names and never change, so they are cached for good; the page that names them is
// checked on every load, so a new build is picked up at once instead of a cached page pointing at files that no longer exist.
var staticFiles = new StaticFileOptions
{
    OnPrepareResponse = ctx => ctx.Context.Response.Headers.CacheControl = ctx.Context.Request.Path.StartsWithSegments("/assets") ? "public, max-age=31536000, immutable" : "no-cache",
};
if (hasUi) { app.UseDefaultFiles(); app.UseStaticFiles(staticFiles); }
// Routing is added here, after the static files. Left to the web application it would run first, select the fallback route for every path, and make the static-file middleware skip all of them.
app.UseRouting();

app.UseAuthentication();
app.UseRateLimiter();
app.UseAuthorization();
app.UseCsrfProtection();

app.MapDashboardEndpoints();
app.MapAuditEndpoints();
foreach (var module in app.Services.GetServices<IDashboardEndpointModule>()) module.Map(app);   // the endpoint groups later stories add
// A path with a dot is a file: a missing script or style is refused, never answered with the page. Anything else under the app (an address a person typed or bookmarked) gets the page.
if (hasUi)
{
    app.MapFallbackToFile("{*path:regex(^(?!(?:api|auth)(?:/|$))[^.]*$)}", "index.html", staticFiles).AllowAnonymous().WithMetadata(new HttpMethodMetadata(["GET", "HEAD"]));
    // The app's own addresses may contain dots (a contract is orders.order-submitted, a version 1.9) and must open when reloaded or bookmarked. No file lives under /e/, so nothing real is shadowed.
    app.MapFallbackToFile("/e/{*path}", "index.html", staticFiles).AllowAnonymous().WithMetadata(new HttpMethodMetadata(["GET", "HEAD"]));
}

app.Run();

// Exposed for WebApplicationFactory in tests.
public partial class Program;
