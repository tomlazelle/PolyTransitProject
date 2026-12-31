using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Antiforgery;
using Microsoft.AspNetCore.Authentication;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Api.Environments;
using PolyTransit.Dashboard.Api.Security;
using PolyTransit.Dashboard.Providers;

namespace PolyTransit.Dashboard.Api.Endpoints;

public static class DashboardEndpoints
{
    private static readonly Regex EnvironmentName = new("^[a-z0-9][a-z0-9-]{0,62}$", RegexOptions.Compiled);

    public static void MapDashboardEndpoints(this WebApplication app)
    {
        app.MapGet("/health", () => Results.Ok(new { status = "ok" })).AllowAnonymous();

        // The only place that starts the redirect to the identity provider. returnUrl must be a path on this host: anything else is ignored.
        app.MapGet("/auth/login", (string? returnUrl) => Results.Challenge(
            new AuthenticationProperties { RedirectUri = IsLocalPath(returnUrl) ? returnUrl : "/" }, [DashboardAuthentication.OidcScheme])).AllowAnonymous();

        // Ends the dashboard session. The identity provider's own session is not touched (single sign-out is a later slice).
        app.MapPost("/auth/logout", async (HttpContext context) =>
        {
            await context.SignOutAsync(DashboardAuthentication.CookieScheme);
            return Results.NoContent();
        });

        app.MapGet("/api/session", (HttpContext context, EnvironmentCatalog catalog, IAntiforgery antiforgery) =>
        {
            var user = context.User;
            var roles = SessionIdentity.RolesOf(user);
            return Results.Ok(new
            {
                user = new { subject = SessionIdentity.SubjectOf(user), name = user.FindFirst(SessionIdentity.Name)?.Value },
                roles,
                environments = catalog.VisibleTo(roles).Select(e => new
                {
                    name = e.Name,
                    registryConfigured = e.Registry is not null,
                    providers = e.Providers.Select(p => new { provider = p.Provider, capabilities = p.GetCapabilities(new FailedMessageScope(e.Name)) }),
                }),
                csrfToken = antiforgery.GetAndStoreTokens(context).RequestToken,
            });
        });

        app.MapGet("/api/environments/{environment}/destinations", (string environment, HttpContext context, EnvironmentCatalog catalog) =>
        {
            // An unknown name, an invalid name and an environment this user may not see all look the same.
            var entry = EnvironmentName.IsMatch(environment) ? catalog.Find(environment, SessionIdentity.RolesOf(context.User)) : null;
            if (entry is null) return Results.NotFound();
            try
            {
                var scope = new FailedMessageScope(entry.Name);
                var items = new List<object>();
                foreach (var provider in entry.Providers)
                {
                    string? continuation = null;
                    do
                    {
                        var page = provider.ListDestinations(scope, pageSize: 200, continuation: continuation);
                        items.AddRange(page.Items.Select(i => new
                        {
                            provider = i.Provider,
                            environment = i.Environment,
                            id = i.Destination.Id,
                            kind = i.Destination.Kind,
                            source = i.Destination.Source,
                            contract = i.Destination.Contract,
                            application = i.Destination.Application,
                            nativeAddress = i.NativeAddress,
                            inspectionEffect = i.InspectionEffect,
                            capabilities = i.Capabilities,
                        }));
                        continuation = page.Continuation;
                    } while (continuation is not null);
                }
                return Results.Ok(new { environment = entry.Name, destinations = items });
            }
            catch (FailedMessageProviderException ex) { return ProviderError(ex); }
        }).RequireAuthorization(DashboardPolicies.Read);

        // The Overview (US-010): counts per provider and failure stage, each with its quality and method. Shared and briefly cached, so many readers do not multiply broker calls.
        app.MapGet("/api/environments/{environment}/overview", async (string environment, bool? refresh, HttpContext context, EnvironmentCatalog catalog, OverviewService overview) =>
        {
            var entry = EnvironmentName.IsMatch(environment) ? catalog.Find(environment, SessionIdentity.RolesOf(context.User)) : null;
            if (entry is null) return Results.NotFound();
            try { return Results.Ok(await overview.GetAsync(entry, refresh ?? false)); }
            catch (FailedMessageProviderException ex) { return ProviderError(ex); }
        }).RequireAuthorization(DashboardPolicies.Read);
    }

    /// <summary>The facade's failure as an HTTP answer. The text is the facade's own (never broker text), so it is safe to return.</summary>
    public static IResult ProviderError(FailedMessageProviderException ex) => ex.Kind switch
    {
        ProviderFailureKind.NotFound => Results.NotFound(),
        ProviderFailureKind.PermissionDenied => Results.Problem(statusCode: StatusCodes.Status403Forbidden, title: "The dashboard's identity may not do this."),
        ProviderFailureKind.Unsupported => Results.Problem(statusCode: StatusCodes.Status409Conflict, title: ex.Message),
        ProviderFailureKind.ResourceMissing => Results.Problem(statusCode: StatusCodes.Status502BadGateway, title: "A broker entity this destination needs does not exist."),
        _ => Results.Problem(statusCode: StatusCodes.Status502BadGateway, title: "The provider call failed."),
    };

    private static bool IsLocalPath(string? url) =>
        // Browsers drop tabs and newlines inside a URL, so "/<TAB>/host" would become "//host": no control character and no backslash is allowed anywhere.
        !string.IsNullOrEmpty(url) && url[0] == '/' && (url.Length == 1 || url[1] != '/') && !url.Any(c => char.IsControl(c) || c == '\\');
}
