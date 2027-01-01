using System.Globalization;
using System.Security.Claims;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.AspNetCore.Authentication.OpenIdConnect;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Options;
using PolyTransit.Dashboard.Api.Configuration;

namespace PolyTransit.Dashboard.Api.Security;

/// <summary>
/// Sign-in through the host's OpenID Connect provider (authorization code with PKCE) and a server-side session. The browser holds one opaque, HttpOnly, Secure, SameSite=Strict cookie and nothing else.
/// An unauthenticated request to the API is a plain 401 (the page decides where to go); only <c>/auth/login</c> starts the redirect to the provider.
/// </summary>
public static class DashboardAuthentication
{
    public const string CookieScheme = "dashboard-session";
    public const string OidcScheme = OpenIdConnectDefaults.AuthenticationScheme;

    public static void Add(IServiceCollection services)
    {
        services.AddSingleton<SessionStore>();
        services.AddSingleton<IdentityProviderClient>();
        services.AddSingleton<SessionRoleRefresher>();

        services.AddAuthentication(o => { o.DefaultScheme = CookieScheme; o.DefaultChallengeScheme = CookieScheme; })
            .AddCookie(CookieScheme, _ => { })
            .AddOpenIdConnect(OidcScheme, _ => { });

        services.AddOptions<CookieAuthenticationOptions>(CookieScheme)
            .Configure<DashboardOptions, SessionStore, SessionRoleRefresher, TimeProvider>((o, options, store, refresher, time) =>
            {
                o.TimeProvider = time;
                o.Cookie.Name = "__Host-dashboard-session";   // the __Host- prefix: Secure, Path=/, no Domain
                o.Cookie.HttpOnly = true;
                o.Cookie.SecurePolicy = CookieSecurePolicy.Always;
                o.Cookie.SameSite = SameSiteMode.Strict;
                o.Cookie.IsEssential = true;
                o.ExpireTimeSpan = options.Auth.SessionLifetime;
                o.SlidingExpiration = false;                    // an absolute lifetime: activity never extends it
                o.SessionStore = store;                         // the cookie carries only a key
                o.Events.OnRedirectToLogin = c => { c.Response.StatusCode = StatusCodes.Status401Unauthorized; return Task.CompletedTask; };
                o.Events.OnRedirectToAccessDenied = c => { c.Response.StatusCode = StatusCodes.Status403Forbidden; return Task.CompletedTask; };
                o.Events.OnValidatePrincipal = refresher.ValidateAsync;
            });

        services.AddOptions<OpenIdConnectOptions>(OidcScheme)
            .Configure<DashboardOptions, IServiceProvider, TimeProvider>((o, options, sp, clock) =>
            {
                var auth = options.Auth;
                o.SignInScheme = CookieScheme;
                o.Authority = auth.Authority;
                o.ClientId = auth.ClientId;
                o.ClientSecret = auth.ClientSecret;
                o.RequireHttpsMetadata = auth.RequireHttpsMetadata;
                o.ResponseType = "code";
                o.ResponseMode = "query";                       // no cross-site POST back to us, so the correlation cookies can be SameSite=Lax
                o.UsePkce = true;
                o.SaveTokens = true;                            // into the server-side ticket, never to the browser
                o.GetClaimsFromUserInfoEndpoint = false;        // done below, so a provider that puts roles only in user info still works
                o.MapInboundClaims = false;
                o.CallbackPath = "/auth/callback";
                o.SignedOutCallbackPath = "/auth/signed-out";
                o.Scope.Clear();
                foreach (var scope in auth.Scopes) o.Scope.Add(scope);
                o.CorrelationCookie.SecurePolicy = CookieSecurePolicy.Always;
                o.CorrelationCookie.SameSite = SameSiteMode.Lax;
                o.NonceCookie.SecurePolicy = CookieSecurePolicy.Always;
                o.NonceCookie.SameSite = SameSiteMode.Lax;
                o.Events.OnTokenValidated = async context =>
                {
                    var principal = context.Principal!;
                    var subject = principal.FindFirstValue(SessionIdentity.Subject);
                    if (string.IsNullOrEmpty(subject)) { context.Fail("The identity provider sent no subject."); return; }
                    var name = principal.FindFirstValue(SessionIdentity.Name);
                    var claimValues = SessionIdentity.SplitClaimValues(principal.FindAll(auth.RoleClaim).Select(c => c.Value)).ToList();
                    if (claimValues.Count == 0 && context.TokenEndpointResponse?.AccessToken is { Length: > 0 } accessToken)
                    {
                        var info = await sp.GetRequiredService<IdentityProviderClient>().GetUserInfoAsync(accessToken, context.HttpContext.RequestAborted);
                        if (info is not null && info.Subject == subject) { claimValues = [.. info.RoleClaimValues ?? []]; name ??= info.Name; }
                    }
                    context.Principal = SessionIdentity.Create(subject, name, auth.RolesFor(claimValues));
                    context.Properties!.Items[SessionRoleRefresher.CheckedKey] = clock.GetUtcNow().ToString("o", CultureInfo.InvariantCulture);
                };
                o.Events.OnRemoteFailure = context =>
                {
                    // A failed sign-in (bad state, provider error, denied consent) creates no session and says nothing about why.
                    context.Response.Redirect("/?signin=failed");
                    context.HandleResponse();
                    return Task.CompletedTask;
                };
            });

        services.AddAuthorizationBuilder()
            .SetFallbackPolicy(new AuthorizationPolicyBuilder().RequireAuthenticatedUser().Build())   // deny by default: an endpoint with no policy still needs a signed-in user
            .AddPolicy(DashboardPolicies.Read, p => p.RequireRole(DashboardRoles.Readers))
            .AddPolicy(DashboardPolicies.PayloadReader, p => p.RequireRole(DashboardRoles.PayloadReader))
            .AddPolicy(DashboardPolicies.Replayer, p => p.RequireRole(DashboardRoles.Replayer))
            .AddPolicy(DashboardPolicies.Repairer, p => p.RequireRole(DashboardRoles.Repairer))
            .AddPolicy(DashboardPolicies.Repair, p => p.RequireRole(DashboardRoles.Repairer).RequireRole(DashboardRoles.PayloadReader))
            .AddPolicy(DashboardPolicies.ContractPublisher, p => p.RequireRole(DashboardRoles.ContractPublisher))
            .AddPolicy(DashboardPolicies.AuditReader, p => p.RequireRole(DashboardRoles.AuditReader));
    }
}
