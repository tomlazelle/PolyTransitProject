using System.Threading.RateLimiting;
using Microsoft.AspNetCore.Antiforgery;
using Microsoft.AspNetCore.RateLimiting;
using PolyTransit.Dashboard.Api.Configuration;

namespace PolyTransit.Dashboard.Api.Security;

/// <summary>Response headers, body-size limit, per-user rate limit and CSRF: the controls that apply to every request before a provider is ever called.</summary>
public static class RequestProtection
{
    public const string CsrfHeader = "X-CSRF-TOKEN";

    private const string ContentSecurityPolicy =
        "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; font-src 'self'; connect-src 'self'; " +
        "object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'";

    public static void AddServices(IServiceCollection services)
    {
        services.AddAntiforgery(o =>
        {
            o.HeaderName = CsrfHeader;
            o.Cookie.Name = "__Host-dashboard-csrf";
            o.Cookie.HttpOnly = true;
            o.Cookie.SecurePolicy = CookieSecurePolicy.Always;
            o.Cookie.SameSite = SameSiteMode.Strict;
        });
        services.AddRateLimiter(_ => { });   // the limits themselves depend on configuration, set below
        services.AddOptions<RateLimiterOptions>().Configure<DashboardOptions>((o, options) =>
        {
            o.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
            o.GlobalLimiter = PartitionedRateLimiter.Create<HttpContext, string>(context =>
            {
                if (context.Request.Path == "/health") return RateLimitPartition.GetNoLimiter("health");   // a probe must not be starved by callers sharing an address
                // Per signed-in user, or per client address before sign-in.
                var key = SessionIdentity.SubjectOf(context.User) is { } subject ? "user:" + subject : "ip:" + context.Connection.RemoteIpAddress;
                return RateLimitPartition.GetFixedWindowLimiter(key, _ => new FixedWindowRateLimiterOptions
                {
                    PermitLimit = options.Limits.RequestsPerMinute, Window = TimeSpan.FromMinutes(1), QueueLimit = 0, AutoReplenishment = true,
                });
            });
        });
    }

    public static void UseSecurityHeaders(this WebApplication app) => app.Use(async (context, next) =>
    {
        context.Response.OnStarting(() =>
        {
            var h = context.Response.Headers;
            h["Content-Security-Policy"] = ContentSecurityPolicy;
            h["X-Content-Type-Options"] = "nosniff";
            h["X-Frame-Options"] = "DENY";
            h["Referrer-Policy"] = "no-referrer";
            h["Permissions-Policy"] = "camera=(), microphone=(), geolocation=()";
            if (context.Request.Path.StartsWithSegments("/api") || context.Request.Path.StartsWithSegments("/auth")) h["Cache-Control"] = "no-store";
            return Task.CompletedTask;
        });
        await next();
    });

    /// <summary>Refuses an oversized body before it is read: by Content-Length here, and by the server's own limit for chunked bodies.</summary>
    public static void UseBodyLimit(this WebApplication app, DashboardLimits limits) => app.Use(async (context, next) =>
    {
        if (context.Request.ContentLength > limits.MaxBodyBytes)
        {
            context.Response.StatusCode = StatusCodes.Status413PayloadTooLarge;
            await context.Response.WriteAsJsonAsync(new { title = "Request body too large.", status = 413 });
            return;
        }
        if (context.Features.Get<Microsoft.AspNetCore.Http.Features.IHttpMaxRequestBodySizeFeature>() is { IsReadOnly: false } feature) feature.MaxRequestBodySize = limits.MaxBodyBytes;
        await next();
    });

    /// <summary>Every request that changes state must carry the token <c>GET /api/session</c> issues, in the <c>X-CSRF-TOKEN</c> header (the cookie is SameSite=Strict as well). Runs after authorization, so an anonymous caller gets 401 first.</summary>
    public static void UseCsrfProtection(this WebApplication app) => app.Use(async (context, next) =>
    {
        if (!HttpMethods.IsGet(context.Request.Method) && !HttpMethods.IsHead(context.Request.Method) && !HttpMethods.IsOptions(context.Request.Method) && !HttpMethods.IsTrace(context.Request.Method)
            && !context.Request.Path.StartsWithSegments("/auth/callback") && !context.Request.Path.StartsWithSegments("/auth/signed-out"))
        {
            try { await context.RequestServices.GetRequiredService<IAntiforgery>().ValidateRequestAsync(context); }
            catch (AntiforgeryValidationException)
            {
                context.Response.StatusCode = StatusCodes.Status403Forbidden;
                await context.Response.WriteAsJsonAsync(new { title = "The request is missing a valid CSRF token.", status = 403 });
                return;
            }
        }
        await next();
    });
}
