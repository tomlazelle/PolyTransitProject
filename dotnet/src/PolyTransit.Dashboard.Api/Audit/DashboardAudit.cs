using System.Diagnostics;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Authorization.Policy;
using Npgsql;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Api.Security;
using PolyTransit.Dashboard.Audit;

namespace PolyTransit.Dashboard.Api.Audit;

/// <summary>Marks an endpoint as a sensitive action: a 403 on it is recorded as a <c>denied</c> attempt. Add it with <see cref="DashboardAudit.RequireAudited{TBuilder}"/>.</summary>
public sealed record SensitiveActionMetadata(string Action);

/// <summary>An endpoint group a later story adds (failed messages, repair, contracts) without editing the host.</summary>
public interface IDashboardEndpointModule
{
    void Map(IEndpointRouteBuilder endpoints);
}

public static class DashboardAudit
{
    public static void AddServices(IServiceCollection services)
    {
        services.AddSingleton<AuditDataSources>();
        services.AddSingleton(sp => { var a = sp.GetRequiredService<DashboardOptions>().Audit; return new AuditCipher(a.Keys, a.CurrentKeyId); });
        services.AddSingleton<IAuditTrail>(sp => new PostgresAuditTrail(sp.GetRequiredService<AuditDataSources>().Writer, sp.GetRequiredService<AuditCipher>(), sp.GetRequiredService<TimeProvider>()));
        services.AddSingleton<IAuditRetention>(sp => new PostgresAuditRetention(sp.GetRequiredService<AuditDataSources>().Retention));
        services.AddSingleton(sp => new AuditRetentionRunner(
            sp.GetRequiredService<IAuditTrail>(), sp.GetRequiredService<IAuditRetention>(), TimeSpan.FromDays(sp.GetRequiredService<DashboardOptions>().Audit.RetentionDays), sp.GetRequiredService<TimeProvider>()));
        services.AddHostedService(sp => new AuditRetentionService(
            sp.GetRequiredService<AuditRetentionRunner>(), sp.GetRequiredService<DashboardOptions>().Audit.RetentionRunInterval, sp.GetRequiredService<ILogger<AuditRetentionService>>()));
        services.AddSingleton<IAuthorizationMiddlewareResultHandler, AuditingAuthorizationResultHandler>();
    }

    /// <summary>Declares the endpoint a sensitive action, so that a refusal (403) is recorded as <c>denied</c>.</summary>
    public static TBuilder RequireAudited<TBuilder>(this TBuilder builder, string action) where TBuilder : IEndpointConventionBuilder =>
        builder.WithMetadata(new SensitiveActionMetadata(action));

    public static AuditActor ActorOf(HttpContext context) =>
        new(SessionIdentity.SubjectOf(context.User) ?? "unknown", context.User.FindFirst(SessionIdentity.Name)?.Value, SessionIdentity.RolesOf(context.User));

    /// <summary>
    /// Records the intent of a sensitive action. Throws <see cref="AuditUnavailableException"/> when it cannot be recorded, and then the action must not run: the host answers 503 with the reason.
    /// Call it before the first provider call; complete the returned action with the outcome.
    /// </summary>
    public static Task<IAuditAction> BeginAsync(this IAuditTrail trail, HttpContext context, string action, string? environment, string? provider, string? destination, IEnumerable<string> messageIds) =>
        trail.BeginAsync(Intent(context, action, environment, provider, destination, messageIds), context.RequestAborted);

    internal static AuditIntent Intent(HttpContext context, string action, string? environment, string? provider, string? destination, IEnumerable<string> messageIds) =>
        new(ActorOf(context), action, environment, provider, destination, [.. messageIds], Activity.Current?.TraceId.ToString() ?? context.TraceIdentifier);
}

/// <summary>The audit database connections, one for the dashboard's login and one for the retention job's. Nothing connects until first use.</summary>
public sealed class AuditDataSources(DashboardOptions options) : IAsyncDisposable
{
    public NpgsqlDataSource Writer { get; } = NpgsqlDataSource.Create(options.Audit.ConnectionString);
    public NpgsqlDataSource Retention { get; } = NpgsqlDataSource.Create(options.Audit.RetentionConnectionString);

    public async ValueTask DisposeAsync()
    {
        await Writer.DisposeAsync();
        await Retention.DisposeAsync();
    }
}

/// <summary>Records a refused attempt (403) at a sensitive action, then answers as the framework would. A failure to record never changes the answer.</summary>
public sealed class AuditingAuthorizationResultHandler(IAuditTrail trail, ILogger<AuditingAuthorizationResultHandler> logger) : IAuthorizationMiddlewareResultHandler
{
    private readonly AuthorizationMiddlewareResultHandler _default = new();

    public async Task HandleAsync(RequestDelegate next, HttpContext context, AuthorizationPolicy policy, PolicyAuthorizationResult authorizeResult)
    {
        if (authorizeResult.Forbidden && context.GetEndpoint()?.Metadata.GetMetadata<SensitiveActionMetadata>() is { } sensitive && SessionIdentity.SubjectOf(context.User) is not null)
        {
            try
            {
                var route = context.Request.RouteValues;
                var intent = DashboardAudit.Intent(context, sensitive.Action, Route(route, "environment"), null, Route(route, "destination"), []);
                // Bounded: a slow audit database must not hold up the refusal (the per-user rate limit already caps how many of these one user can cause).
                using var limit = CancellationTokenSource.CreateLinkedTokenSource(context.RequestAborted);
                limit.CancelAfter(TimeSpan.FromSeconds(2));
                await trail.RecordDeniedAsync(intent, "The signed-in user's roles do not allow this action.", limit.Token);
            }
            catch (Exception ex) when (!context.RequestAborted.IsCancellationRequested)
            {
                logger.LogError("A denied attempt could not be audited ({Type}).", ex.GetType().Name);
            }
        }
        await _default.HandleAsync(next, context, policy, authorizeResult);
    }

    private static string? Route(RouteValueDictionary values, string key) => values.TryGetValue(key, out var v) && v?.ToString() is { Length: > 0 and <= 256 } s ? s : null;
}
