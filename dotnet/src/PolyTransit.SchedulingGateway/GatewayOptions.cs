using System.Text;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.IdentityModel.Tokens;
using PolyTransit.Contracts;

namespace PolyTransit.SchedulingGateway;

public enum GatewayBackend { Postgres, Hangfire, Quartz }

/// <summary>The <c>Gateway</c> configuration section (docs/scheduling-gateway.md).</summary>
public sealed class GatewayOptions
{
    /// <summary><c>postgres</c> (the native scheduler), <c>hangfire</c> or <c>quartz</c>. Required: there is no default engine.</summary>
    public GatewayBackend Backend { get; private init; }

    /// <summary>The broker the gateway (and its dispatch workers) publish to. Required: there is no default broker.</summary>
    public GatewayTransport Transport { get; private init; }

    /// <summary>The PostgreSQL database the chosen engine stores its schedules in.</summary>
    public string ConnectionString { get; private init; } = "";

    /// <summary>The contracts this gateway accepts schedules for. Anything else is refused: the gateway is not an open relay for the whole registry.</summary>
    public IReadOnlyList<ContractIdentity> Contracts { get; private init; } = [];

    /// <summary>
    /// Also run the engine's dispatcher in this process. Off by default: the gateway is a control plane that stores and manages schedules, and the
    /// workers (Scheduler.Worker, Hangfire server, Quartz node) run elsewhere. Turn it on for a small single-process deployment or tests.
    /// </summary>
    public bool Dispatch { get; private init; }

    /// <summary>Largest request body accepted, in bytes.</summary>
    public long MaxBodyBytes { get; private init; } = 1_048_576;

    public static GatewayOptions From(IConfiguration configuration)
    {
        var raw = configuration["Gateway:Backend"];
        if (string.IsNullOrWhiteSpace(raw))
            throw new InvalidOperationException("Gateway:Backend is not set. Use 'postgres' (native scheduler), 'hangfire' or 'quartz'. See docs/scheduling-gateway.md.");
        if (!Enum.TryParse<GatewayBackend>(raw, ignoreCase: true, out var backend) || !Enum.IsDefined(backend))
            throw new InvalidOperationException($"Gateway:Backend is '{raw}'. Use 'postgres', 'hangfire' or 'quartz'.");
        var transport = GatewayTransports.Parse(configuration["Gateway:Transport"]);
        var connection = configuration["Gateway:ConnectionString"];
        if (string.IsNullOrWhiteSpace(connection))
            throw new InvalidOperationException("Gateway:ConnectionString is not set: it is the PostgreSQL database the scheduling engine uses.");

        var contracts = new List<ContractIdentity>();
        foreach (var entry in configuration.GetSection("Gateway:Contracts").GetChildren().Select(c => c.Value).Where(v => !string.IsNullOrWhiteSpace(v)))
        {
            var parts = entry!.Split(':', 2);
            try { contracts.Add(parts.Length == 2 ? new ContractIdentity(parts[0].Trim(), parts[1].Trim()) : throw new ArgumentException("missing version")); }
            catch (ArgumentException ex) { throw new InvalidOperationException($"Gateway:Contracts entry '{entry}' is not 'name:version' ({ex.Message})."); }
        }
        if (contracts.Count == 0)
            throw new InvalidOperationException("Gateway:Contracts is empty. List the contracts clients may schedule, as 'name:version' (for example 'orders.order-submitted:1.0').");

        return new GatewayOptions
        {
            Backend = backend,
            Transport = transport,
            ConnectionString = connection,
            Contracts = contracts.Distinct().ToList(),
            Dispatch = bool.TryParse(configuration["Gateway:Dispatch"], out var dispatch) && dispatch,
            MaxBodyBytes = long.TryParse(configuration["Gateway:MaxBodyBytes"], out var max) && max > 0 ? max : 1_048_576,
        };
    }
}

public enum AuthMode { Jwt, Disabled }

/// <summary>
/// Authentication settings, deliberately the same keys and rules as the Contract Registry (docs/registry-security.md): <c>Auth:Mode</c> is required with no
/// default, <c>Disabled</c> is refused in Production, and JWT needs an audience plus an authority or a symmetric key.
/// </summary>
public sealed class GatewayAuthOptions
{
    public AuthMode Mode { get; private init; }
    public string? Authority { get; private init; }
    public string? Audience { get; private init; }
    public string? Issuer { get; private init; }
    public string? SymmetricKey { get; private init; }
    public bool RequireHttpsMetadata { get; private init; } = true;

    public static GatewayAuthOptions From(IConfiguration configuration, IHostEnvironment environment)
    {
        var raw = configuration["Auth:Mode"];
        if (string.IsNullOrWhiteSpace(raw))
            throw new InvalidOperationException(
                "Auth:Mode is not set. Use 'Jwt' (Auth:Jwt:Audience plus Auth:Jwt:Authority or Auth:Jwt:SymmetricKey) or, for local development only, 'Disabled'. See docs/scheduling-gateway.md.");
        if (!Enum.TryParse<AuthMode>(raw, ignoreCase: true, out var mode) || !Enum.IsDefined(mode))
            throw new InvalidOperationException($"Auth:Mode is '{raw}'. Use 'Jwt' or 'Disabled'.");
        if (mode == AuthMode.Disabled)
        {
            if (environment.IsProduction())
                throw new InvalidOperationException("Auth:Mode=Disabled is a development-only bypass and is refused in the Production environment.");
            return new GatewayAuthOptions { Mode = mode };
        }

        static string? Setting(IConfiguration c, string name) => string.IsNullOrWhiteSpace(c[name]) ? null : c[name]!.Trim();
        var authority = Setting(configuration, "Auth:Jwt:Authority");
        var key = Setting(configuration, "Auth:Jwt:SymmetricKey");
        var audience = Setting(configuration, "Auth:Jwt:Audience");
        var issuer = Setting(configuration, "Auth:Jwt:Issuer");
        if (audience is null) throw new InvalidOperationException("Auth:Jwt:Audience is required: tokens issued for another service must not be accepted.");
        if ((authority is null) == (key is null)) throw new InvalidOperationException("Set exactly one of Auth:Jwt:Authority (OIDC discovery) or Auth:Jwt:SymmetricKey.");
        if (authority is not null && !(Uri.TryCreate(authority, UriKind.Absolute, out var uri) && uri.Scheme is "http" or "https"))
            throw new InvalidOperationException($"Auth:Jwt:Authority '{authority}' is not an http(s) URL.");
        if (key is not null && Encoding.UTF8.GetByteCount(key) < 32) throw new InvalidOperationException("Auth:Jwt:SymmetricKey must be at least 32 bytes.");
        if (key is not null && issuer is null) throw new InvalidOperationException("Auth:Jwt:Issuer is required with a symmetric key.");

        return new GatewayAuthOptions
        {
            Mode = mode,
            Authority = authority,
            Audience = audience,
            Issuer = issuer,
            SymmetricKey = key,
            RequireHttpsMetadata = !bool.TryParse(configuration["Auth:Jwt:RequireHttpsMetadata"], out var https) || https,
        };
    }

    public void Configure(JwtBearerOptions o)
    {
        o.MapInboundClaims = false;   // keep claim names as issued: "scope", "namespaces", "tenant"
        o.Authority = Authority;
        o.Audience = Audience;
        o.RequireHttpsMetadata = RequireHttpsMetadata;
        o.TokenValidationParameters = new TokenValidationParameters
        {
            ValidateAudience = true,
            ValidAudience = Audience,
            ValidateLifetime = true,
            RequireExpirationTime = true,
            ClockSkew = TimeSpan.FromSeconds(30),
            ValidateIssuerSigningKey = true,
            ValidAlgorithms = SymmetricKey is null ? null : [SecurityAlgorithms.HmacSha256],
            NameClaimType = "sub",
        };
        if (SymmetricKey is not null)
        {
            o.TokenValidationParameters.ValidateIssuer = true;
            o.TokenValidationParameters.ValidIssuer = Issuer;
            o.TokenValidationParameters.IssuerSigningKey = new SymmetricSecurityKey(Encoding.UTF8.GetBytes(SymmetricKey));
        }
    }
}
