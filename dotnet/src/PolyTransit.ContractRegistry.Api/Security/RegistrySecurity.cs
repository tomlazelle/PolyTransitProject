using System.Security.Claims;
using System.Text;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.IdentityModel.Tokens;

namespace PolyTransit.ContractRegistry.Api.Security;

public enum AuthMode { Jwt, Disabled }

/// <summary>What a request needs. <c>Manage</c> implies both of the others, in every namespace.</summary>
public enum Permission { Read, Publish }

public sealed class RegistryAuthOptions
{
    public const string ReadScope = "contracts:read";
    public const string PublishScope = "contracts:publish";
    public const string ManageScope = "contracts:manage";
    public const string AllNamespaces = "*";

    public AuthMode Mode { get; private init; }
    public string? Authority { get; private init; }
    public string? Audience { get; private init; }
    public string? Issuer { get; private init; }
    public string? SymmetricKey { get; private init; }
    public bool RequireHttpsMetadata { get; private init; } = true;

    /// <summary>
    /// Reads and validates the <c>Auth</c> section. There is deliberately no default mode: an operator must choose, so a registry
    /// is never open by accident. <c>Disabled</c> is a development convenience and is refused in the Production environment.
    /// </summary>
    public static RegistryAuthOptions From(IConfiguration configuration, IHostEnvironment environment)
    {
        var raw = configuration["Auth:Mode"];
        if (string.IsNullOrWhiteSpace(raw))
            throw new InvalidOperationException(
                "Auth:Mode is not set. Use 'Jwt' (Auth:Jwt:Audience plus Auth:Jwt:Authority or Auth:Jwt:SymmetricKey) " +
                "or, for local development only, 'Disabled'. See docs/registry-security.md.");
        if (!Enum.TryParse<AuthMode>(raw, ignoreCase: true, out var mode) || !Enum.IsDefined(mode))
            throw new InvalidOperationException($"Auth:Mode is '{raw}'. Use 'Jwt' or 'Disabled'.");

        if (mode == AuthMode.Disabled)
        {
            if (environment.IsProduction())
                throw new InvalidOperationException(
                    "Auth:Mode=Disabled is a development-only bypass and is refused in the Production environment. " +
                    "Configure Auth:Mode=Jwt, or run with ASPNETCORE_ENVIRONMENT=Development.");
            return new RegistryAuthOptions { Mode = mode };
        }

        // Blank means absent everywhere below, so validation and mode selection always agree.
        static string? Setting(IConfiguration c, string name) => string.IsNullOrWhiteSpace(c[name]) ? null : c[name]!.Trim();
        var authority = Setting(configuration, "Auth:Jwt:Authority");
        var key = Setting(configuration, "Auth:Jwt:SymmetricKey");
        var audience = Setting(configuration, "Auth:Jwt:Audience");
        var issuer = Setting(configuration, "Auth:Jwt:Issuer");
        if (audience is null)
            throw new InvalidOperationException("Auth:Jwt:Audience is required: tokens issued for another service must not be accepted.");
        if ((authority is null) == (key is null))
            throw new InvalidOperationException("Set exactly one of Auth:Jwt:Authority (OIDC discovery) or Auth:Jwt:SymmetricKey.");
        if (authority is not null && !(Uri.TryCreate(authority, UriKind.Absolute, out var authorityUri) && authorityUri.Scheme is "http" or "https"))
            throw new InvalidOperationException($"Auth:Jwt:Authority '{authority}' is not an http(s) URL.");
        if (key is not null && Encoding.UTF8.GetByteCount(key) < 32)
            throw new InvalidOperationException("Auth:Jwt:SymmetricKey must be at least 32 bytes.");
        if (key is not null && issuer is null)
            throw new InvalidOperationException("Auth:Jwt:Issuer is required with a symmetric key.");

        return new RegistryAuthOptions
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
        o.MapInboundClaims = false; // keep claim names as issued: "scope", "namespaces"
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

public enum AccessDecision { Allowed, Forbidden }

/// <summary>Role and namespace checks for an authenticated caller. Disabled mode allows everything.</summary>
public sealed class RegistryAccess(RegistryAuthOptions options)
{
    public bool Enabled => options.Mode == AuthMode.Jwt;

    /// <summary>The namespace of <c>domain.message-name</c> is <c>domain</c>.</summary>
    public static string NamespaceOf(string contractName)
    {
        var dot = contractName.IndexOf('.');
        return dot > 0 ? contractName[..dot] : contractName;
    }

    public AccessDecision Check(ClaimsPrincipal user, Permission permission, string? contractName)
    {
        if (!Enabled) return AccessDecision.Allowed;
        var scopes = Values(user, "scope", "scp");
        if (scopes.Contains(RegistryAuthOptions.ManageScope)) return AccessDecision.Allowed;
        var needed = permission == Permission.Read ? RegistryAuthOptions.ReadScope : RegistryAuthOptions.PublishScope;
        if (!scopes.Contains(needed)) return AccessDecision.Forbidden;
        if (contractName is null) return AccessDecision.Allowed; // listing: filtered by NamespaceFilter
        return Namespaces(user).Allows(NamespaceOf(contractName)) ? AccessDecision.Allowed : AccessDecision.Forbidden;
    }

    /// <summary>Which namespaces the caller may read (for filtering lists). Null permission check is done by <see cref="Check"/>.</summary>
    public NamespaceSet Namespaces(ClaimsPrincipal user)
    {
        if (!Enabled || Values(user, "scope", "scp").Contains(RegistryAuthOptions.ManageScope)) return NamespaceSet.All;
        return new NamespaceSet(Values(user, "namespaces"));
    }

    private static HashSet<string> Values(ClaimsPrincipal user, params string[] types) =>
        user.Claims.Where(c => types.Contains(c.Type))
            .SelectMany(c => c.Value.Split(' ', StringSplitOptions.RemoveEmptyEntries)).ToHashSet(StringComparer.Ordinal);
}

public sealed class NamespaceSet(IEnumerable<string> values)
{
    private readonly HashSet<string> _values = values.ToHashSet(StringComparer.Ordinal);
    public static NamespaceSet All { get; } = new([RegistryAuthOptions.AllNamespaces]);
    public bool Allows(string ns) => _values.Contains(RegistryAuthOptions.AllNamespaces) || _values.Contains(ns);
}
