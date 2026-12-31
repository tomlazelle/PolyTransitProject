using System.Collections.Concurrent;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>
/// A minimal OpenID Connect provider (discovery, keys, authorize, token, user info) on a real loopback port, so the dashboard's real sign-in, PKCE check, token handling and role refresh run end to end.
/// It signs the user in without a login page: whoever <see cref="Groups"/> and <see cref="Subject"/> describe is "logged in".
/// </summary>
public sealed class FakeIdp : IAsyncDisposable
{
    public const string ClientId = "dashboard";
    public const string ClientSecret = "test-client-secret-value";

    private readonly WebApplication _app;
    private readonly RSA _rsa = RSA.Create(2048);
    private readonly SigningCredentials _signing;
    private readonly ConcurrentDictionary<string, (string Challenge, string Nonce, string Redirect)> _codes = new();
    private readonly ConcurrentDictionary<string, bool> _refreshTokens = new();
    private readonly ConcurrentDictionary<string, bool> _accessTokens = new();

    public string Authority { get; private set; } = "";
    public string Subject { get; set; } = "user-1";
    public string Name { get; set; } = "Ada Operator";
    public List<string> Groups { get; set; } = ["ops-viewers"];
    public bool GroupsInIdToken { get; set; } = true;
    public bool GroupsInUserInfo { get; set; } = true;
    public bool GroupsAsOneString { get; set; }   // a provider that sends "a b" instead of ["a","b"]
    public bool RotateRefreshTokens { get; set; }
    public int TokenLifetimeSeconds { get; set; } = 3600;
    public bool DenyNextAuthorize { get; set; }
    public bool RevokeAll { get; set; }
    public string? LastAccessToken { get; private set; }
    public string? LastIdToken { get; private set; }
    public string? LastRefreshToken { get; private set; }
    public int RefreshGrants { get; private set; }
    public int UserInfoCalls { get; private set; }

    private FakeIdp()
    {
        _signing = new SigningCredentials(new RsaSecurityKey(_rsa) { KeyId = "k1" }, SecurityAlgorithms.RsaSha256);
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0));
        _app = builder.Build();
    }

    public static async Task<FakeIdp> StartAsync()
    {
        var idp = new FakeIdp();
        idp.Map();
        await idp._app.StartAsync();
        idp.Authority = idp._app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First().TrimEnd('/');
        return idp;
    }

    private void Map()
    {
        _app.MapGet("/.well-known/openid-configuration", () => Results.Json(new Dictionary<string, object>
        {
            ["issuer"] = Authority, ["authorization_endpoint"] = Authority + "/authorize", ["token_endpoint"] = Authority + "/token",
            ["userinfo_endpoint"] = Authority + "/userinfo", ["jwks_uri"] = Authority + "/jwks",
            ["response_types_supported"] = new[] { "code" }, ["subject_types_supported"] = new[] { "public" },
            ["id_token_signing_alg_values_supported"] = new[] { "RS256" }, ["code_challenge_methods_supported"] = new[] { "S256" },
        }));

        _app.MapGet("/jwks", () =>
        {
            var p = _rsa.ExportParameters(false);
            return Results.Json(new { keys = new[] { new { kty = "RSA", use = "sig", alg = "RS256", kid = "k1", n = Base64UrlEncoder.Encode(p.Modulus), e = Base64UrlEncoder.Encode(p.Exponent) } } });
        });

        _app.MapGet("/authorize", (HttpContext c) =>
        {
            var q = c.Request.Query;
            var redirect = q["redirect_uri"].ToString();
            var state = q["state"].ToString();
            if (DenyNextAuthorize) { DenyNextAuthorize = false; return Results.Redirect($"{redirect}?error=access_denied&state={Uri.EscapeDataString(state)}"); }
            if (q["code_challenge_method"] != "S256" || string.IsNullOrEmpty(q["code_challenge"])) return Results.BadRequest("PKCE is required");
            var code = Convert.ToHexString(RandomNumberGenerator.GetBytes(16));
            _codes[code] = (q["code_challenge"].ToString(), q["nonce"].ToString(), redirect);
            return Results.Redirect($"{redirect}?code={code}&state={Uri.EscapeDataString(state)}");
        });

        _app.MapPost("/token", async (HttpContext c) =>
        {
            var form = await c.Request.ReadFormAsync();
            if (form["client_id"] != ClientId || form["client_secret"] != ClientSecret) return Results.Json(new { error = "invalid_client" }, statusCode: 401);
            string nonce = "";
            if (form["grant_type"] == "authorization_code")
            {
                if (!_codes.TryRemove(form["code"].ToString(), out var issued) || issued.Redirect != form["redirect_uri"]) return Results.Json(new { error = "invalid_grant" }, statusCode: 400);
                var expected = Base64UrlEncoder.Encode(SHA256.HashData(Encoding.ASCII.GetBytes(form["code_verifier"].ToString())));
                if (expected != issued.Challenge) return Results.Json(new { error = "invalid_grant", error_description = "PKCE verifier mismatch" }, statusCode: 400);
                nonce = issued.Nonce;
            }
            else if (form["grant_type"] == "refresh_token")
            {
                // A provider that rotates refresh tokens accepts each one once; a second use is refused.
                var presented = form["refresh_token"].ToString();
                var known = RotateRefreshTokens ? _refreshTokens.TryRemove(presented, out _) : _refreshTokens.ContainsKey(presented);
                if (RevokeAll || !known) return Results.Json(new { error = "invalid_grant" }, statusCode: 400);
                RefreshGrants++;
            }
            else return Results.Json(new { error = "unsupported_grant_type" }, statusCode: 400);

            var access = "at-" + Convert.ToHexString(RandomNumberGenerator.GetBytes(16));
            var refresh = "rt-" + Convert.ToHexString(RandomNumberGenerator.GetBytes(16));
            _accessTokens[access] = true;
            _refreshTokens[refresh] = true;
            var claims = new Dictionary<string, object> { ["sub"] = Subject, ["name"] = Name, ["nonce"] = nonce };
            if (GroupsInIdToken) claims["groups"] = GroupsAsOneString ? string.Join(' ', Groups) : Groups.ToArray();
            var idToken = new JsonWebTokenHandler().CreateToken(new SecurityTokenDescriptor
            {
                Issuer = Authority, Audience = ClientId, Claims = claims, SigningCredentials = _signing, Expires = DateTime.UtcNow.AddMinutes(5),
            });
            LastAccessToken = access; LastIdToken = idToken; LastRefreshToken = refresh;
            return Results.Json(new { access_token = access, token_type = "Bearer", expires_in = TokenLifetimeSeconds, refresh_token = refresh, id_token = idToken });
        });

        _app.MapGet("/userinfo", (HttpContext c) =>
        {
            UserInfoCalls++;
            var auth = c.Request.Headers.Authorization.ToString();
            if (RevokeAll || !auth.StartsWith("Bearer ") || !_accessTokens.ContainsKey(auth["Bearer ".Length..])) return Results.StatusCode(401);
            var info = new Dictionary<string, object> { ["sub"] = Subject, ["name"] = Name };
            if (GroupsInUserInfo) info["groups"] = Groups.ToArray();
            return Results.Json(info);
        });
    }

    public async ValueTask DisposeAsync()
    {
        await _app.StopAsync();
        await _app.DisposeAsync();
        _rsa.Dispose();
    }
}
