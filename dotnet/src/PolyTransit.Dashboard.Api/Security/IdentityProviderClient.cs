using System.Globalization;
using System.Net.Http.Headers;
using System.Text.Json;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.OpenIdConnect;
using Microsoft.Extensions.Options;
using PolyTransit.Dashboard.Api.Configuration;

namespace PolyTransit.Dashboard.Api.Security;

/// <summary>What the identity provider says about a signed-in user right now.</summary>
/// <param name="RoleClaimValues">The provider values of the role claim, or null when user info does not carry that claim at all (an empty list means "no roles").</param>
public sealed record UserInfo(string Subject, string? Name, IReadOnlyList<string>? RoleClaimValues);

/// <summary>
/// The server's own calls to the identity provider (user info, token refresh), made with the session's tokens, which never leave the server. Any failure is a refusal: a session whose roles cannot be confirmed ends.
/// </summary>
public sealed class IdentityProviderClient(DashboardOptions options, IOptionsMonitor<OpenIdConnectOptions> oidc, TimeProvider clock)
{
    private const string AccessToken = "access_token";
    private const string RefreshToken = "refresh_token";
    private const string ExpiresAt = "expires_at";

    private OpenIdConnectOptions Options => oidc.Get(OpenIdConnectDefaults.AuthenticationScheme);

    public async Task<UserInfo?> GetUserInfoAsync(string accessToken, CancellationToken ct)
    {
        var config = await Options.ConfigurationManager!.GetConfigurationAsync(ct);
        if (string.IsNullOrEmpty(config.UserInfoEndpoint)) return null;
        using var request = new HttpRequestMessage(HttpMethod.Get, config.UserInfoEndpoint);
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", accessToken);
        using var response = await Options.Backchannel.SendAsync(request, ct);
        if (!response.IsSuccessStatusCode) return null;
        using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync(ct));
        var root = doc.RootElement;
        if (!root.TryGetProperty("sub", out var sub) || sub.GetString() is not { Length: > 0 } subject) return null;
        var name = root.TryGetProperty("name", out var n) ? n.GetString() : null;
        List<string>? values = null;
        if (root.TryGetProperty(options.Auth.RoleClaim, out var claim))
        {
            values = [];
            if (claim.ValueKind == JsonValueKind.Array) values.AddRange(claim.EnumerateArray().Where(e => e.ValueKind == JsonValueKind.String).Select(e => e.GetString()!));
            else if (claim.ValueKind == JsonValueKind.String) values.AddRange(claim.GetString()!.Split(' ', StringSplitOptions.RemoveEmptyEntries));
        }
        return new UserInfo(subject, name, values);
    }

    /// <summary>
    /// An access token that is good for the next call: the stored one, or, when it is about to expire, a fresh one from the refresh token. Null when there is none and none can be had.
    /// The new tokens are written back to the session's properties.
    /// </summary>
    public async Task<string?> UsableAccessTokenAsync(AuthenticationProperties properties, CancellationToken ct)
    {
        var token = properties.GetTokenValue(AccessToken);
        var expires = DateTimeOffset.TryParse(properties.GetTokenValue(ExpiresAt), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var at) ? at : (DateTimeOffset?)null;
        if (token is not null && (expires is null || expires > clock.GetUtcNow().AddSeconds(30))) return token;

        return (await RefreshAsync(properties, ct))?.AccessToken;
    }

    /// <summary>
    /// The role claim as the provider's token endpoint states it in the ID token of a refresh-token grant: for a provider whose user-info endpoint does not carry the claim. Null when the grant fails, the
    /// ID token is absent, is for another subject, or does not carry the claim. The token comes straight from the token endpoint over TLS, which the OpenID Connect specification accepts without a signature check.
    /// </summary>
    public async Task<IReadOnlyList<string>?> RoleValuesFromRefreshAsync(AuthenticationProperties properties, string expectedSubject, CancellationToken ct)
    {
        var tokens = await RefreshAsync(properties, ct);
        if (tokens?.IdToken is not { Length: > 0 } idToken) return null;
        var jwt = new Microsoft.IdentityModel.JsonWebTokens.JsonWebTokenHandler().ReadJsonWebToken(idToken);
        if (jwt.Subject != expectedSubject) return null;
        var values = SessionIdentity.SplitClaimValues(jwt.Claims.Where(c => c.Type == options.Auth.RoleClaim).Select(c => c.Value));
        return values.Count == 0 ? null : values;
    }

    private async Task<(string AccessToken, string? IdToken)?> RefreshAsync(AuthenticationProperties properties, CancellationToken ct)
    {
        if (properties.GetTokenValue(RefreshToken) is not { Length: > 0 } refresh) return null;
        var config = await Options.ConfigurationManager!.GetConfigurationAsync(ct);
        using var request = new HttpRequestMessage(HttpMethod.Post, config.TokenEndpoint)
        {
            Content = new FormUrlEncodedContent(new Dictionary<string, string>
            {
                ["grant_type"] = "refresh_token", ["refresh_token"] = refresh, ["client_id"] = options.Auth.ClientId, ["client_secret"] = options.Auth.ClientSecret,
            }),
        };
        using var response = await Options.Backchannel.SendAsync(request, ct);
        if (!response.IsSuccessStatusCode) return null;
        using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync(ct));
        var root = doc.RootElement;
        if (!root.TryGetProperty(AccessToken, out var access) || access.GetString() is not { Length: > 0 } fresh) return null;
        properties.UpdateTokenValue(AccessToken, fresh);
        if (root.TryGetProperty(RefreshToken, out var newRefresh) && newRefresh.GetString() is { Length: > 0 } nr) properties.UpdateTokenValue(RefreshToken, nr);
        // Some providers send expires_in as a string; with none, assume a short life so the next refresh is soon but not on every request.
        var seconds = root.TryGetProperty("expires_in", out var life) && (life.ValueKind == JsonValueKind.Number ? life.TryGetInt32(out var n) : int.TryParse(life.GetString(), CultureInfo.InvariantCulture, out n)) && n > 0 ? n : 300;
        properties.UpdateTokenValue(ExpiresAt, clock.GetUtcNow().AddSeconds(seconds).ToString("o", CultureInfo.InvariantCulture));
        return (fresh, root.TryGetProperty("id_token", out var id) ? id.GetString() : null);
    }
}
