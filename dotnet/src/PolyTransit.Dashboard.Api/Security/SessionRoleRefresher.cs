using System.Globalization;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using PolyTransit.Dashboard.Api.Configuration;

namespace PolyTransit.Dashboard.Api.Security;

/// <summary>
/// Re-reads a signed-in user's roles from the identity provider at most every <c>RoleRefreshInterval</c>, so a role taken away stops working without waiting for the session to end.
/// Fails closed: if the roles cannot be confirmed (the provider is unreachable, the token was revoked, the subject differs, the role claim is nowhere to be found) the session ends and the user signs in again.
/// The session's own lifetime is never extended by a refresh. Requests of one session refresh one at a time, so a provider that rotates refresh tokens sees each token used once.
/// </summary>
public sealed class SessionRoleRefresher(DashboardOptions options, SessionStore store, IdentityProviderClient idp, TimeProvider clock, ILogger<SessionRoleRefresher> log)
{
    public const string CheckedKey = "dashboard.roles_checked";

    public async Task ValidateAsync(CookieValidatePrincipalContext context)
    {
        if (IsFresh(context.Properties)) return;
        var ct = context.HttpContext.RequestAborted;
        if (!context.Properties.Items.TryGetValue(SessionStore.KeyItem, out var key) || key is null) { await EndAsync(context, null); return; }

        var gate = store.GateFor(key);
        await gate.WaitAsync(ct);
        try
        {
            // Another request of this session may have refreshed while this one waited: use its result.
            var current = await store.RetrieveAsync(key);
            if (current is null) { await EndAsync(context, "the session no longer exists"); return; }
            if (IsFresh(current.Properties)) { context.ReplacePrincipal(current.Principal); return; }

            var subject = SessionIdentity.SubjectOf(current.Principal);
            var token = await idp.UsableAccessTokenAsync(current.Properties, ct);
            var info = token is null ? null : await idp.GetUserInfoAsync(token, ct);
            if (info is null || subject is null || info.Subject != subject) { await EndAsync(context, "the identity provider no longer vouches for the session"); return; }

            // The role claim is in user info, or, for a provider that keeps it out of there, in the ID token of a refresh-token grant. Nowhere: the roles cannot be confirmed.
            var values = info.RoleClaimValues ?? await idp.RoleValuesFromRefreshAsync(current.Properties, subject, ct);
            if (values is null) { await EndAsync(context, "the role claim could not be found"); return; }

            var principal = SessionIdentity.Create(info.Subject, info.Name, options.Auth.RolesFor(values));
            current.Properties.Items[CheckedKey] = clock.GetUtcNow().ToString("o", CultureInfo.InvariantCulture);
            // Written to the store directly: asking the cookie handler to renew would restart the session's lifetime at every refresh.
            await store.RenewAsync(key, new AuthenticationTicket(principal, current.Properties, DashboardAuthentication.CookieScheme));
            context.ReplacePrincipal(principal);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // The exception text can quote provider responses: log only its type.
            log.LogWarning("Role refresh failed ({ExceptionType}); the session was ended.", ex.GetType().Name);
            await EndAsync(context, null);
        }
        finally { gate.Release(); }
    }

    private bool IsFresh(AuthenticationProperties properties) =>
        properties.Items.TryGetValue(CheckedKey, out var raw)
        && DateTimeOffset.TryParse(raw, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var last)
        && clock.GetUtcNow() - last < options.Auth.RoleRefreshInterval;

    private async Task EndAsync(CookieValidatePrincipalContext context, string? reason)
    {
        if (reason is not null) log.LogInformation("Session ended: {Reason}.", reason);
        context.RejectPrincipal();
        await context.HttpContext.SignOutAsync(DashboardAuthentication.CookieScheme);
    }
}
