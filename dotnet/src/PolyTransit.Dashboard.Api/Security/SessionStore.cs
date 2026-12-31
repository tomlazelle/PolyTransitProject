using System.Collections.Concurrent;
using System.Security.Cryptography;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;

namespace PolyTransit.Dashboard.Api.Security;

/// <summary>
/// The server-side session: the browser's cookie holds only a random key, and the ticket (identity, roles, ID, access and refresh tokens) stays here, so no token ever reaches the browser.
/// In memory, for one instance: a restart signs everyone out (the first release; a shared store is a later slice). Tickets expire at the absolute lifetime the cookie options set.
/// </summary>
public sealed class SessionStore(TimeProvider clock) : ITicketStore
{
    /// <summary>The ticket's own session key, kept in its properties so a request that only has the ticket can find its place in the store.</summary>
    public const string KeyItem = "dashboard.session_key";

    private readonly ConcurrentDictionary<string, AuthenticationTicket> _tickets = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _gates = new(StringComparer.Ordinal);
    private int _sinceSweep;

    public int Count => _tickets.Count;

    public Task<string> StoreAsync(AuthenticationTicket ticket)
    {
        Sweep();
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32)).Replace('+', '-').Replace('/', '_').TrimEnd('=');
        ticket.Properties.Items[KeyItem] = key;
        _tickets[key] = ticket;
        return Task.FromResult(key);
    }

    public Task RenewAsync(string key, AuthenticationTicket ticket)
    {
        // Only a session that still exists is renewed: a removed one stays removed.
        if (_tickets.ContainsKey(key))
        {
            ticket.Properties.Items[KeyItem] = key;
            _tickets[key] = ticket;
        }
        return Task.CompletedTask;
    }

    public Task<AuthenticationTicket?> RetrieveAsync(string key)
    {
        if (!_tickets.TryGetValue(key, out var ticket)) return Task.FromResult<AuthenticationTicket?>(null);
        if (IsExpired(ticket)) { Drop(key); return Task.FromResult<AuthenticationTicket?>(null); }
        return Task.FromResult<AuthenticationTicket?>(ticket);
    }

    public Task RemoveAsync(string key)
    {
        Drop(key);
        return Task.CompletedTask;
    }

    /// <summary>One lock per session, so the requests of one browser refresh its tokens one at a time (a provider that rotates refresh tokens refuses a second use).</summary>
    public SemaphoreSlim GateFor(string key) => _gates.GetOrAdd(key, _ => new SemaphoreSlim(1, 1));

    private void Drop(string key)
    {
        _tickets.TryRemove(key, out _);
        _gates.TryRemove(key, out _);
    }

    private bool IsExpired(AuthenticationTicket ticket) => ticket.Properties.ExpiresUtc is { } expires && expires <= clock.GetUtcNow();

    /// <summary>Drops expired tickets every so often, so an abandoned session does not stay in memory.</summary>
    private void Sweep()
    {
        if (Interlocked.Increment(ref _sinceSweep) < 100) return;
        Interlocked.Exchange(ref _sinceSweep, 0);
        foreach (var (key, ticket) in _tickets)
            if (IsExpired(ticket)) Drop(key);
    }
}
