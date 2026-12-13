using PolyTransit.Outbox;
using PolyTransit.Transport;
using System.Collections.Concurrent;

namespace PolyTransit.Outbox.Conformance;

/// <summary>One application's view of the outbox: both halves of a provider, bound to one scope of the same storage.</summary>
public sealed record OutboxProviderSession(string Scope, IOutboxStore Store, IOutboxWriter Writer);

/// <summary>A business transaction on the provider's primary database: the unit of work an enqueue must join.</summary>
public interface IOutboxUnitOfWork : IAsyncDisposable
{
    /// <summary>The provider's own transaction or session object, exactly what an application passes to <see cref="IMessageOutbox"/>.</summary>
    object Transaction { get; }

    /// <summary>Writes a business row (any table the harness owns) in this transaction.</summary>
    Task AddBusinessRowAsync(Guid id);

    Task CommitAsync();

    Task RollbackAsync();
}

/// <summary>
/// The provider hooks of the conformance suite (PT-716): database setup and cleanup, business transactions, scoped sessions and state inspection.
/// One harness is created per test and disposed after it; storage is shared between sessions so scopes can be compared.
/// </summary>
public interface IOutboxProviderHarness : IAsyncDisposable
{
    /// <summary>A store and writer for <paramref name="scope"/>, on the harness's database. Calling it twice for one scope returns an equivalent session.</summary>
    OutboxProviderSession OpenSession(string scope);

    /// <summary>Begins a business transaction on the primary database.</summary>
    Task<IOutboxUnitOfWork> BeginAsync();

    /// <summary>Begins a transaction on a <b>different</b> database or resource of the same technology, which an outbox on the primary database must not join; null only when <see cref="OtherResourceUnsupported"/> is set.</summary>
    Task<IOutboxUnitOfWork?> BeginOtherResourceAsync();

    /// <summary>Whether the committed business row exists.</summary>
    Task<bool> BusinessRowExistsAsync(Guid id);

    /// <summary>The persisted state of a message in any scope; null when there is no such message.</summary>
    Task<OutboxState?> GetStateAsync(Guid messageId);

    /// <summary>The persisted attempt count of a message; null when there is no such message.</summary>
    Task<int?> GetAttemptsAsync(Guid messageId);

    /// <summary>
    /// False for a provider that cannot guarantee write order per key (documented capability exception): the suite then requires it to reject ordering
    /// keys with <see cref="NotSupportedException"/> instead of ignoring them.
    /// </summary>
    bool SupportsOrderingKeys => true;

    /// <summary>
    /// True only when the technology cannot model a second resource (documented capability exception); the suite then skips the other-database check.
    /// Otherwise <see cref="BeginOtherResourceAsync"/> must return a transaction, or the test fails.
    /// </summary>
    bool OtherResourceUnsupported => false;

    /// <summary>Whether <paramref name="exception"/> is this provider's way of refusing a second write of the same message id. Other exceptions fail the conformance test.</summary>
    bool IsDuplicateRejection(Exception exception) => false;
}

/// <summary>A transport that records what the dispatcher hands it and can be told to fail. Stands in for the broker; the outbox never talks to a broker itself.</summary>
public sealed class ConformanceTransport : IMessageTransport, ICommandTransport
{
    public ConcurrentQueue<OutboundTransportMessage> Sent { get; } = new();

    /// <summary>Return an exception to fail the publish (given the message and its attempt number); null to confirm. <see cref="AlsoRecord"/> controls whether a failing publish still reached the "broker".</summary>
    public Func<OutboundTransportMessage, int, Exception?> Fail { get; set; } = (_, _) => null;

    /// <summary>When true a failing publish is still recorded as delivered (an unknown outcome: the broker got it, the confirm was lost).</summary>
    public bool AlsoRecord { get; set; }

    private readonly ConcurrentDictionary<string, int> _attempts = new();

    public int Calls;

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task PublishAsync(OutboundTransportMessage message, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref Calls);
        var attempt = _attempts.AddOrUpdate(message.Headers["x-message-id"], 1, (_, n) => n + 1);
        if (Fail(message, attempt) is { } failure)
        {
            if (AlsoRecord) Sent.Enqueue(message);
            throw failure;
        }
        Sent.Enqueue(message);
        return Task.CompletedTask;
    }

    public int Deliveries(Guid messageId) => Sent.Count(m => m.Headers["x-message-id"] == messageId.ToString());
}
