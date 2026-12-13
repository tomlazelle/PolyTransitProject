using PolyTransit.Outbox;
using Raven.Client.Documents.Session;

namespace PolyTransit.Outbox.RavenDb;

/// <summary>
/// Writes the outbox document through the caller's <see cref="IAsyncDocumentSession"/>: it is saved by the same <c>SaveChangesAsync</c> (one RavenDB transaction)
/// as the business documents in that session. Nothing is written until the application saves the session.
/// </summary>
public sealed class RavenDbOutboxWriter(RavenDbOutboxStore store) : IOutboxWriter
{
    public string Provider => "ravendb";

    public string Scope => store.Scope;

    public bool CanJoin(object transaction) => transaction is IAsyncDocumentSession session && store.CanJoin(session);

    public Task WriteAsync(object transaction, NewOutboxEntry entry, CancellationToken cancellationToken)
    {
        if (transaction is not IAsyncDocumentSession session || !store.CanJoin(session))
            throw new OutboxTransactionMismatchException(Provider, transaction?.GetType());
        return store.StageAsync(session, entry, cancellationToken);
    }
}
