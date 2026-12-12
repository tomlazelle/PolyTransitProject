using MongoDB.Driver;
using PolyTransit.Outbox;

namespace PolyTransit.Outbox.MongoDb;

/// <summary>Writes outbox documents with the caller's <see cref="IClientSessionHandle"/>, inside its transaction, on the session's own client.</summary>
public sealed class MongoDbOutboxWriter(MongoDbOutboxStore store) : IOutboxWriter
{
    public string Provider => "mongodb";

    public string Scope => store.Scope;

    public bool CanJoin(object transaction) => transaction is IClientSessionHandle session && store.IsSameDeployment(session.Client);

    public Task WriteAsync(object transaction, NewOutboxEntry entry, CancellationToken cancellationToken)
    {
        if (transaction is not IClientSessionHandle session || !store.IsSameDeployment(session.Client))
            throw new OutboxTransactionMismatchException(Provider, transaction?.GetType());
        return store.InsertAsync(session, entry, cancellationToken);
    }
}
