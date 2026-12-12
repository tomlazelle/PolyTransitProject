using Microsoft.Data.SqlClient;
using PolyTransit.Outbox;

namespace PolyTransit.Outbox.SqlServer;

/// <summary>Writes outbox rows inside the caller's <see cref="SqlTransaction"/> (the same connection as the business writes).</summary>
public sealed class SqlServerOutboxWriter(SqlServerOutboxStore store) : IOutboxWriter
{
    public string Provider => "sqlserver";

    public string Scope => store.Scope;

    public bool CanJoin(object transaction) =>
        transaction is SqlTransaction tx && (tx.Connection is not { } connection || store.IsSameDatabase(connection));   // a completed one is still the right type

    public Task WriteAsync(object transaction, NewOutboxEntry entry, CancellationToken cancellationToken)
    {
        if (transaction is not SqlTransaction tx) throw new OutboxTransactionMismatchException(Provider, transaction?.GetType());
        if (tx.Connection is { } connection && !store.IsSameDatabase(connection)) throw new OutboxTransactionMismatchException(Provider, transaction.GetType());
        if (tx.Connection is null) throw new InvalidOperationException("The transaction has already been committed, rolled back or disposed; enqueue before completing it.");
        return store.InsertAsync(tx, entry, cancellationToken);
    }
}
