using Npgsql;
using PolyTransit.Outbox;

namespace PolyTransit.Outbox.Postgres;

/// <summary>Writes outbox rows inside the caller's <see cref="NpgsqlTransaction"/>.</summary>
public sealed class PostgresOutboxWriter(PostgresOutboxStore store) : IOutboxWriter
{
    public string Provider => "postgres";

    public string Scope => store.Scope;

    public bool CanJoin(object transaction) =>
        transaction is NpgsqlTransaction tx && (tx.Connection is not { } connection || store.IsSameDatabase(connection));   // a completed one is still the right type

    public Task WriteAsync(object transaction, NewOutboxEntry entry, CancellationToken cancellationToken)
    {
        if (transaction is not NpgsqlTransaction tx) throw new OutboxTransactionMismatchException(Provider, transaction?.GetType());
        if (tx.Connection is { } connection && !store.IsSameDatabase(connection)) throw new OutboxTransactionMismatchException(Provider, transaction.GetType());
        if (tx.Connection is null) throw new InvalidOperationException("The transaction has already been committed, rolled back or disposed; enqueue before completing it.");
        return store.InsertAsync(tx, entry, cancellationToken);
    }
}
