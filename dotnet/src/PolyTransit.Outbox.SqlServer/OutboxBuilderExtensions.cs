using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.Client.Outbox;
using PolyTransit.Outbox;

namespace PolyTransit.Outbox.SqlServer;

public static class OutboxBuilderExtensions
{
    /// <summary>
    /// Chooses SQL Server as the outbox storage provider (docs/outbox.md, ADR 014): <c>o.UseOutbox(b =&gt; b.UseSqlServer(connectionString))</c>. Inject
    /// <see cref="IMessageOutbox"/> and pass your <see cref="Microsoft.Data.SqlClient.SqlTransaction"/> to write messages in your own transaction; a hosted
    /// dispatcher publishes them.
    /// </summary>
    /// <param name="outbox">The outbox builder passed to <c>UseOutbox</c>.</param>
    /// <param name="connectionString">The database that holds your business tables (the dispatcher reads the outbox table from it).</param>
    /// <param name="createSchema">Create the table on first use. Set false in production and apply <c>docs/outbox-sqlserver.sql</c> as a migration instead.</param>
    /// <param name="scope">Names this application's outbox when several share one database (ADR 014). The default scope is the single-outbox behaviour.</param>
    /// <param name="verifyDatabase">Refuse a transaction on a database with a different name than the outbox's (the rows would never be dispatched). Set false when your application reaches the database under another name.</param>
    public static OutboxBuilder UseSqlServer(this OutboxBuilder outbox, string connectionString, bool createSchema = true, string scope = OutboxScopes.Default, bool verifyDatabase = true)
    {
        ArgumentException.ThrowIfNullOrEmpty(connectionString);
        outbox.Services.TryAddSingleton(_ => new SqlServerOutboxStore(connectionString, createSchema, scope, verifyDatabase));
        outbox.UseProvider(sp => sp.GetRequiredService<SqlServerOutboxStore>(), sp => new SqlServerOutboxWriter(sp.GetRequiredService<SqlServerOutboxStore>()));
        return outbox;
    }
}
