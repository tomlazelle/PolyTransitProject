using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Outbox;
using PolyTransit.Outbox;

namespace PolyTransit.Outbox.Postgres;

public static class MessagingOptionsExtensions
{
    // A data source of its own (keyed), so another NpgsqlDataSource the application registered can never shadow the one chosen here.
    internal const string DataSourceKey = "polytransit.outbox";

    /// <summary>
    /// Chooses PostgreSQL as the outbox storage provider (docs/outbox.md, ADR 014): <c>o.UseOutbox(b =&gt; b.UsePostgres(connectionString))</c>. Inject
    /// <see cref="IMessageOutbox"/> and pass your <see cref="NpgsqlTransaction"/> to write messages in your own transaction; a hosted dispatcher publishes them.
    /// </summary>
    /// <param name="outbox">The outbox builder passed to <c>UseOutbox</c>.</param>
    /// <param name="connectionString">The database that holds your business tables.</param>
    /// <param name="createSchema">Create or upgrade the table on first use. Set false in production and apply <c>docs/outbox-postgres.sql</c> as a migration instead.</param>
    /// <param name="verifyDatabase">Refuse a transaction on a database with a different name than the outbox's (the rows would never be dispatched). Set false when your application reaches the database under another name, such as a pooler alias.</param>
    /// <param name="scope">Names this application's outbox when several share one database (ADR 014). The default scope is the pre-scope behaviour.</param>
    public static OutboxBuilder UsePostgres(this OutboxBuilder outbox, string connectionString, bool createSchema = true, string scope = OutboxScopes.Default, bool verifyDatabase = true)
    {
        ArgumentException.ThrowIfNullOrEmpty(connectionString);
        outbox.Services.AddKeyedSingleton(DataSourceKey, (_, _) => NpgsqlDataSource.Create(connectionString));   // owned: disposed with the container
        return outbox.UsePostgresCore(createSchema, scope, verifyDatabase);
    }

    /// <summary>
    /// <see cref="UsePostgres(OutboxBuilder, string, bool, string, bool)"/> using the application's existing <see cref="NpgsqlDataSource"/> (its pool, type mappings and
    /// credentials). The data source must point at the same database as your business tables, or there is no atomicity.
    /// </summary>
    public static OutboxBuilder UsePostgres(this OutboxBuilder outbox, NpgsqlDataSource dataSource, bool createSchema = true, string scope = OutboxScopes.Default, bool verifyDatabase = true)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        outbox.Services.AddKeyedSingleton(DataSourceKey, dataSource);   // the caller's: not disposed here
        return outbox.UsePostgresCore(createSchema, scope, verifyDatabase);
    }

    private static OutboxBuilder UsePostgresCore(this OutboxBuilder outbox, bool createSchema, string scope, bool verifyDatabase)
    {
        outbox.Services.TryAddSingleton(sp => new PostgresOutboxStore(sp.GetRequiredKeyedService<NpgsqlDataSource>(DataSourceKey), createSchema, scope, verifyDatabase));
        outbox.UseProvider(sp => sp.GetRequiredService<PostgresOutboxStore>(), sp => new PostgresOutboxWriter(sp.GetRequiredService<PostgresOutboxStore>()));
        if (outbox.Options.Mode != OutboxMode.DispatcherOnly) outbox.Services.TryAddSingleton<IPostgresOutbox, PostgresOutbox>();   // a worker has no message types to write
        return outbox;
    }

    /// <summary>
    /// Backwards-compatible registration, equivalent to <c>UseOutbox(b =&gt; b.UsePostgres(...), configure)</c>. Prefer the latter in new code; this overload is kept
    /// so existing applications need no change.
    /// </summary>
    public static MessagingOptions UseOutboxPostgres(
        this MessagingOptions options, string connectionString, Action<OutboxOptions>? configure = null, bool createSchema = true, string scope = OutboxScopes.Default, bool verifyDatabase = true)
    {
        ArgumentException.ThrowIfNullOrEmpty(connectionString);   // at the call site, not later inside the options pipeline
        return options.UseOutbox(outbox => outbox.UsePostgres(connectionString, createSchema, scope, verifyDatabase), configure);
    }
}
