using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using MongoDB.Driver;
using PolyTransit.Client.Outbox;
using PolyTransit.Outbox;

namespace PolyTransit.Outbox.MongoDb;

public static class OutboxBuilderExtensions
{
    /// <summary>
    /// Chooses MongoDB as the outbox storage provider (docs/outbox.md, ADR 014): <c>o.UseOutbox(b =&gt; b.UseMongoDb(connectionString, "mydb"))</c>. Inject
    /// <see cref="IMessageOutbox"/> and pass your <see cref="IClientSessionHandle"/> (inside a transaction) to write messages with your business data; a hosted
    /// dispatcher publishes them. The deployment must support multi-document transactions (replica set or sharded cluster); the host fails to start otherwise.
    /// </summary>
    /// <param name="outbox">The outbox builder passed to <c>UseOutbox</c>.</param>
    /// <param name="connectionString">The deployment that holds your business collections.</param>
    /// <param name="database">The database for the outbox collections (normally the business database).</param>
    /// <param name="createSchema">Create the collections and indexes at start. Set false when your deployment tooling creates them (see docs/outbox.md).</param>
    /// <param name="scope">Names this application's outbox when several share one database (ADR 014).</param>
    public static OutboxBuilder UseMongoDb(this OutboxBuilder outbox, string connectionString, string database, bool createSchema = true, string scope = OutboxScopes.Default)
    {
        ArgumentException.ThrowIfNullOrEmpty(connectionString);
        outbox.Services.AddKeyedSingleton<IMongoClient>(DataSourceKey, (_, _) => new MongoClient(connectionString));
        return outbox.UseMongoDbCore(database, createSchema, scope);
    }

    /// <summary>The same with an existing client (its pool and settings). Sessions you pass must come from a client for the same deployment.</summary>
    public static OutboxBuilder UseMongoDb(this OutboxBuilder outbox, IMongoClient client, string database, bool createSchema = true, string scope = OutboxScopes.Default)
    {
        ArgumentNullException.ThrowIfNull(client);
        outbox.Services.AddKeyedSingleton(DataSourceKey, client);
        return outbox.UseMongoDbCore(database, createSchema, scope);
    }

    internal const string DataSourceKey = "polytransit.outbox";

    private static OutboxBuilder UseMongoDbCore(this OutboxBuilder outbox, string database, bool createSchema, string scope)
    {
        outbox.Services.TryAddSingleton(sp => new MongoDbOutboxStore(sp.GetRequiredKeyedService<IMongoClient>(DataSourceKey), database, createSchema, scope));
        outbox.UseProvider(sp => sp.GetRequiredService<MongoDbOutboxStore>(), sp => new MongoDbOutboxWriter(sp.GetRequiredService<MongoDbOutboxStore>()));
        outbox.Services.AddHostedService(sp => new DeploymentCheck(sp.GetRequiredService<MongoDbOutboxStore>()));   // fail fast at start, not at the first enqueue
        return outbox;
    }

    private sealed class DeploymentCheck(MongoDbOutboxStore store) : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken) => store.EnsureReadyAsync(cancellationToken);

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
