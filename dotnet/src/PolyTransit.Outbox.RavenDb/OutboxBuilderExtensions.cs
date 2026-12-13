using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using PolyTransit.Client.Outbox;
using PolyTransit.Outbox;
using Raven.Client.Documents;
using Raven.Client.Documents.Session;

namespace PolyTransit.Outbox.RavenDb;

public static class OutboxBuilderExtensions
{
    /// <summary>
    /// Chooses RavenDB as the outbox storage provider (docs/outbox.md, ADR 014): <c>o.UseOutbox(b =&gt; b.UseRavenDb(documentStore))</c>. Inject
    /// <see cref="IMessageOutbox"/> and pass your <see cref="IAsyncDocumentSession"/> to write messages with your business documents; they commit with that
    /// session's <c>SaveChangesAsync</c>. A hosted dispatcher publishes them. The store's database must exist; the host fails to start otherwise.
    /// </summary>
    /// <param name="outbox">The outbox builder passed to <c>UseOutbox</c>.</param>
    /// <param name="store">Your initialized <see cref="IDocumentStore"/> (its <c>Database</c> holds the business documents and the outbox). Not disposed by the outbox.</param>
    /// <param name="createSchema">Create the index at start. Set false when your deployment tooling creates it (see docs/outbox.md).</param>
    /// <param name="scope">Names this application's outbox when several share one database (ADR 014). RavenDB ids are case-insensitive, so scopes must differ by more than case.</param>
    /// <param name="clusterWide">Run the dispatcher's own sessions as cluster-wide transactions (atomic guards). Set it when your writers use <c>TransactionMode.ClusterWide</c> sessions, so claims and key updates take part in the same guards.</param>
    public static OutboxBuilder UseRavenDb(this OutboxBuilder outbox, IDocumentStore store, bool createSchema = true, string scope = OutboxScopes.Default, bool clusterWide = false)
    {
        ArgumentNullException.ThrowIfNull(store);
        outbox.Services.AddKeyedSingleton(DataSourceKey, store);
        return outbox.UseRavenDbCore(createSchema, scope, clusterWide);
    }

    /// <summary>The same, letting the outbox open its own store (disposed with the host) for <paramref name="urls"/> and <paramref name="database"/>. It has no certificate or conventions, so it works against unsecured servers only; for a secured cluster build your own <see cref="IDocumentStore"/> and use the overload above. Sessions you pass must come from a store for the same database.</summary>
    public static OutboxBuilder UseRavenDb(this OutboxBuilder outbox, string[] urls, string database, bool createSchema = true, string scope = OutboxScopes.Default, bool clusterWide = false)
    {
        ArgumentNullException.ThrowIfNull(urls);
        ArgumentException.ThrowIfNullOrEmpty(database);
        outbox.Services.AddKeyedSingleton<IDocumentStore>(DataSourceKey, (_, _) => new DocumentStore { Urls = urls, Database = database }.Initialize());
        return outbox.UseRavenDbCore(createSchema, scope, clusterWide);
    }

    internal const string DataSourceKey = "polytransit.outbox";

    private static OutboxBuilder UseRavenDbCore(this OutboxBuilder outbox, bool createSchema, string scope, bool clusterWide)
    {
        outbox.Services.TryAddSingleton(sp => new RavenDbOutboxStore(sp.GetRequiredKeyedService<IDocumentStore>(DataSourceKey), createSchema, scope, clusterWide));
        outbox.UseProvider(sp => sp.GetRequiredService<RavenDbOutboxStore>(), sp => new RavenDbOutboxWriter(sp.GetRequiredService<RavenDbOutboxStore>()));
        outbox.Services.AddHostedService(sp => new DatabaseCheck(sp.GetRequiredService<RavenDbOutboxStore>()));   // fail fast at start, not at the first enqueue
        return outbox;
    }

    private sealed class DatabaseCheck(RavenDbOutboxStore store) : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken) => store.EnsureReadyAsync(cancellationToken);

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
