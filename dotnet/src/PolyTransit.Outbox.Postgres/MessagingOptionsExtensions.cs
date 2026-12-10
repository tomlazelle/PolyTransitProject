using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Outbox;
using PolyTransit.Outbox;

namespace PolyTransit.Outbox.Postgres;

public static class MessagingOptionsExtensions
{
    /// <summary>
    /// Adds the transactional outbox backed by PostgreSQL (docs/outbox.md): inject <see cref="IPostgresOutbox"/> to write messages in your
    /// transaction; a hosted dispatcher publishes them. The table is created on first use unless <paramref name="createSchema"/> is false.
    /// Message types are registered with <c>AddPublisher</c> / <c>AddCommandSender</c> as usual.
    /// </summary>
    public static MessagingOptions UseOutboxPostgres(
        this MessagingOptions options, string connectionString, Action<OutboxOptions>? configure = null, bool createSchema = true)
    {
        var outbox = new OutboxOptions();
        configure?.Invoke(outbox);
        return options.ConfigureServices(services =>
        {
            services.TryAddSingleton(_ => NpgsqlDataSource.Create(connectionString));
            services.TryAddSingleton(sp => new PostgresOutboxStore(sp.GetRequiredService<NpgsqlDataSource>(), createSchema));
            services.TryAddSingleton<IOutboxStore>(sp => sp.GetRequiredService<PostgresOutboxStore>());
            services.TryAddSingleton<IPostgresOutbox, PostgresOutbox>();
            services.TryAddSingleton(outbox);
            services.TryAddSingleton<OutboxBatchPublisher>();
            services.AddHostedService<OutboxDispatcher>();
        });
    }
}
