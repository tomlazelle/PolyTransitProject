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
    /// Adds the transactional outbox backed by PostgreSQL (docs/outbox.md): inject <see cref="IMessageOutbox"/> (or <see cref="IPostgresOutbox"/>, which takes an
    /// <see cref="NpgsqlTransaction"/> directly) to write messages in your transaction; a hosted dispatcher publishes them. The table is created on first use
    /// unless <paramref name="createSchema"/> is false. Pass a <paramref name="scope"/> (ADR 014) when several applications share the database, so each
    /// dispatches only its own messages. Message types are registered with <c>AddPublisher</c> / <c>AddCommandSender</c> as usual.
    /// </summary>
    public static MessagingOptions UseOutboxPostgres(
        this MessagingOptions options, string connectionString, Action<OutboxOptions>? configure = null, bool createSchema = true, string scope = OutboxScopes.Default) =>
        options.UseOutbox(outbox =>
        {
            outbox.Services.TryAddSingleton(_ => NpgsqlDataSource.Create(connectionString));
            outbox.Services.TryAddSingleton(sp => new PostgresOutboxStore(sp.GetRequiredService<NpgsqlDataSource>(), createSchema, scope));
            outbox.UseProvider(sp => sp.GetRequiredService<PostgresOutboxStore>(), sp => new PostgresOutboxWriter(sp.GetRequiredService<PostgresOutboxStore>()));
            outbox.Services.TryAddSingleton<IPostgresOutbox, PostgresOutbox>();
        }, configure);
}
