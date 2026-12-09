using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Inbox;
using PolyTransit.Inbox;

namespace PolyTransit.Inbox.Postgres;

public static class MessagingOptionsExtensions
{
    /// <summary>Opt in to duplicate suppression backed by PostgreSQL (the table is created on first use unless <paramref name="createSchema"/> is false).</summary>
    public static MessagingOptions UseInboxPostgres(
        this MessagingOptions options, string connectionString, Action<InboxOptions>? configure = null, bool createSchema = true) =>
        options.UseInbox(services =>
        {
            services.TryAddSingleton(_ => NpgsqlDataSource.Create(connectionString));
            services.TryAddSingleton<IInboxStore>(sp => new PostgresInboxStore(sp.GetRequiredService<NpgsqlDataSource>(), createSchema));
        }, configure);
}
