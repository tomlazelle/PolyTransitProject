using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PolyTransit.Scheduling.Postgres;

/// <summary>The process is configured for another transport than the one recorded in the scheduling database. Deliberately not an <see cref="InvalidOperationException"/>: Npgsql raises that for unrelated reasons.</summary>
public sealed class SchedulingTransportMismatchException(string configured, string recorded)
    : Exception($"This process is configured for the '{configured}' transport, but the scheduling database records '{recorded}'. Schedules dispatch to the recorded transport only: " +
                $"fix the configuration, or, to move the deployment, drain its schedules and delete the row in {SchedulingTransportRecord.Table}. See docs/scheduling-gateway.md.")
{
    public string Configured { get; } = configured;
    public string Recorded { get; } = recorded;
}

/// <summary>
/// The transport a scheduling deployment dispatches to, recorded once in the engine database (docs/scheduling-gateway-cloud-design.md). The gateway and every dispatch
/// worker check it at start: a process configured for another transport refuses to start, so a worker cannot publish to a broker nobody consumes from while every
/// schedule reads <c>dispatched</c>. The first process to start writes the row. Changing a deployment's transport is an explicit migration (drain the schedules, delete the row).
/// </summary>
public static class SchedulingTransportRecord
{
    public const string Table = "polytransit_scheduling_transport";

    /// <summary>Records <paramref name="transport"/> if none is recorded, otherwise fails when the recorded one differs.</summary>
    public static async Task EnsureAsync(string connectionString, string transport, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(transport);
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        try
        {
            await using var create = new NpgsqlCommand($"CREATE TABLE IF NOT EXISTS {Table} (id integer PRIMARY KEY CHECK (id = 1), transport text NOT NULL)", connection);
            await create.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UniqueViolation or PostgresErrorCodes.DuplicateTable)
        {
            // Two processes creating the table at once (CREATE ... IF NOT EXISTS is not atomic against itself): the other one won, the table exists.
        }
        await using (var insert = new NpgsqlCommand($"INSERT INTO {Table} (id, transport) VALUES (1, @t) ON CONFLICT (id) DO NOTHING", connection))
        {
            insert.Parameters.AddWithValue("t", transport);
            await insert.ExecuteNonQueryAsync(cancellationToken);
        }
        await using var select = new NpgsqlCommand($"SELECT transport FROM {Table} WHERE id = 1", connection);
        var recorded = (string?)await select.ExecuteScalarAsync(cancellationToken);
        if (!string.Equals(recorded, transport, StringComparison.Ordinal)) throw new SchedulingTransportMismatchException(transport, recorded ?? "(none)");
    }

    /// <summary>
    /// Runs <see cref="EnsureAsync"/> when the host starts, so a mismatch stops the process before it dispatches or accepts anything. A database that cannot be reached does not
    /// stop the process (a gateway answers <c>503</c> until it is back, as before); the check is retried in the background and a mismatch found later stops the application.
    /// </summary>
    public static IServiceCollection AddSchedulingTransportCheck(this IServiceCollection services, string connectionString, string transport) =>
        services.AddSingleton<IHostedService>(sp => new Check(connectionString, transport, sp.GetRequiredService<IHostApplicationLifetime>(), sp.GetRequiredService<ILoggerFactory>().CreateLogger("PolyTransit.Scheduling.TransportRecord")));

    private sealed class Check(string connectionString, string transport, IHostApplicationLifetime lifetime, ILogger logger) : IHostedLifecycleService, IDisposable
    {
        private readonly CancellationTokenSource _stop = new();
        private Task? _retry;

        public async Task StartingAsync(CancellationToken cancellationToken)
        {
            try { await EnsureAsync(connectionString, transport, cancellationToken); }
            catch (SchedulingTransportMismatchException) { throw; }   // a mismatch: refuse to start
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogWarning(ex, "Could not check the scheduling transport record yet ({Reason}); the transport is UNVERIFIED until it succeeds, retrying in the background.", Describe(ex));
                _retry = Task.Run(RetryAsync, CancellationToken.None);
            }
        }

        private async Task RetryAsync()
        {
            for (var attempt = 1; !_stop.IsCancellationRequested; attempt++)
            {
                try { await Task.Delay(TimeSpan.FromSeconds(Math.Min(5 * attempt, 60)), _stop.Token); } catch (OperationCanceledException) { return; }
                try { await EnsureAsync(connectionString, transport, _stop.Token); logger.LogInformation("The scheduling transport record is now verified."); return; }
                catch (SchedulingTransportMismatchException ex)
                {
                    logger.LogCritical(ex, "The scheduling transport record does not match this process; stopping.");
                    lifetime.StopApplication();
                    return;
                }
                catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogWarning("The scheduling transport record is still unverified ({Reason}); retrying.", Describe(ex)); }
                catch (OperationCanceledException) { return; }
            }
        }

        /// <summary>The SQL state or exception type, never the connection string or credentials.</summary>
        private static string Describe(Exception ex) => ex is PostgresException pg ? $"PostgreSQL error {pg.SqlState}" : ex.GetType().Name;

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task StoppingAsync(CancellationToken cancellationToken) { _stop.Cancel(); return Task.CompletedTask; }
        public async Task StopAsync(CancellationToken cancellationToken) { if (_retry is not null) await _retry.WaitAsync(cancellationToken); }
        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public void Dispose() => _stop.Dispose();
    }
}
