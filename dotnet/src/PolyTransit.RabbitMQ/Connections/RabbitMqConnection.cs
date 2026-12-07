using PolyTransit.RabbitMQ.Configuration;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace PolyTransit.RabbitMQ.Connections;

/// <summary>Owns the single broker connection shared by publishing (and, in M5, consuming).</summary>
public sealed class RabbitMqConnection(RabbitMqOptions options, ILogger<RabbitMqConnection> logger) : IAsyncDisposable
{
    private IConnection? _connection;

    internal IConnection Connection =>
        _connection ?? throw new InvalidOperationException("RabbitMQ connection has not been established.");

    public async Task ConnectAsync(string clientName, CancellationToken ct)
    {
        var factory = new ConnectionFactory
        {
            HostName = options.Host,
            Port = options.Port,
            VirtualHost = options.VirtualHost,
            UserName = options.UserName,
            Password = options.Password,
            ClientProvidedName = clientName,
            RequestedConnectionTimeout = options.ConnectionTimeout,
            AutomaticRecoveryEnabled = true,
        };

        try
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeout.CancelAfter(options.ConnectionTimeout);
            _connection = await factory.CreateConnectionAsync(timeout.Token);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            throw new InvalidOperationException(
                $"RabbitMQ at {options.Host}:{options.Port} (vhost '{options.VirtualHost}') could not be reached: {ex.Message}", ex);
        }
        logger.LogInformation("RabbitMQ connected to {Host}:{Port} vhost {VirtualHost}",
            options.Host, options.Port, options.VirtualHost);
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection is null) return;
        try { await _connection.CloseAsync(); }
        catch (Exception ex) { logger.LogWarning(ex, "Error closing RabbitMQ connection"); }
        _connection.Dispose();
        _connection = null;
    }
}
