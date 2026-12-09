using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.Transport;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace PolyTransit.RabbitMQ.Connections;

/// <summary>Owns the single broker connection shared by publishing and consuming, and logs its recovery lifecycle.</summary>
public sealed class RabbitMqConnection(RabbitMqOptions options, ILogger<RabbitMqConnection> logger) : IAsyncDisposable
{
    private IConnection? _connection;

    /// <summary>Raised after automatic recovery reconnects. Anything announced while the connection was down was missed.</summary>
    internal event Func<Task>? Recovered;

    internal IConnection Connection =>
        _connection ?? throw new InvalidOperationException("RabbitMQ connection has not been established.");

    /// <summary>False before connecting, after closing, and while automatic recovery is reconnecting.</summary>
    public bool IsOpen => _connection?.IsOpen ?? false;

    /// <exception cref="TransportUnavailableException">The broker could not be reached.</exception>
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
            TopologyRecoveryEnabled = true,
            NetworkRecoveryInterval = options.NetworkRecoveryInterval,
        };

        try
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeout.CancelAfter(options.ConnectionTimeout);
            _connection = await factory.CreateConnectionAsync(timeout.Token);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            throw new TransportUnavailableException(
                $"RabbitMQ at {options.Host}:{options.Port} (vhost '{options.VirtualHost}') could not be reached: {ex.Message}", ex);
        }

        _connection.ConnectionShutdownAsync += (_, e) =>
        {
            if (e.Initiator == ShutdownInitiator.Application)
            {
                logger.LogInformation("RabbitMQ connection closed");
                return Task.CompletedTask;
            }

            logger.LogWarning("RabbitMQ connection lost ({Initiator}): {Reason}; automatic recovery will reconnect",
                e.Initiator, e.ReplyText);
            return Task.CompletedTask;
        };
        _connection.RecoverySucceededAsync += async (_, _) =>
        {
            logger.LogInformation("RabbitMQ connection recovered");
            if (Recovered is { } handlers)
                foreach (var h in handlers.GetInvocationList().Cast<Func<Task>>()) await h();
        };
        _connection.ConnectionRecoveryErrorAsync += (_, e) =>
        {
            logger.LogWarning("RabbitMQ recovery attempt failed: {Reason}", e.Exception.Message);
            return Task.CompletedTask;
        };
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
