using PolyTransit.ContractRegistry.Api.Models;
using PolyTransit.Notifications;
using RabbitMQ.Client;

namespace PolyTransit.ContractRegistry.Api.Notifications;

/// <summary>
/// Announces that a contract version was published (docs/contract-notifications.md). Best effort by contract: an
/// implementation never throws, never delays registration for long, and a lost notification is repaired by receivers' reconciliation.
/// </summary>
public interface IContractNotifier
{
    Task PublishedAsync(ContractDefinition contract, CancellationToken cancellationToken);
}

public sealed class NoopContractNotifier : IContractNotifier
{
    public Task PublishedAsync(ContractDefinition contract, CancellationToken cancellationToken) => Task.CompletedTask;
}

/// <summary>
/// Publishes to the durable fanout control exchange <c>polytransit.contracts</c>. The connection is opened on first use, so a broker
/// that is down at startup (or later) never stops the registry; it reconnects on the next publication. Messages are transient and
/// carry references only.
/// </summary>
public sealed class RabbitMqContractNotifier(Uri amqpUri, ILogger<RabbitMqContractNotifier> logger, TimeProvider? time = null)
    : IContractNotifier, IAsyncDisposable
{
    private static readonly TimeSpan Budget = TimeSpan.FromSeconds(3);
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private IConnection? _connection;
    private IChannel? _channel;

    public async Task PublishedAsync(ContractDefinition contract, CancellationToken cancellationToken)
    {
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(Budget);
        var notification = new ContractPublished(
            Guid.NewGuid().ToString(), contract.Identity.Name, contract.Identity.Version, contract.Hash, _time.GetUtcNow());
        try
        {
            await _gate.WaitAsync(budget.Token); // only the holder may touch the connection
            try
            {
                if (_channel is not { IsOpen: true })
                {
                    await DisposeConnectionAsync();
                    _connection = await new ConnectionFactory
                    {
                        Uri = amqpUri,
                        ClientProvidedName = "polytransit-registry",
                        AutomaticRecoveryEnabled = true,
                        RequestedConnectionTimeout = Budget,
                    }.CreateConnectionAsync(budget.Token);
                    _channel = await _connection.CreateChannelAsync(cancellationToken: budget.Token);
                    await _channel.ExchangeDeclareAsync(ContractPublished.ExchangeName, ExchangeType.Fanout, durable: true,
                        autoDelete: false, cancellationToken: budget.Token);
                }
                await _channel.BasicPublishAsync(ContractPublished.ExchangeName, string.Empty, mandatory: false,
                    new BasicProperties { ContentType = "application/json", DeliveryMode = DeliveryModes.Transient },
                    ContractNotification.Serialize(notification), budget.Token);
                logger.LogInformation("Announced {Contract}:{Version} ({EventId})", contract.Identity.Name, contract.Identity.Version, notification.EventId);
            }
            catch
            {
                await DisposeConnectionAsync(); // we hold the gate: drop a connection that may be broken; the next call reconnects
                throw;
            }
            finally { _gate.Release(); }
        }
        catch (Exception ex)
        {
            // Never fail a registration over a notification; receivers reconcile with the registry.
            logger.LogWarning("Could not announce {Contract}:{Version}: {Reason}. Receivers will pick it up when they reconcile.",
                contract.Identity.Name, contract.Identity.Version, ex.Message);
        }
    }

    private async Task DisposeConnectionAsync()
    {
        // Bounded: an unresponsive broker must not hold up registrations (the close handshake can otherwise wait for it).
        using var timeout = new CancellationTokenSource(Budget);
        try { if (_connection is not null) await _connection.CloseAsync(cancellationToken: timeout.Token); } catch { /* already gone or unresponsive */ }
        try { _connection?.Dispose(); } catch { /* best effort */ }
        _connection = null;
        _channel = null;
    }

    public async ValueTask DisposeAsync()
    {
        await _gate.WaitAsync();
        try { await DisposeConnectionAsync(); } finally { _gate.Release(); }
    }
}
