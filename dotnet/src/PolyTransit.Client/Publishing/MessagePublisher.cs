using System.Text.Json;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Runtime;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using PolyTransit.Publishing;
using PolyTransit.Serialization;
using PolyTransit.Transport;
using Microsoft.Extensions.Logging;

namespace PolyTransit.Client.Publishing;

/// <summary>
/// Publish pipeline: resolve contract -> serialize -> validate locally -> envelope -> transport.
/// Reads only from the in-memory contract cache; never calls the Contract Registry.
/// </summary>
public sealed class MessagePublisher(
    MessagingRuntime runtime,
    MessagingOptions options,
    IMessageSerializer serializer,
    IMessageTransport transport,
    ILogger<MessagePublisher> logger,
    TimeProvider? timeProvider = null) : IMessagePublisher
{
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;

    public async Task PublishAsync<T>(T message, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        var type = typeof(T);

        if (runtime.State != MessagingRuntimeState.Ready)
            throw new InvalidOperationException(
                $"Cannot publish {type.FullName}: messaging runtime is {runtime.State}, not Ready.");
        if (!options.Publishers.Contains(type) || !runtime.TypeContracts.TryGetValue(type, out var contract))
            throw new InvalidOperationException(
                $"{type.FullName} is not registered as a published message. Call AddPublisher<{type.Name}>() in AddMessaging.");

        // Serialize to canonical JSON, then validate exactly those bytes against the cached contract.
        var payload = serializer.Serialize(message);
        var result = runtime.Contracts.Get(contract).Validator.Validate(payload);
        if (!result.IsValid)
        {
            logger.LogWarning("Contract validation failed for {Contract} ({ErrorCount} error(s)); message not published",
                contract, result.Errors.Count);
            throw new ContractValidationException(contract, type.FullName, result.Errors);
        }

        using var payloadDocument = JsonDocument.Parse(payload);
        var envelope = new MessageEnvelope
        {
            MessageId = Guid.NewGuid(),
            MessageType = contract.Name,
            ContractVersion = contract.Version,
            Timestamp = _time.GetUtcNow(),
            Source = options.ApplicationName!,
            Payload = payloadDocument.RootElement.Clone(),
        };

        var headers = new Dictionary<string, string>
        {
            [MessageHeaders.MessageId] = envelope.MessageId.ToString(),
            [MessageHeaders.MessageType] = envelope.MessageType,
            [MessageHeaders.ContractVersion] = envelope.ContractVersion,
            [MessageHeaders.ProtocolVersion] = MessageEnvelope.ProtocolVersion.ToString(),
            [MessageHeaders.Source] = envelope.Source,
        };
        if (envelope.CorrelationId is not null) headers[MessageHeaders.CorrelationId] = envelope.CorrelationId;
        if (envelope.CausationId is not null) headers[MessageHeaders.CausationId] = envelope.CausationId;

        await transport.PublishAsync(
            new OutboundTransportMessage(contract.Name, serializer.Serialize(envelope), headers), cancellationToken);

        logger.LogInformation("Published message {MessageId} for contract {Contract}", envelope.MessageId, contract);
    }
}
