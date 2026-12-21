using System.Text.Json;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Diagnostics;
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
    TimeProvider? timeProvider = null) : IMessagePublisher, ICommandSender
{
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;
    private readonly string _system = MessagingTelemetry.SystemFor(transport);

    public Task PublishAsync<T>(T message, CancellationToken cancellationToken = default) =>
        PublishAsync(message, new PublishOptions(), cancellationToken);

    public async Task PublishAsync<T>(T message, PublishOptions publishOptions, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(publishOptions);
        var type = typeof(T);

        if (runtime.State != MessagingRuntimeState.Ready)
            throw new InvalidOperationException(
                $"Cannot publish {type.FullName}: messaging runtime is {runtime.State}, not Ready.");
        if (!options.Publishers.Contains(type) || !runtime.TypeContracts.TryGetValue(type, out var contract))
            throw new InvalidOperationException(
                $"{type.FullName} is not registered as a published message. Call AddPublisher<{type.Name}>() in AddMessaging.");

        await SendCoreAsync(message, contract, endpoint: null, publishOptions, cancellationToken);
    }

    public Task SendAsync<T>(string endpoint, T command, CancellationToken cancellationToken = default) =>
        SendAsync(endpoint, command, new PublishOptions(), cancellationToken);

    public async Task SendAsync<T>(string endpoint, T command, PublishOptions publishOptions, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        ArgumentNullException.ThrowIfNull(publishOptions);
        CommandEndpoints.Validate(endpoint);
        var type = typeof(T);

        if (runtime.State != MessagingRuntimeState.Ready)
            throw new InvalidOperationException(
                $"Cannot send {type.FullName}: messaging runtime is {runtime.State}, not Ready.");
        if (!options.CommandSenders.Contains(type) || !runtime.TypeContracts.TryGetValue(type, out var contract))
            throw new InvalidOperationException(
                $"{type.FullName} is not registered as a command that can be sent. Call AddCommandSender<{type.Name}>() in AddMessaging.");

        if (!transport.Supports(TransportCapabilities.Commands))
            throw new InvalidOperationException($"Cannot send {type.FullName}: the configured transport does not support point-to-point commands.");

        await SendCoreAsync(command, contract, endpoint, publishOptions, cancellationToken);
    }

    /// <summary>
    /// Runs the publish pipeline up to, but not including, the transport: validate the type is registered, serialize, validate against the contract,
    /// build the envelope and the headers (correlation, trace context). Used by the outbox, which stores the result instead of sending it
    /// (docs/outbox.md). <paramref name="endpoint"/> set means a command.
    /// </summary>
    public PreparedMessage Prepare<T>(T message, string? endpoint = null, PublishOptions? publishOptions = null)
    {
        ArgumentNullException.ThrowIfNull(message);
        var type = typeof(T);
        if (runtime.State != MessagingRuntimeState.Ready)
            throw new InvalidOperationException($"Cannot enqueue {type.FullName}: messaging runtime is {runtime.State}, not Ready.");
        ContractIdentity contract;
        if (endpoint is null)
        {
            if (!options.Publishers.Contains(type) || !runtime.TypeContracts.TryGetValue(type, out contract!))
                throw new InvalidOperationException($"{type.FullName} is not registered as a published message. Call AddPublisher<{type.Name}>() in AddMessaging.");
        }
        else
        {
            CommandEndpoints.Validate(endpoint);
            if (!options.CommandSenders.Contains(type) || !runtime.TypeContracts.TryGetValue(type, out contract!))
                throw new InvalidOperationException($"{type.FullName} is not registered as a command that can be sent. Call AddCommandSender<{type.Name}>() in AddMessaging.");
        }
        var isCommand = endpoint is not null;
        using var span = MessagingTelemetry.StartPublish(options.Tracing, _system, contract, isCommand ? CommandEndpoints.QueueName(endpoint!, contract.Name) : RabbitExchange(contract.Name), isCommand);
        try { return Build(message, contract, endpoint, publishOptions ?? new PublishOptions(), null, null, span); }
        catch (Exception ex) { MessagingTelemetry.Fail(span, ex); throw; }
    }

    /// <summary>
    /// <see cref="Prepare{T}"/> for a payload that is already JSON, with no local .NET type: used by the scheduling gateway, which serves the contracts
    /// declared with <c>AddDynamicContract</c>. The same checks apply: the contract must be configured and loaded, the exact payload bytes are
    /// validated against it, and the envelope and headers are built identically.
    /// </summary>
    public PreparedMessage PrepareDynamic(ContractIdentity contract, ReadOnlyMemory<byte> payload, string? endpoint = null, PublishOptions? publishOptions = null)
    {
        if (runtime.State != MessagingRuntimeState.Ready)
            throw new InvalidOperationException($"Cannot enqueue {contract}: messaging runtime is {runtime.State}, not Ready.");
        if (!options.DynamicContracts.Contains(contract) || !runtime.Contracts.TryGet(contract, out _))
            throw new InvalidOperationException($"{contract} is not a configured dynamic contract. Call AddDynamicContract(\"{contract.Name}\", \"{contract.Version}\") in AddMessaging.");
        if (endpoint is not null) CommandEndpoints.Validate(endpoint);
        using var span = MessagingTelemetry.StartPublish(options.Tracing, _system, contract, endpoint is not null ? CommandEndpoints.QueueName(endpoint, contract.Name) : RabbitExchange(contract.Name), endpoint is not null);
        try { return BuildCore(payload, null, contract, endpoint, publishOptions ?? new PublishOptions(), null, null, span); }
        catch (Exception ex) { MessagingTelemetry.Fail(span, ex); throw; }
    }

    /// <summary>The shared pipeline: build, then the transport. <paramref name="endpoint"/> set means a command.</summary>
    internal async Task SendCoreAsync<T>(
        T message, ContractIdentity contract, string? endpoint, PublishOptions publishOptions, CancellationToken cancellationToken,
        Guid? messageId = null, IReadOnlyDictionary<string, string>? extraHeaders = null, TimeSpan? expiration = null)
    {
        var isCommand = endpoint is not null;
        var tracing = options.Tracing;
        using var span = MessagingTelemetry.StartPublish(tracing, _system, contract, isCommand ? PolyTransit.Publishing.CommandEndpoints.QueueName(endpoint!, contract.Name) : RabbitExchange(contract.Name), isCommand);
        try
        {
            var prepared = Build(message, contract, endpoint, publishOptions, messageId, extraHeaders, span);
            await transport.PublishAsync(
                new OutboundTransportMessage(contract.Name, prepared.Body, prepared.Headers, endpoint, expiration), cancellationToken);

            if (isCommand) logger.LogInformation("Sent command {MessageId} for contract {Contract} to endpoint {Endpoint}", prepared.MessageId, contract, endpoint);
            else logger.LogInformation("Published message {MessageId} for contract {Contract}", prepared.MessageId, contract);
        }
        catch (Exception ex)
        {
            MessagingTelemetry.Fail(span, ex);
            throw;
        }
    }

    private PreparedMessage Build<T>(
        T message, ContractIdentity contract, string? endpoint, PublishOptions publishOptions, Guid? messageId,
        IReadOnlyDictionary<string, string>? extraHeaders, System.Diagnostics.Activity? span)
    {
        // Serialize to canonical JSON, then validate exactly those bytes against the cached contract.
        return BuildCore(serializer.Serialize(message), typeof(T).FullName, contract, endpoint, publishOptions, messageId, extraHeaders, span);
    }

    private PreparedMessage BuildCore(
        ReadOnlyMemory<byte> payload, string? localTypeName, ContractIdentity contract, string? endpoint, PublishOptions publishOptions, Guid? messageId,
        IReadOnlyDictionary<string, string>? extraHeaders, System.Diagnostics.Activity? span)
    {
        var result = runtime.Contracts.Get(contract).Validator.Validate(payload);
        if (!result.IsValid)
        {
            logger.LogWarning("Contract validation failed for {Contract} ({ErrorCount} error(s)); message not published",
                contract, result.Errors.Count);
            throw new ContractValidationException(contract, localTypeName, result.Errors);
        }

        var (correlationId, causationId) = CorrelationRules.Resolve(
            MessageScope.Current, publishOptions.CorrelationId, publishOptions.CausationId);

        using var payloadDocument = JsonDocument.Parse(payload);
        var envelope = new MessageEnvelope
        {
            MessageId = messageId ?? Guid.NewGuid(),
            MessageType = contract.Name,
            ContractVersion = contract.Version,
            Timestamp = _time.GetUtcNow(),
            CorrelationId = correlationId,
            CausationId = causationId,
            Source = options.ApplicationName!,
            Payload = payloadDocument.RootElement.Clone(),
        };
        MessagingTelemetry.DescribePublish(span, envelope.MessageId, correlationId, causationId);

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
        if (endpoint is not null)
        {
            headers[MessageHeaders.MessageKind] = MessageHeaders.CommandKind;
            headers[MessageHeaders.Endpoint] = endpoint;
        }
        if (extraHeaders is not null) foreach (var (key, value) in extraHeaders) headers[key] = value;
        MessagingTelemetry.Inject(options.Tracing, span, headers);

        return new PreparedMessage(envelope.MessageId, contract.Name, endpoint, serializer.Serialize(envelope), headers);
    }

    private static string RabbitExchange(string contractName) => $"message.{contractName}";
}

/// <summary>A message ready for the transport: the envelope exactly as it goes on the wire, and its headers (docs/outbox.md).</summary>
public sealed record PreparedMessage(Guid MessageId, string Contract, string? Endpoint, ReadOnlyMemory<byte> Body, IReadOnlyDictionary<string, string> Headers);
