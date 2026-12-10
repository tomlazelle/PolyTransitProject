using System.Diagnostics;
using System.Text.Json;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Diagnostics;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using PolyTransit.Serialization;
using PolyTransit.Transport;
using Microsoft.Extensions.Logging;

namespace PolyTransit.Client.Publishing;

/// <summary>Publishes the reply to a request: an envelope of the response contract, or a protocol-defined error response.</summary>
public sealed class RequestReplier(
    MessagingOptions options, IMessageSerializer serializer, IMessageTransport transport, ILogger<RequestReplier> logger, TimeProvider? timeProvider = null)
{
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;

    /// <summary>A reply carrying <paramref name="payload"/> (already validated JSON of the <paramref name="response"/> contract).</summary>
    public Task ReplyAsync(string replyTo, Guid requestId, string correlationId, ContractIdentity response, ReadOnlyMemory<byte> payload, CancellationToken ct)
    {
        using var doc = JsonDocument.Parse(payload);
        return PublishAsync(replyTo, requestId, correlationId, response.Name, response.Version, doc.RootElement.Clone(), "ok", ct);
    }

    /// <summary>An error reply with <paramref name="code"/> and <paramref name="message"/>.</summary>
    public Task ReplyErrorAsync(string replyTo, Guid requestId, string correlationId, string code, string message, CancellationToken ct)
    {
        var payload = JsonSerializer.SerializeToElement(new Dictionary<string, string> { ["code"] = code, ["message"] = message });
        return PublishAsync(replyTo, requestId, correlationId, MessageHeaders.ErrorResponseType, "1.0", payload, "error", ct);
    }

    /// <summary>Tell the caller its request ended in the invalid / error queue. Best effort: the request is already settled.</summary>
    public async Task ReplyFailureAsync(IReadOnlyDictionary<string, string> headers, string code, CancellationToken ct)
    {
        headers.TryGetValue(MessageHeaders.ReplyTo, out var replyTo);
        if (!PolyTransit.Publishing.ReplyAddresses.IsValid(replyTo) || !headers.TryGetValue(MessageHeaders.MessageId, out var id) || !Guid.TryParse(id, out var requestId))
            return;
        var text = code == PolyTransit.Publishing.ReplyAddresses.InvalidRequest ? "The request did not satisfy its contract." : "The request could not be processed.";
        try
        {
            await ReplyErrorAsync(replyTo!, requestId, headers.GetValueOrDefault(MessageHeaders.CorrelationId) ?? requestId.ToString().ToLowerInvariant(), code, text, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(ex, "Could not send the {Code} response for request {RequestId}", code, requestId);
        }
    }

    private async Task PublishAsync(
        string replyTo, Guid requestId, string correlationId, string messageType, string version, JsonElement payload, string status, CancellationToken ct)
    {
        if (transport is not IRequestTransport requestTransport)
            throw new InvalidOperationException("The configured transport does not support request/response.");
        var request = requestId.ToString().ToLowerInvariant();
        var envelope = new MessageEnvelope
        {
            MessageId = Guid.NewGuid(), MessageType = messageType, ContractVersion = version, Timestamp = _time.GetUtcNow(),
            CorrelationId = correlationId, CausationId = request, Source = options.ApplicationName!, Payload = payload,
        };
        var headers = new Dictionary<string, string>
        {
            [MessageHeaders.MessageId] = envelope.MessageId.ToString(),
            [MessageHeaders.MessageType] = messageType,
            [MessageHeaders.ContractVersion] = version,
            [MessageHeaders.ProtocolVersion] = MessageEnvelope.ProtocolVersion.ToString(),
            [MessageHeaders.Source] = envelope.Source,
            [MessageHeaders.CorrelationId] = correlationId,
            [MessageHeaders.CausationId] = request,
            [MessageHeaders.MessageKind] = MessageHeaders.ResponseKind,
            [MessageHeaders.InReplyTo] = request,
            [MessageHeaders.ReplyStatus] = status,
        };
        MessagingTelemetry.Inject(options.Tracing, Activity.Current, headers);
        await requestTransport.PublishReplyAsync(replyTo, serializer.Serialize(envelope), headers, ct);
        logger.LogInformation("Replied ({Status}) to request {RequestId}", status, request);
    }
}
