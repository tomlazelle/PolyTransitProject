using System.Collections.Concurrent;
using System.Text.Json;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using PolyTransit.Publishing;
using PolyTransit.Transport;
using Microsoft.Extensions.Logging;

namespace PolyTransit.Client.Publishing;

/// <summary>
/// The callers waiting for a response (docs/adr/003-request-response.md): one entry per outstanding request, added before the request is sent and
/// removed on every exit. A reply that matches no entry (late, duplicate, unknown) is dropped.
/// </summary>
public sealed class RequestCorrelator(ILogger<RequestCorrelator> logger)
{
    private readonly ConcurrentDictionary<string, Pending> _pending = new();

    /// <summary>The reply queue of this process, set when the transport has started consuming it.</summary>
    public string? ReplyAddress { get => _replyAddress; internal set => _replyAddress = value; }
    private volatile string? _replyAddress;

    public int PendingCount => _pending.Count;

    internal Pending Register(Guid requestId, ContractDescriptor response)
    {
        var entry = new Pending(response);
        _pending[Key(requestId)] = entry;
        // FailAll clears the address *before* it drains, so an entry added after the drain is caught here instead of waiting out its timeout.
        if (_replyAddress is null)
        {
            _pending.TryRemove(Key(requestId), out _);
            throw new TransportUnavailableException("Cannot request: the reply queue is not available (broker connection is down or stopped).");
        }
        return entry;
    }

    internal void Remove(Guid requestId) => _pending.TryRemove(Key(requestId), out _);

    /// <summary>Nobody can answer any more: fail the callers now instead of leaving them to time out.</summary>
    internal void FailAll(Exception error)
    {
        ReplyAddress = null;
        foreach (var key in _pending.Keys)
            if (_pending.TryRemove(key, out var entry)) entry.Completion.TrySetException(error);
    }

    private static string Key(Guid id) => id.ToString().ToLowerInvariant();

    /// <summary>Called by the transport for every message arriving on the reply queue.</summary>
    public Task OnReplyAsync(InboundTransportMessage message)
    {
        var requestId = message.Headers.GetValueOrDefault(MessageHeaders.InReplyTo)?.ToLowerInvariant();
        if (requestId is null || !_pending.TryGetValue(requestId, out var entry) || entry.Completion.Task.IsCompleted)
        {
            logger.LogDebug("Dropped a response for request {RequestId}: not waiting for it (late, duplicate or unknown)", requestId ?? "?");
            return Task.CompletedTask;
        }
        try { entry.Completion.TrySetResult(Read(entry.Response, message)); }
        catch (Exception ex) when (ex is InvalidResponseException or RequestFailedException) { entry.Completion.TrySetException(ex); }
        return Task.CompletedTask;
    }

    /// <summary>The validated response payload, or the exception the caller should see.</summary>
    private static ReadOnlyMemory<byte> Read(ContractDescriptor expected, InboundTransportMessage message)
    {
        JsonDocument doc;
        try { doc = JsonDocument.Parse(message.Body); }
        catch (JsonException ex) { throw new InvalidResponseException($"The reply is not a well-formed envelope: {ex.Message}"); }
        using (doc)
        {
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object
                || !root.TryGetProperty("messageType", out var type) || type.ValueKind != JsonValueKind.String
                || !root.TryGetProperty("payload", out var payload))
                throw new InvalidResponseException("The reply is not a well-formed envelope.");
            var status = message.Headers.GetValueOrDefault(MessageHeaders.ReplyStatus);
            if (status == "error")
            {
                if (type.GetString() != MessageHeaders.ErrorResponseType || payload.ValueKind != JsonValueKind.Object)
                    throw new InvalidResponseException("The error reply is not a polytransit.error-response.");
                if (!payload.TryGetProperty("code", out var code) || code.ValueKind != JsonValueKind.String
                    || !payload.TryGetProperty("message", out var text) || text.ValueKind != JsonValueKind.String
                    || !ReplyAddresses.IsValidFailureCode(code.GetString()) || !ReplyAddresses.IsValidFailureText(text.GetString()))
                    throw new InvalidResponseException("The error reply has a malformed code or message.");
                throw new RequestFailedException(code.GetString()!, text.GetString()!);
            }
            if (status != "ok") throw new InvalidResponseException("The reply has no valid x-reply-status.");
            if (type.GetString() != expected.Identity.Name)
                throw new InvalidResponseException($"Expected a response of contract {expected.Identity.Name}, got '{type.GetString()}'.");
            var bytes = System.Text.Encoding.UTF8.GetBytes(payload.GetRawText());
            var result = expected.Validator.Validate(bytes);
            if (!result.IsValid)
                throw new InvalidResponseException($"The response failed validation against {expected.Identity} ({result.Errors.Count} error(s)).");
            return bytes;
        }
    }

    internal sealed class Pending(ContractDescriptor response)
    {
        public ContractDescriptor Response { get; } = response;
        public TaskCompletionSource<ReadOnlyMemory<byte>> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
