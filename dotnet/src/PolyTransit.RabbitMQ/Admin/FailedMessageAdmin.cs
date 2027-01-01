using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using PolyTransit.Messages;
using RabbitMQ.Client;

namespace PolyTransit.RabbitMQ.Admin;

public sealed class AdminException(string message) : Exception(message);

/// <summary>A summary of a failed message. The payload is only filled in when asked for: it may hold sensitive data.</summary>
public sealed record FailedMessage(
    string? MessageId, string Kind, string Queue, string OriginalQueue, string? Contract, string? ContractVersion, string? Reason,
    string? FailedAt, string? Consumer, int RetryCount, int ReplayCount, int SizeBytes, JsonElement? Errors = null, string? Payload = null);

public sealed record ReplayedMessage(FailedMessage Message, string Target);

/// <summary>
/// A repair: the copy that is sent carries this content instead of the original's, as a new message. The original is settled only after the copy was accepted, exactly as in a replay.
/// </summary>
/// <param name="NewMessageId">The id of the new message (never the original's).</param>
/// <param name="ContractVersion">The contract version the new content was validated against (<c>x-contract-version</c>).</param>
/// <param name="Payload">The new body, UTF-8 JSON.</param>
public sealed record RepairSpec(string NewMessageId, string ContractVersion, string Payload);

public sealed record ReplayFailure(string? MessageId, string Target, string Error, bool OutcomeUnknown = false);

public sealed record ReplayReport(bool DryRun, IReadOnlyList<ReplayedMessage> Replayed, IReadOnlyList<string> NotFound, ReplayFailure? Failed, bool Cancelled, bool Incomplete = false);

/// <summary>
/// Operator tools: inspect and replay the <c>_error</c> / <c>_invalid</c> queues (protocol section 6.4, docs/operations.md).
/// AMQP only; there is deliberately no HTTP endpoint. Use a RabbitMQ user that may read <c>*._error</c> / <c>*._invalid</c>
/// and publish to the consumer queues, nothing more.
/// </summary>
public sealed class FailedMessageAdmin(Uri amqpUri)
{
    public const int MaxBatch = 1000;
    public const int MaxScan = 10_000;

    public static string KindOf(string queue) =>
        queue.EndsWith("._error", StringComparison.Ordinal) ? "error"
        : queue.EndsWith("._invalid", StringComparison.Ordinal) ? "invalid"
        : throw new AdminException($"'{queue}' is not an error or invalid queue (expected a name ending in ._error or ._invalid)");

    public static string TargetQueue(string queue, IDictionary<string, object?>? headers) =>
        Text(headers, MessageHeaders.OriginalQueue) is { Length: > 0 } original ? original : Regex.Replace(queue, @"\._(error|invalid)$", "");

    public static FailedMessage Describe(string queue, string? messageId, IDictionary<string, object?>? headers, ReadOnlyMemory<byte> body, bool showPayload = false)
    {
        var kind = KindOf(queue);
        var h = headers;
        JsonElement? errors = null;
        if (kind == "invalid" && Text(h, MessageHeaders.InvalidErrors) is { } raw)
        {
            JsonElement parsed;
            try { parsed = JsonDocument.Parse(raw).RootElement.Clone(); } catch (JsonException) { parsed = JsonSerializer.SerializeToElement(raw); }
            // The validation text can quote payload values: by default only say where it failed.
            errors = showPayload ? parsed : JsonSerializer.SerializeToElement(
                parsed.ValueKind == JsonValueKind.Array
                    ? parsed.EnumerateArray().Select(e => new { path = e.ValueKind == JsonValueKind.Object && e.TryGetProperty("path", out var p) ? p.Clone() : default }).ToArray()
                    : []);
        }
        return new FailedMessage(
            messageId ?? Text(h, MessageHeaders.MessageId), kind, queue, TargetQueue(queue, h),
            Text(h, MessageHeaders.MessageType), Text(h, MessageHeaders.ContractVersion),
            Text(h, kind == "error" ? MessageHeaders.ErrorReason : MessageHeaders.InvalidReason),
            Text(h, kind == "error" ? MessageHeaders.ErrorTimestamp : MessageHeaders.InvalidTimestamp),
            Text(h, kind == "error" ? MessageHeaders.ErrorConsumer : MessageHeaders.InvalidConsumer),
            Int(h, MessageHeaders.RetryCount), Int(h, MessageHeaders.ReplayCount), body.Length, errors,
            showPayload ? Encoding.UTF8.GetString(body.Span) : null);
    }

    /// <summary>Headers for the replayed copy: failure and retry metadata dropped (full attempts again), <c>x-replay-*</c> recorded, the rest untouched.</summary>
    public static Dictionary<string, object?> ReplayHeaders(string queue, IDictionary<string, object?>? headers, DateTimeOffset? now = null)
    {
        var result = new Dictionary<string, object?>();
        foreach (var (key, value) in headers ?? new Dictionary<string, object?>())
            if (!Regex.IsMatch(key, "^x-(error-|invalid-|retry-|death|first-death-)")) result[key] = value;
        result[MessageHeaders.OriginalQueue] = TargetQueue(queue, headers);
        result[MessageHeaders.ReplayCount] = (Int(headers, MessageHeaders.ReplayCount) + 1).ToString();
        result[MessageHeaders.ReplayedAt] = (now ?? DateTimeOffset.UtcNow).ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'");
        result[MessageHeaders.ReplayedFrom] = queue;
        return result;
    }

    /// <summary>Headers for a repaired message: a new message with its own id and contract version; failure and retry metadata dropped, correlation, causation and trace kept, no <c>x-replay-*</c> (it is not a replay).</summary>
    public static Dictionary<string, object?> RepairHeaders(string queue, IDictionary<string, object?>? headers, RepairSpec repair)
    {
        var result = new Dictionary<string, object?>();
        foreach (var (key, value) in headers ?? new Dictionary<string, object?>())
            if (!Regex.IsMatch(key, "^x-(error-|invalid-|retry-|death|first-death-|replay-|replayed-)")) result[key] = value;
        result[MessageHeaders.OriginalQueue] = TargetQueue(queue, headers);
        result[MessageHeaders.MessageId] = repair.NewMessageId;
        result[MessageHeaders.ContractVersion] = repair.ContractVersion;
        return result;
    }

    /// <summary>Peek at up to <paramref name="limit"/> messages. They are put back (requeued) afterwards; nothing is consumed.</summary>
    public async Task<IReadOnlyList<FailedMessage>> InspectAsync(string queue, int limit = 20, bool showPayload = false, CancellationToken ct = default)
    {
        KindOf(queue);
        CheckLimit(limit);
        await using var connection = await ConnectAsync(ct);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: ct);
        await channel.QueueDeclarePassiveAsync(queue, ct);
        var taken = new List<BasicGetResult>();
        for (var i = 0; i < limit; i++)
        {
            var m = await channel.BasicGetAsync(queue, autoAck: false, ct);
            if (m is null) break;
            taken.Add(m);
        }
        var result = taken.Select(m => Describe(queue, m.BasicProperties.MessageId, m.BasicProperties.Headers, m.Body, showPayload)).ToList();
        foreach (var m in taken) await channel.BasicNackAsync(m.DeliveryTag, multiple: false, requeue: true, ct);
        return result;
    }

    /// <summary>
    /// Move failed messages back to the queue they came from. Each message is republished (confirmed, mandatory) <i>before</i> the
    /// original is acknowledged, so a failure never loses it. <paramref name="ids"/> selects by message id; otherwise the first
    /// <paramref name="limit"/> messages. <paramref name="dryRun"/> reports what would happen and leaves every message where it is.
    /// </summary>
    public async Task<ReplayReport> ReplayAsync(string queue, IReadOnlyCollection<string>? ids = null, int limit = 10, bool dryRun = false, CancellationToken ct = default, RepairSpec? repair = null)
    {
        KindOf(queue);
        CheckLimit(limit);
        if (repair is not null && (dryRun || ids is not { Count: 1 })) throw new AdminException("a repair names exactly one message and is never a dry run");
        var wanted = ids is { Count: > 0 } ? new HashSet<string>(ids) : null;
        var replayed = new List<ReplayedMessage>();
        var seen = new HashSet<string>();
        ReplayFailure? failure = null;
        var cancelled = false;
        var exhausted = false;
        var incomplete = false;

        await using var connection = await ConnectAsync(CancellationToken.None);
        await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true), CancellationToken.None);
        await channel.QueueDeclarePassiveAsync(queue, CancellationToken.None);
        var returned = new System.Collections.Concurrent.ConcurrentDictionary<string, byte>();
        channel.BasicReturnAsync += (_, e) => { if (e.BasicProperties.CorrelationId is { } c) returned[c] = 1; return Task.CompletedTask; };

        var held = new List<BasicGetResult>();
        try
        {
            var budget = limit;
            for (var scanned = 0; budget > 0; scanned++)
            {
                if (scanned >= MaxScan) { incomplete = true; break; }
                if (ct.IsCancellationRequested) { cancelled = true; break; }
                var m = await channel.BasicGetAsync(queue, autoAck: false, CancellationToken.None);
                if (m is null) { exhausted = true; break; }
                held.Add(m);
                var id = m.BasicProperties.MessageId ?? Text(m.BasicProperties.Headers, MessageHeaders.MessageId) ?? "";
                if ((wanted is not null && !wanted.Contains(id)) || seen.Contains(id)) continue;   // seen: a running consumer bounced it straight back
                budget--;
                seen.Add(id);
                var summary = Describe(queue, m.BasicProperties.MessageId, m.BasicProperties.Headers, m.Body);
                var target = TargetQueue(queue, m.BasicProperties.Headers);
                if (dryRun) { replayed.Add(new ReplayedMessage(summary, target)); continue; }
                try
                {
                    var transferId = Guid.NewGuid().ToString("N");
                    var props = new BasicProperties
                    {
                        ContentType = m.BasicProperties.ContentType, MessageId = repair?.NewMessageId ?? m.BasicProperties.MessageId, CorrelationId = transferId,
                        DeliveryMode = DeliveryModes.Persistent, Headers = repair is null ? ReplayHeaders(queue, m.BasicProperties.Headers) : RepairHeaders(queue, m.BasicProperties.Headers, repair),
                    };
                    await channel.BasicPublishAsync(string.Empty, target, mandatory: true, props, repair is null ? m.Body : Encoding.UTF8.GetBytes(repair.Payload), CancellationToken.None);
                    if (returned.TryRemove(transferId, out _)) throw new AdminException($"queue '{target}' does not exist (message returned)");
                }
                catch (Exception ex)
                {
                    failure = new ReplayFailure(id, target, ex.Message, ex is TimeoutException or OperationCanceledException or global::RabbitMQ.Client.Exceptions.AlreadyClosedException);
                    break;
                }
                await channel.BasicAckAsync(m.DeliveryTag, multiple: false, CancellationToken.None);
                held.Remove(m);
                replayed.Add(new ReplayedMessage(summary, target));
            }
        }
        finally
        {
            foreach (var m in held)
            {
                try { await channel.BasicNackAsync(m.DeliveryTag, multiple: false, requeue: true, CancellationToken.None); }
                catch { /* channel gone: the broker requeues unacknowledged messages itself */ }
            }
        }
        var notFound = wanted is not null && exhausted ? wanted.Except(seen).Order().ToList() : [];
        return new ReplayReport(dryRun, replayed, notFound, failure, cancelled, incomplete);
    }

    private static void CheckLimit(int limit)
    {
        if (limit is < 1 or > MaxBatch) throw new AdminException($"limit must be between 1 and {MaxBatch}");
    }

    private async Task<IConnection> ConnectAsync(CancellationToken ct) =>
        await new ConnectionFactory { Uri = amqpUri }.CreateConnectionAsync(ct);

    private static string? Text(IDictionary<string, object?>? headers, string key) =>
        headers is not null && headers.TryGetValue(key, out var v) && v is not null
            ? v is byte[] b ? Encoding.UTF8.GetString(b) : v.ToString()
            : null;

    private static int Int(IDictionary<string, object?>? headers, string key) =>
        int.TryParse(Text(headers, key), out var n) ? n : 0;
}
