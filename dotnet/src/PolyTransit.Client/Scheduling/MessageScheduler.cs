using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Publishing;
using PolyTransit.Publishing;
using PolyTransit.Scheduling;

namespace PolyTransit.Client.Scheduling;

/// <summary>
/// <see cref="IMessageScheduler"/> over any <see cref="IScheduleProvider"/>. Runs the ordinary publish pipeline up to the transport
/// (<see cref="MessagePublisher.Prepare{T}"/>: declared type, serialization, local contract validation, envelope, correlation, trace headers),
/// freezes the result, and gives it to the provider. It never calls the transport and never falls back to an immediate publish.
/// </summary>
public sealed class MessageScheduler(
    MessagePublisher publisher,
    IScheduleProvider provider,
    SchedulingOptions schedulingOptions,
    ILogger<MessageScheduler> logger,
    TimeProvider? timeProvider = null) : IMessageScheduler, IRawMessageScheduler
{
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;

    public SchedulerCapabilities Capabilities => provider.Capabilities;

    public Task<ScheduleResult> ScheduleEventAsync<T>(T message, DateTimeOffset dueAtUtc, ScheduleOptions? options = null, CancellationToken cancellationToken = default)
    {
        Require(Capabilities.Events, "scheduling events");
        return CreateAsync(ScheduleKind.Event, message, null, dueAtUtc, options, cancellationToken);
    }

    public Task<ScheduleResult> ScheduleCommandAsync<T>(string endpoint, T command, DateTimeOffset dueAtUtc, ScheduleOptions? options = null, CancellationToken cancellationToken = default)
    {
        Require(Capabilities.Commands, "scheduling commands");
        CommandEndpoints.Validate(endpoint);   // a command always has a valid endpoint; null would silently become an event
        return CreateAsync(ScheduleKind.Command, command, endpoint, dueAtUtc, options, cancellationToken);
    }

    public Task<ScheduleInfo?> GetStatusAsync(ScheduleId id, CancellationToken cancellationToken = default) =>
        provider.GetAsync(Checked(id), schedulingOptions.Owner, cancellationToken);

    public Task<CancelOutcome> CancelAsync(ScheduleId id, CancellationToken cancellationToken = default)
    {
        Require(Capabilities.Cancel, "cancel");
        return provider.CancelAsync(Checked(id), schedulingOptions.Owner, cancellationToken);
    }

    public Task<RescheduleResult> RescheduleAsync(ScheduleId id, DateTimeOffset newDueAtUtc, CancellationToken cancellationToken = default)
    {
        Require(Capabilities.Reschedule, "reschedule");
        RequireUtc(newDueAtUtc);
        return provider.RescheduleAsync(Checked(id), schedulingOptions.Owner, newDueAtUtc, cancellationToken);
    }

    private async Task<ScheduleResult> CreateAsync<T>(
        ScheduleKind kind, T message, string? endpoint, DateTimeOffset dueAtUtc, ScheduleOptions? scheduleOptions, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        CheckRequest(kind, endpoint, dueAtUtc, scheduleOptions?.IdempotencyKey);
        cancellationToken.ThrowIfCancellationRequested();

        // The ordinary pipeline: refuses an undeclared type, validates against the cached contract, builds the envelope and headers.
        var prepared = publisher.Prepare(message, endpoint,
            new PublishOptions { CorrelationId = scheduleOptions?.CorrelationId, CausationId = scheduleOptions?.CausationId });
        return await SubmitAsync(kind, prepared, endpoint, dueAtUtc, scheduleOptions?.IdempotencyKey, schedulingOptions.Owner, cancellationToken);
    }

    public Task<ScheduleResult> CreateAsync(RawScheduleRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        Require(request.Kind == ScheduleKind.Event ? Capabilities.Events : Capabilities.Commands, request.Kind == ScheduleKind.Event ? "scheduling events" : "scheduling commands");
        if (request.Endpoint is not null) CommandEndpoints.Validate(request.Endpoint);
        CheckRequest(request.Kind, request.Endpoint, request.DueAtUtc, request.IdempotencyKey);
        cancellationToken.ThrowIfCancellationRequested();
        var prepared = publisher.PrepareDynamic(new PolyTransit.Contracts.ContractIdentity(request.Contract, request.ContractVersion), request.Payload, request.Endpoint,
            new PublishOptions { CorrelationId = request.CorrelationId, CausationId = request.CausationId });
        return SubmitAsync(request.Kind, prepared, request.Endpoint, request.DueAtUtc, request.IdempotencyKey, request.Owner, cancellationToken);
    }

    public Task<ScheduleInfo?> GetAsync(ScheduleId id, string owner, CancellationToken cancellationToken = default) =>
        provider.GetAsync(Checked(id), owner, cancellationToken);

    public Task<CancelOutcome> CancelAsync(ScheduleId id, string owner, CancellationToken cancellationToken = default)
    {
        Require(Capabilities.Cancel, "cancel");
        return provider.CancelAsync(Checked(id), owner, cancellationToken);
    }

    public Task<RescheduleResult> RescheduleAsync(ScheduleId id, string owner, DateTimeOffset newDueAtUtc, CancellationToken cancellationToken = default)
    {
        Require(Capabilities.Reschedule, "reschedule");
        RequireUtc(newDueAtUtc);
        return provider.RescheduleAsync(Checked(id), owner, newDueAtUtc, cancellationToken);
    }

    private void CheckRequest(ScheduleKind kind, string? endpoint, DateTimeOffset dueAtUtc, string? key)
    {
        if ((kind == ScheduleKind.Command) != (endpoint is not null)) throw new ArgumentException("A command needs an endpoint; an event must not have one.", nameof(endpoint));
        RequireUtc(dueAtUtc);
        if (key is null) return;
        Require(Capabilities.IdempotentCreate, "idempotent creation");
        if (key.Length is < 1 or > 200 || key.Any(char.IsControl))
            throw new ArgumentException("An idempotency key is 1-200 characters with no control characters.", nameof(key));
    }

    private async Task<ScheduleResult> SubmitAsync(
        ScheduleKind kind, PreparedMessage prepared, string? endpoint, DateTimeOffset dueAtUtc, string? key, string? owner, CancellationToken cancellationToken)
    {
        var (contract, version, fingerprint) = Describe(prepared, kind, dueAtUtc);

        var submission = new ScheduleSubmission(
            ScheduleId.New(), kind, contract, version, endpoint, dueAtUtc, prepared.MessageId, prepared.Body, prepared.Headers,
            _time.GetUtcNow(), key, fingerprint, owner);

        var result = await provider.CreateAsync(submission, cancellationToken);
        if (result.Outcome == CreateOutcome.Created)
            logger.LogInformation("Scheduled {Kind} {Contract} as {ScheduleId} for {DueAtUtc:O} (provider {Provider})",
                kind, contract, result.Id, result.DueAtUtc, Capabilities.Provider);
        else
            logger.LogInformation("Schedule {ScheduleId} already existed for this idempotency key; nothing new was scheduled ({Kind} {Contract}, provider {Provider})",
                result.Id, kind, contract, Capabilities.Provider);
        return result;
    }

    /// <summary>The fingerprint covers what the caller asked for; message id and timestamp differ per attempt, so they are excluded.</summary>
    private static (string Contract, string Version, string Fingerprint) Describe(PreparedMessage prepared, ScheduleKind kind, DateTimeOffset dueAtUtc)
    {
        using var envelope = JsonDocument.Parse(prepared.Body);
        var root = envelope.RootElement;
        var version = root.GetProperty("contractVersion").GetString()!;
        var payload = root.GetProperty("payload").GetRawText();
        var canonical = $"{kind}\n{prepared.Contract}\n{version}\n{prepared.Endpoint}\n{dueAtUtc.UtcTicks}\n{payload}";
        return (prepared.Contract, version, Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(canonical))).ToLowerInvariant());
    }

    private void Require(bool supported, string capability)
    {
        if (!supported) throw new SchedulerCapabilityException(Capabilities.Provider, capability);
    }

    private static void RequireUtc(DateTimeOffset value)
    {
        if (value.Offset != TimeSpan.Zero)
            throw new ArgumentException("A due time must be a UTC instant (offset zero); convert it with ToUniversalTime().", nameof(value));
    }

    private static ScheduleId Checked(ScheduleId id) =>
        ScheduleId.IsValid(id.Value) ? id : throw new ArgumentException("A default ScheduleId is not valid.", nameof(id));
}
