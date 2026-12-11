using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;

namespace PolyTransit.Scheduling;

/// <summary>
/// Portable, opaque identifier of a schedule (docs/adr/008-scheduling-abstraction.md). 1-128 characters of <c>[A-Za-z0-9._:-]</c>, so it is safe in a URL path,
/// a log line and a database key, and means the same thing to every provider and every language SDK.
/// </summary>
[JsonConverter(typeof(ScheduleIdJsonConverter))]
public readonly partial record struct ScheduleId
{
    public string Value { get; }

    public ScheduleId(string value)
    {
        if (!IsValid(value)) throw new ArgumentException($"'{value}' is not a valid schedule id (1-128 of A-Z a-z 0-9 . _ : -).", nameof(value));
        Value = value;
    }

    public static bool IsValid(string? value) => value is not null && Pattern().IsMatch(value);

    /// <summary>A fresh id: <c>sch_</c> followed by 32 hex digits.</summary>
    public static ScheduleId New() => new("sch_" + Guid.NewGuid().ToString("N"));

    public override string ToString() => Value ?? string.Empty;

    [GeneratedRegex(@"^[A-Za-z0-9._:-]{1,128}\z")]
    private static partial Regex Pattern();
}

/// <summary>Whether a schedule delivers an event (fan-out) or a command (one named endpoint).</summary>
[JsonConverter(typeof(JsonStringEnumConverter))]
public enum ScheduleKind { Event, Command }

/// <summary>
/// Lifecycle of a schedule. <c>Scheduled -> Dispatching -> Dispatched</c>; <c>Scheduled -> Cancelled</c>; a failed dispatch attempt returns
/// to <c>Scheduled</c> (retry) or ends in <c>Failed</c>. <c>Dispatched</c> means the broker confirmed the publish, not that anyone consumed it.
/// </summary>
[JsonConverter(typeof(JsonStringEnumConverter))]
public enum ScheduleStatus { Scheduled, Dispatching, Dispatched, Cancelled, Failed }

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum CreateOutcome
{
    /// <summary>A new schedule was stored.</summary>
    Created,
    /// <summary>The idempotency key was already used with identical content; the existing schedule is returned.</summary>
    AlreadyExists,
}

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum CancelOutcome
{
    Cancelled,
    /// <summary>It was already cancelled; cancelling is idempotent.</summary>
    AlreadyCancelled,
    /// <summary>Dispatch has begun or finished; the message may be (or has been) delivered. Nothing was changed.</summary>
    TooLate,
    NotFound,
}

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum RescheduleOutcome
{
    Rescheduled,
    /// <summary>Dispatch has begun or finished. Nothing was changed.</summary>
    TooLate,
    /// <summary>The schedule was cancelled; a cancelled schedule is never revived.</summary>
    Cancelled,
    NotFound,
}

/// <summary>Options for creating a schedule.</summary>
public sealed record ScheduleOptions
{
    /// <summary>
    /// Makes creation idempotent: the same key with the same content returns the existing schedule (<see cref="CreateOutcome.AlreadyExists"/>);
    /// the same key with different content throws <see cref="ScheduleConflictException"/>. Keys are scoped per owner.
    /// 1-200 characters, no control characters.
    /// </summary>
    public string? IdempotencyKey { get; init; }
    public string? CorrelationId { get; init; }
    public string? CausationId { get; init; }
}

/// <summary>Result of creating a schedule.</summary>
public sealed record ScheduleResult(ScheduleId Id, CreateOutcome Outcome, ScheduleStatus Status, DateTimeOffset DueAtUtc, Guid MessageId);

/// <summary>Result of a reschedule.</summary>
public sealed record RescheduleResult(RescheduleOutcome Outcome, DateTimeOffset? DueAtUtc);

/// <summary>A schedule as a provider reports it. Never contains the payload (it may be sensitive).</summary>
public sealed record ScheduleInfo(
    ScheduleId Id,
    ScheduleStatus Status,
    ScheduleKind Kind,
    string Contract,
    string ContractVersion,
    string? Endpoint,
    DateTimeOffset DueAtUtc,
    Guid MessageId,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? DispatchedAtUtc = null,
    int Attempts = 0,
    string? LastError = null);

/// <summary>
/// What a provider can do. An operation a provider does not support throws <see cref="SchedulerCapabilityException"/>; it is never approximated,
/// never dispatched early and never replaced by an immediate publish.
/// </summary>
public sealed record SchedulerCapabilities
{
    public required string Provider { get; init; }
    public bool Events { get; init; } = true;
    public bool Commands { get; init; } = true;
    public bool Cancel { get; init; } = true;
    public bool Reschedule { get; init; } = true;
    public bool IdempotentCreate { get; init; } = true;
    /// <summary>Survives a restart of the scheduler process. False only for in-memory fakes.</summary>
    public bool Durable { get; init; } = true;
    /// <summary>Enforces owner on read, cancel and reschedule.</summary>
    public bool OwnerChecks { get; init; }
}

/// <summary>A schedule id is a plain JSON string, so every language sees the same value.</summary>
public sealed class ScheduleIdJsonConverter : JsonConverter<ScheduleId>
{
    public override ScheduleId Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
        new(reader.GetString() ?? throw new JsonException("A schedule id must be a string."));

    public override void Write(Utf8JsonWriter writer, ScheduleId value, JsonSerializerOptions options) => writer.WriteStringValue(value.Value);

    public override ScheduleId ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) => Read(ref reader, typeToConvert, options);

    public override void WriteAsPropertyName(Utf8JsonWriter writer, ScheduleId value, JsonSerializerOptions options) => writer.WritePropertyName(value.Value);
}
