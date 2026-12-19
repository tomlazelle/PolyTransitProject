using System.Reflection;
using System.Security.Claims;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Http.Features;
using PolyTransit.Contracts;
using PolyTransit.Publishing;
using PolyTransit.Scheduling;

namespace PolyTransit.SchedulingGateway;

/// <summary>
/// The v1 control API (ADR 012, dotnet/src/PolyTransit.SchedulingGateway/openapi.v1.json). The gateway validates and authorizes, then hands every
/// operation to the configured provider; it stores and schedules nothing itself. Accepted (202) means the schedule is durable in the provider, not that
/// the message has been published or delivered.
/// </summary>
public static partial class GatewayEndpoints
{
    public const string ApiVersion = "1";

    [GeneratedRegex(@"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]00:00)\z")]
    private static partial Regex UtcInstant();

    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public static void MapSchedulingGateway(this WebApplication app)
    {
        var options = app.Services.GetRequiredService<GatewayOptions>();
        var access = app.Services.GetRequiredService<GatewayAccess>();

        // Liveness only: it says nothing about schedules. Readiness is the runtime and the provider answering.
        app.MapGet("/health", () => Results.Ok(new { status = "ok" })).AllowAnonymous();
        app.MapGet("/v1/openapi.json", () => Results.Text(OpenApi(), "application/json")).AllowAnonymous();

        var v1 = app.MapGroup("/v1");
        if (access.Enabled) v1.RequireAuthorization();   // 401 without a valid token

        v1.MapGet("/capabilities", (IRawMessageScheduler scheduler, HttpContext http) =>
        {
            if (Deny(access, http.User, ScheduleAction.Read, null) is { } denied) return denied;
            var c = scheduler.Capabilities;
            return Results.Json(new
            {
                apiVersion = ApiVersion,
                provider = c.Provider,
                transport = options.Transport.Id(),
                events = c.Events,
                commands = c.Commands,
                cancel = c.Cancel,
                reschedule = c.Reschedule,
                idempotentCreate = c.IdempotentCreate,
                durable = c.Durable,
                ownerChecks = c.OwnerChecks,
                contracts = options.Contracts.Select(x => new { name = x.Name, version = x.Version }),
                maxBodyBytes = options.MaxBodyBytes,
            }, Json);
        });

        v1.MapPost("/schedules", async (HttpContext http, IRawMessageScheduler scheduler, ILogger<GatewayLog> logger) =>
        {
            if (Deny(access, http.User, ScheduleAction.Create, null) is { } scopeDenied) return scopeDenied;   // before the body is read or parsed
            if (!TryParseCreate(await ReadBodyAsync(http, options.MaxBodyBytes), out var req, out var problem)) return problem!;
            if (Deny(access, http.User, ScheduleAction.Create, req!.Contract) is { } denied) return denied;   // namespace, before revealing what is served
            if (!options.Contracts.Contains(new ContractIdentity(req.Contract, req.ContractVersion)))
                return Problem(422, "contract_not_served", "This gateway does not accept schedules for that contract and version.");
            var owner = access.OwnerOf(http.User)!;
            return await Guard(http, logger, async () =>
            {
                var result = await scheduler.CreateAsync(req with { Owner = owner }, http.RequestAborted);
                var body = new
                {
                    id = result.Id.Value,
                    outcome = Wire(result.Outcome),
                    status = Wire(result.Status),
                    dueAtUtc = Instant(result.DueAtUtc),
                    messageId = result.MessageId,
                    // Spelled out so no client mistakes acceptance for delivery (ADR 008 / 012).
                    delivery = "not-confirmed",
                };
                http.Response.Headers.Location = $"/v1/schedules/{result.Id.Value}";
                return Results.Json(body, Json, statusCode: result.Outcome == CreateOutcome.Created ? StatusCodes.Status202Accepted : StatusCodes.Status200OK);
            });
        }).WithMetadata(new Microsoft.AspNetCore.Mvc.RequestSizeLimitAttribute(options.MaxBodyBytes));

        v1.MapGet("/schedules/{id}", async (string id, HttpContext http, IRawMessageScheduler scheduler, ILogger<GatewayLog> logger) =>
        {
            if (Deny(access, http.User, ScheduleAction.Read, null) is { } denied) return denied;
            if (!ScheduleId.IsValid(id)) return Problem(400, "invalid_request", "The schedule id is not valid.");
            return await Guard(http, logger, async () =>
            {
                var info = await VisibleAsync(scheduler, access, http.User, id, ScheduleAction.Read, http.RequestAborted);
                return info is null ? NotFound() : Results.Json(Describe(info), Json);
            });
        });

        v1.MapPost("/schedules/{id}/cancel", async (string id, HttpContext http, IRawMessageScheduler scheduler, ILogger<GatewayLog> logger) =>
        {
            if (Deny(access, http.User, ScheduleAction.Cancel, null) is { } denied) return denied;
            if (!ScheduleId.IsValid(id)) return Problem(400, "invalid_request", "The schedule id is not valid.");
            return await Guard(http, logger, async () =>
            {
                if (await VisibleAsync(scheduler, access, http.User, id, ScheduleAction.Cancel, http.RequestAborted) is null) return NotFound();
                var outcome = await scheduler.CancelAsync(new ScheduleId(id), access.OwnerOf(http.User)!, http.RequestAborted);
                return outcome switch
                {
                    CancelOutcome.Cancelled or CancelOutcome.AlreadyCancelled => Results.Json(new { id, outcome = Wire(outcome) }, Json),
                    CancelOutcome.TooLate => Problem(409, "too_late", "Dispatch has begun or finished; the schedule was not changed and the message may be or have been delivered."),
                    _ => NotFound(),
                };
            });
        });

        v1.MapPost("/schedules/{id}/reschedule", async (string id, HttpContext http, IRawMessageScheduler scheduler, ILogger<GatewayLog> logger) =>
        {
            if (Deny(access, http.User, ScheduleAction.Reschedule, null) is { } denied) return denied;
            if (!ScheduleId.IsValid(id)) return Problem(400, "invalid_request", "The schedule id is not valid.");
            if (!TryParseReschedule(await ReadBodyAsync(http, options.MaxBodyBytes), out var due, out var problem)) return problem!;
            return await Guard(http, logger, async () =>
            {
                if (await VisibleAsync(scheduler, access, http.User, id, ScheduleAction.Reschedule, http.RequestAborted) is null) return NotFound();
                var result = await scheduler.RescheduleAsync(new ScheduleId(id), access.OwnerOf(http.User)!, due, http.RequestAborted);
                return result.Outcome switch
                {
                    RescheduleOutcome.Rescheduled => Results.Json(new { id, outcome = Wire(result.Outcome), dueAtUtc = Instant(result.DueAtUtc!.Value) }, Json),
                    RescheduleOutcome.TooLate => Problem(409, "too_late", "Dispatch has begun or finished; the schedule was not changed."),
                    RescheduleOutcome.Cancelled => Problem(409, "cancelled", "The schedule was cancelled; a cancelled schedule is never revived."),
                    _ => NotFound(),
                };
            });
        });
    }

    // ---- helpers ------------------------------------------------------------------------------------------------

    /// <summary>The schedule if it exists, belongs to the caller and is in a namespace the caller may use; otherwise null (never a 403, so existence does not leak).</summary>
    private static async Task<ScheduleInfo?> VisibleAsync(IRawMessageScheduler scheduler, GatewayAccess access, ClaimsPrincipal user, string id, ScheduleAction action, CancellationToken ct)
    {
        var info = await scheduler.GetAsync(new ScheduleId(id), access.OwnerOf(user)!, ct);
        return info is not null && access.Check(user, action, info.Contract) == AccessDecision.Allowed ? info : null;
    }

    private static IResult? Deny(GatewayAccess access, ClaimsPrincipal user, ScheduleAction action, string? contract) => access.Check(user, action, contract) switch
    {
        AccessDecision.Allowed => null,
        AccessDecision.NoOwner => Problem(403, "forbidden", "The token identifies no owner (a 'tenant' or 'sub' claim is required)."),
        _ => Problem(403, "forbidden", "The token lacks the scope or the contract namespace this operation needs."),
    };

    /// <summary>Maps provider and pipeline failures to the documented errors. Payload values are never echoed or logged.</summary>
    private static async Task<IResult> Guard(HttpContext http, ILogger logger, Func<Task<IResult>> action)
    {
        try { return await action(); }
        catch (ContractValidationException ex)
        {
            return Results.Json(new
            {
                code = "contract_invalid",
                message = "The payload does not satisfy the contract.",
                errors = ex.Errors.Select(e => new { path = e.Path, message = e.Message }),
            }, Json, statusCode: 422);
        }
        catch (ScheduleBodyTooLargeException) { return Problem(413, "body_too_large", "The scheduled message is larger than the configured maximum body size."); }
        catch (ScheduleConflictException) { return Problem(409, "idempotency_conflict", "This idempotency key was already used with different content."); }
        catch (SchedulerCapabilityException ex) { return Problem(501, "unsupported", $"The configured scheduler does not support {ex.Capability}."); }
        catch (OperationCanceledException) when (http.RequestAborted.IsCancellationRequested) { return Problem(499, "cancelled", "The request was cancelled."); }
        catch (Exception ex)
        {
            logger.LogError(ex, "The scheduling backend failed");   // the exception may name storage details, so it is logged, not returned
            return Problem(503, "scheduler_unavailable", "The scheduling backend is unavailable; nothing was changed. Retry later.");
        }
    }

    private static IResult NotFound() => Problem(404, "not_found", "No such schedule.");

    private static IResult Problem(int status, string code, string message) => Results.Json(new { code, message }, Json, statusCode: status);

    private static readonly JsonDocumentOptions Strict = new() { AllowDuplicateProperties = false, MaxDepth = 32 };

    /// <summary>Reads at most <paramref name="max"/> bytes. Oversize is 413, malformed (or duplicate-keyed) JSON is 400, a vanished client is a quiet 499.</summary>
    private static async Task<(JsonDocument? Doc, IResult? Error)> ReadBodyAsync(HttpContext http, long max)
    {
        var tooLarge = Problem(413, "invalid_request", "The request body is too large.");
        if (http.Request.ContentLength > max) return (null, tooLarge);
        try
        {
            using var limited = new MemoryStream();
            var buffer = new byte[8192];
            int read;
            while ((read = await http.Request.Body.ReadAsync(buffer, http.RequestAborted)) > 0)
            {
                limited.Write(buffer, 0, read);
                if (limited.Length > max) return (null, tooLarge);
            }
            return (JsonDocument.Parse(limited.ToArray(), Strict), null);
        }
        catch (JsonException) { return (null, Problem(400, "invalid_request", "The request body is not valid JSON (or repeats a property name).")); }
        catch (OperationCanceledException) { return (null, Problem(499, "cancelled", "The request was cancelled.")); }
        catch (Microsoft.AspNetCore.Http.BadHttpRequestException) { return (null, tooLarge); }
        catch (IOException) { return (null, Problem(499, "cancelled", "The request was cancelled.")); }
    }

    /// <summary>The payload with object keys sorted ordinally and no whitespace; values (including number text) are otherwise untouched.</summary>
    private static byte[] Canonical(JsonElement payload)
    {
        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream))
            WriteCanonical(writer, payload);
        return stream.ToArray();
    }

    private static void WriteCanonical(Utf8JsonWriter writer, JsonElement value)
    {
        switch (value.ValueKind)
        {
            case JsonValueKind.Object:
                writer.WriteStartObject();
                foreach (var p in value.EnumerateObject().OrderBy(p => p.Name, StringComparer.Ordinal)) { writer.WritePropertyName(p.Name); WriteCanonical(writer, p.Value); }
                writer.WriteEndObject();
                break;
            case JsonValueKind.Array:
                writer.WriteStartArray();
                foreach (var e in value.EnumerateArray()) WriteCanonical(writer, e);
                writer.WriteEndArray();
                break;
            default:
                value.WriteTo(writer);
                break;
        }
    }

    private static bool TryParseCreate(
        (JsonDocument? Doc, IResult? Error) body, out RawScheduleRequest? request, out IResult? problem)
    {
        request = null;
        problem = null;
        using var doc = body.Doc;
        if (doc is null) { problem = body.Error!; return false; }
        if (doc.RootElement.ValueKind != JsonValueKind.Object) { problem = Problem(400, "invalid_request", "The request body must be a JSON object."); return false; }
        var root = doc.RootElement;

        IResult Bad(string message) => Problem(400, "invalid_request", message);
        string? Str(string name, out bool wrongType)
        {
            wrongType = false;
            if (!root.TryGetProperty(name, out var v) || v.ValueKind == JsonValueKind.Null) return null;
            if (v.ValueKind != JsonValueKind.String) { wrongType = true; return null; }
            return v.GetString();
        }

        var kindText = Str("kind", out var bad1); var contract = Str("contract", out var bad2); var version = Str("contractVersion", out var bad3);
        var endpoint = Str("endpoint", out var bad4); var due = Str("dueAtUtc", out var bad5); var key = Str("idempotencyKey", out var bad6);
        var correlation = Str("correlationId", out var bad7); var causation = Str("causationId", out var bad8);
        if (bad1 || bad2 || bad3 || bad4 || bad5 || bad6 || bad7 || bad8) { problem = Bad("kind, contract, contractVersion, endpoint, dueAtUtc, idempotencyKey, correlationId and causationId must be strings."); return false; }
        var kind = kindText switch { "event" => ScheduleKind.Event, "command" => ScheduleKind.Command, _ => (ScheduleKind?)null };
        if (kind is null) { problem = Bad("kind must be 'event' or 'command'."); return false; }
        if (string.IsNullOrEmpty(contract) || string.IsNullOrEmpty(version)) { problem = Bad("contract and contractVersion are required."); return false; }
        if (!root.TryGetProperty("payload", out var payload) || payload.ValueKind != JsonValueKind.Object) { problem = Bad("payload is required and must be a JSON object."); return false; }
        if (!TryParseDue(due, out var dueAt)) { problem = Bad("dueAtUtc is required and must be an RFC 3339 instant in UTC (ending in Z or +00:00)."); return false; }
        if (kind == ScheduleKind.Command)
        {
            if (endpoint is null) { problem = Bad("A command needs an endpoint."); return false; }
            try { CommandEndpoints.Validate(endpoint); }
            catch (ArgumentException) { problem = Bad("endpoint is not a valid endpoint name."); return false; }
        }
        else if (endpoint is not null) { problem = Bad("An event must not have an endpoint."); return false; }
        if (key is not null && (key.Length is < 1 or > 200 || key.Any(char.IsControl))) { problem = Bad("idempotencyKey must be 1-200 characters with no control characters."); return false; }
        if (correlation is { Length: > 200 } || causation is { Length: > 200 }) { problem = Bad("correlationId and causationId are at most 200 characters."); return false; }

        ContractIdentity identity;
        try { identity = new ContractIdentity(contract, version); }
        catch (ArgumentException) { problem = Bad("contract or contractVersion is not valid."); return false; }

        // Canonical form (keys sorted, no whitespace): what is validated and stored, and what the idempotency fingerprint hashes, so a retry that merely
        // re-serialized the same payload is the same request.
        request = new RawScheduleRequest(kind.Value, identity.Name, identity.Version, endpoint, dueAt, Canonical(payload), "", key, correlation, causation);
        return true;
    }

    private static bool TryParseReschedule((JsonDocument? Doc, IResult? Error) body, out DateTimeOffset due, out IResult? problem)
    {
        due = default;
        problem = null;
        using var doc = body.Doc;
        if (doc is null) { problem = body.Error!; return false; }
        var ok = doc.RootElement.ValueKind == JsonValueKind.Object && doc.RootElement.TryGetProperty("dueAtUtc", out var v) && v.ValueKind == JsonValueKind.String && TryParseDue(v.GetString(), out due);
        if (!ok) problem = Problem(400, "invalid_request", "dueAtUtc is required and must be an RFC 3339 instant in UTC (ending in Z or +00:00).");
        return ok;
    }

    private static bool TryParseDue(string? text, out DateTimeOffset due)
    {
        due = default;
        if (text is null || !UtcInstant().IsMatch(text)) return false;
        return DateTimeOffset.TryParse(text, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.RoundtripKind, out due) && due.Offset == TimeSpan.Zero;
    }

    private static object Describe(ScheduleInfo i) => new
    {
        id = i.Id.Value,
        status = Wire(i.Status),
        kind = Wire(i.Kind),
        contract = i.Contract,
        contractVersion = i.ContractVersion,
        endpoint = i.Endpoint,
        dueAtUtc = Instant(i.DueAtUtc),
        messageId = i.MessageId,
        createdAtUtc = Instant(i.CreatedAtUtc),
        dispatchedAtUtc = i.DispatchedAtUtc is { } d ? Instant(d) : null,
        attempts = i.Attempts,
        // The provider's error text can name broker hosts or storage details, so callers get a fixed marker; the detail is in the gateway's logs.
        lastError = i.LastError is null ? null : "dispatch failed; see the scheduler's logs",
        // The payload is never returned: it may be sensitive and the caller already has it.
    };

    private static string Wire<T>(T value) where T : struct, Enum => JsonNamingPolicy.CamelCase.ConvertName(value.ToString());

    /// <summary>One format for every instant: UTC, millisecond precision, trailing Z.</summary>
    private static string Instant(DateTimeOffset value) => value.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", System.Globalization.CultureInfo.InvariantCulture);

    private static string OpenApi()
    {
        using var stream = Assembly.GetExecutingAssembly().GetManifestResourceStream("openapi.json")!;
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}

/// <summary>Logger category for the gateway endpoints.</summary>
public sealed class GatewayLog;
