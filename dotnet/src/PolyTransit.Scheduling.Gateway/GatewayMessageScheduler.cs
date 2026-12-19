using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using PolyTransit.Client.Serialization;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using PolyTransit.Publishing;
using PolyTransit.Serialization;

namespace PolyTransit.Scheduling.Gateway;

/// <summary>
/// <see cref="IMessageScheduler"/> over the HTTP scheduling gateway (docs/scheduling-gateway.md), the same client Python, TypeScript and Go use. The message type carries its contract in
/// <see cref="MessageContractAttribute"/>; the payload is serialized with the SDK's canonical JSON and the gateway validates it, freezes it and dispatches it on its own transport.
/// Call <see cref="OpenAsync"/> (the hosted service of <c>AddGatewayScheduling</c> does) before use: it reads the gateway's capabilities and refuses an API version other than 1.
/// </summary>
public sealed partial class GatewayMessageScheduler : IMessageScheduler, IDisposable
{
    private const string ApiVersion = "1";
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private readonly HttpClient _http;
    private readonly GatewaySchedulingOptions _options;
    private readonly IMessageSerializer _serializer;
    private readonly bool _ownsClient;
    private readonly Uri _baseUri;
    private volatile SchedulerCapabilities? _capabilities;

    public GatewayMessageScheduler(HttpClient http, GatewaySchedulingOptions options, IMessageSerializer? serializer = null, bool ownsClient = false)
    {
        ArgumentNullException.ThrowIfNull(http);
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _http = http;
        _options = options;
        _serializer = serializer ?? new SystemTextJsonMessageSerializer();
        _ownsClient = ownsClient;
        _baseUri = new Uri(options.BaseUrl!.TrimEnd('/') + "/");
    }

    /// <summary>The broker the gateway reports it dispatches to; null before <see cref="OpenAsync"/> or from a gateway that reports none.</summary>
    public string? Transport { get; private set; }

    /// <summary>The largest request body the gateway accepts, from its capabilities (null before <see cref="OpenAsync"/>).</summary>
    public long? MaxBodyBytes { get; private set; }

    public SchedulerCapabilities Capabilities =>
        _capabilities ?? throw new InvalidOperationException("The gateway scheduler has not been opened: call OpenAsync (the AddGatewayScheduling hosted service does) first.");

    /// <summary>Reads <c>GET /v1/capabilities</c>, refuses an API version other than 1 and a gateway for another transport than <see cref="GatewaySchedulingOptions.ExpectedTransport"/>.</summary>
    public async Task OpenAsync(CancellationToken cancellationToken = default)
    {
        var (status, body) = await SendAsync(HttpMethod.Get, "v1/capabilities", null, write: false, cancellationToken);
        if (status != HttpStatusCode.OK || body is not { ValueKind: JsonValueKind.Object } caps) throw Error(status, body, write: false);
        var provider = Text(caps, "provider") ?? "gateway";
        if (Text(caps, "apiVersion") != ApiVersion)
            throw new SchedulerCapabilityException(provider, $"API version '{Text(caps, "apiVersion")}' (this client speaks {ApiVersion})");
        var transport = Text(caps, "transport");
        if (_options.ExpectedTransport is { Length: > 0 } expected && transport is not null && !string.Equals(transport, expected.Trim(), StringComparison.OrdinalIgnoreCase))
            throw new SchedulerTransportMismatchException(expected, transport);
        Transport = transport;
        MaxBodyBytes = caps.TryGetProperty("maxBodyBytes", out var max) && max.ValueKind == JsonValueKind.Number && max.TryGetInt64(out var bytes) ? bytes : null;
        _capabilities = new SchedulerCapabilities
        {
            Provider = provider,
            Events = Flag(caps, "events"), Commands = Flag(caps, "commands"), Cancel = Flag(caps, "cancel"), Reschedule = Flag(caps, "reschedule"),
            IdempotentCreate = Flag(caps, "idempotentCreate"), Durable = Flag(caps, "durable"), OwnerChecks = Flag(caps, "ownerChecks"),
        };
    }

    public async Task<ScheduleResult> ScheduleEventAsync<T>(T message, DateTimeOffset dueAtUtc, ScheduleOptions? options = null, CancellationToken cancellationToken = default)
    {
        await EnsureOpenAsync(cancellationToken);
        Require(Capabilities.Events, "scheduling events");
        return await CreateAsync("event", message, null, dueAtUtc, options, cancellationToken);
    }

    public async Task<ScheduleResult> ScheduleCommandAsync<T>(string endpoint, T command, DateTimeOffset dueAtUtc, ScheduleOptions? options = null, CancellationToken cancellationToken = default)
    {
        await EnsureOpenAsync(cancellationToken);
        Require(Capabilities.Commands, "scheduling commands");
        CommandEndpoints.Validate(endpoint);
        return await CreateAsync("command", command, endpoint, dueAtUtc, options, cancellationToken);
    }

    /// <summary>Opens the scheduler on first use when start could not reach the gateway.</summary>
    private Task EnsureOpenAsync(CancellationToken cancellationToken) => _capabilities is null ? OpenAsync(cancellationToken) : Task.CompletedTask;

    public async Task<ScheduleInfo?> GetStatusAsync(ScheduleId id, CancellationToken cancellationToken = default)
    {
        await EnsureOpenAsync(cancellationToken);
        var (status, body) = await SendAsync(HttpMethod.Get, $"v1/schedules/{id}", null, write: false, cancellationToken);
        if (status == HttpStatusCode.NotFound && Code(body) == "not_found") return null;
        if (status != HttpStatusCode.OK || body is not { ValueKind: JsonValueKind.Object } d) throw Error(status, body, write: false);
        try
        {
            return new ScheduleInfo(
                new ScheduleId(d.GetProperty("id").GetString()!), Enum.Parse<ScheduleStatus>(d.GetProperty("status").GetString()!, true), Enum.Parse<ScheduleKind>(d.GetProperty("kind").GetString()!, true),
                d.GetProperty("contract").GetString()!, d.GetProperty("contractVersion").GetString()!, Text(d, "endpoint"), Instant(d.GetProperty("dueAtUtc")),
                Guid.Parse(d.GetProperty("messageId").GetString()!), Instant(d.GetProperty("createdAtUtc")),
                d.TryGetProperty("dispatchedAtUtc", out var at) && at.ValueKind == JsonValueKind.String ? Instant(at) : null,
                d.TryGetProperty("attempts", out var attempts) && attempts.ValueKind == JsonValueKind.Number ? attempts.GetInt32() : 0, Text(d, "lastError"));
        }
        catch (Exception ex) when (ex is KeyNotFoundException or FormatException or InvalidOperationException or ArgumentException)
        {
            throw new SchedulerUnavailableException($"The scheduling gateway returned an unreadable status response: {ex.Message}", inner: ex);
        }
    }

    public async Task<CancelOutcome> CancelAsync(ScheduleId id, CancellationToken cancellationToken = default)
    {
        await EnsureOpenAsync(cancellationToken);
        Require(Capabilities.Cancel, "cancel");
        var (status, body) = await SendAsync(HttpMethod.Post, $"v1/schedules/{id}/cancel", null, write: true, cancellationToken);
        if (status == HttpStatusCode.OK && body is { ValueKind: JsonValueKind.Object } d && Text(d, "outcome") is { } outcome && Enum.TryParse<CancelOutcome>(outcome, true, out var parsed)) return parsed;
        if (status == HttpStatusCode.NotFound && Code(body) == "not_found") return CancelOutcome.NotFound;
        if (status == HttpStatusCode.Conflict && Code(body) == "too_late") return CancelOutcome.TooLate;
        if (status == HttpStatusCode.OK) throw new SchedulerUnavailableException("The scheduling gateway returned an unreadable cancel response.");
        throw Error(status, body, write: true);
    }

    public async Task<RescheduleResult> RescheduleAsync(ScheduleId id, DateTimeOffset newDueAtUtc, CancellationToken cancellationToken = default)
    {
        await EnsureOpenAsync(cancellationToken);
        Require(Capabilities.Reschedule, "reschedule");
        RequireUtc(newDueAtUtc);
        var (status, body) = await SendAsync(HttpMethod.Post, $"v1/schedules/{id}/reschedule", new { dueAtUtc = FormatInstant(newDueAtUtc) }, write: true, cancellationToken);
        if (status == HttpStatusCode.OK && body is { ValueKind: JsonValueKind.Object } d && Text(d, "outcome") is { } outcome && Enum.TryParse<RescheduleOutcome>(outcome, true, out var parsed)
            && d.TryGetProperty("dueAtUtc", out var due) && due.ValueKind == JsonValueKind.String)
            return new RescheduleResult(parsed, Instant(due));
        if (status == HttpStatusCode.NotFound && Code(body) == "not_found") return new RescheduleResult(RescheduleOutcome.NotFound, null);
        if (status == HttpStatusCode.Conflict && Code(body) == "too_late") return new RescheduleResult(RescheduleOutcome.TooLate, null);
        if (status == HttpStatusCode.Conflict && Code(body) == "cancelled") return new RescheduleResult(RescheduleOutcome.Cancelled, null);
        if (status == HttpStatusCode.OK) throw new SchedulerUnavailableException("The scheduling gateway returned an unreadable reschedule response.");
        throw Error(status, body, write: true);
    }

    public void Dispose()
    {
        if (_ownsClient) _http.Dispose();
    }

    // -- create -------------------------------------------------------------------------------------------------------------------------------------------------

    private async Task<ScheduleResult> CreateAsync<T>(string kind, T message, string? endpoint, DateTimeOffset dueAtUtc, ScheduleOptions? options, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        var contract = ContractOf(typeof(T)) ?? ContractOf(message.GetType())
            ?? throw new InvalidOperationException($"{typeof(T).FullName} has no [MessageContract(name, Version = ...)] attribute, so the gateway cannot tell which contract it is.");
        RequireUtc(dueAtUtc);
        var key = options?.IdempotencyKey;
        if (key is not null)
        {
            Require(Capabilities.IdempotentCreate, "idempotent creation");
            if (key.Length is < 1 or > 200 || key.Any(char.IsControl)) throw new ArgumentException("An idempotency key is 1-200 characters with no control characters.", nameof(options));
        }

        using var payload = JsonDocument.Parse(_serializer.Serialize(message));
        var body = new Dictionary<string, object?>
        {
            ["kind"] = kind, ["contract"] = contract.Name, ["contractVersion"] = contract.Version, ["dueAtUtc"] = FormatInstant(dueAtUtc), ["payload"] = payload.RootElement,
        };
        if (endpoint is not null) body["endpoint"] = endpoint;
        if (key is not null) body["idempotencyKey"] = key;
        if (options?.CorrelationId is { } correlation) body["correlationId"] = correlation;
        if (options?.CausationId is { } causation) body["causationId"] = causation;

        var (status, data) = await SendAsync(HttpMethod.Post, "v1/schedules", body, write: true, cancellationToken);
        if (status is HttpStatusCode.OK or HttpStatusCode.Accepted && data is { ValueKind: JsonValueKind.Object } d)
        {
            try
            {
                return new ScheduleResult(new ScheduleId(d.GetProperty("id").GetString()!), Enum.Parse<CreateOutcome>(d.GetProperty("outcome").GetString()!, true),
                    Enum.Parse<ScheduleStatus>(d.GetProperty("status").GetString()!, true), Instant(d.GetProperty("dueAtUtc")), Guid.Parse(d.GetProperty("messageId").GetString()!));
            }
            catch (Exception ex) when (ex is KeyNotFoundException or FormatException or InvalidOperationException or ArgumentException)
            {
                throw new SchedulerUnavailableException($"The scheduling gateway returned an unreadable create response: {ex.Message}", inner: ex);
            }
        }
        if (status == HttpStatusCode.Conflict && Code(data) == "idempotency_conflict") throw new ScheduleConflictException(key ?? "");
        if (status == HttpStatusCode.UnprocessableEntity && Code(data) == "contract_invalid")
            throw new ContractValidationException(new ContractIdentity(contract.Name, contract.Version), typeof(T).FullName, ValidationErrors(data));
        throw Error(status, data, write: true);
    }

    // -- plumbing -----------------------------------------------------------------------------------------------------------------------------------------------

    private async Task<(HttpStatusCode Status, JsonElement? Body)> SendAsync(HttpMethod method, string path, object? body, bool write, CancellationToken cancellationToken)
    {
        using var request = new HttpRequestMessage(method, new Uri(_baseUri, path));
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
        var token = await TokenAsync(cancellationToken);
        if (token is not null) request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        if (body is not null) request.Content = new StringContent(JsonSerializer.Serialize(body, Json), Encoding.UTF8, "application/json");
        HttpResponseMessage response;
        string text;
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(_options.Timeout);
        try { response = await _http.SendAsync(request, timeout.Token); text = await response.Content.ReadAsStringAsync(timeout.Token); }
        catch (HttpRequestException ex) when (ex.InnerException is System.Net.Sockets.SocketException { SocketErrorCode: System.Net.Sockets.SocketError.ConnectionRefused or System.Net.Sockets.SocketError.HostNotFound or System.Net.Sockets.SocketError.HostUnreachable or System.Net.Sockets.SocketError.NetworkUnreachable } || ex.HttpRequestError is HttpRequestError.NameResolutionError)
        {
            throw new SchedulerUnavailableException($"The scheduling gateway is unreachable ({ex.GetType().Name}); the request was not sent.", maybeApplied: false, ex);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or IOException && !cancellationToken.IsCancellationRequested)
        {
            // The request may have reached the gateway: the outcome of a write is unknown.
            throw new SchedulerUnavailableException($"The scheduling gateway did not answer ({ex.GetType().Name}){(write ? "; the request may have been applied." : ".")}", maybeApplied: write, ex);
        }
        using (response)
        {
            JsonElement? parsed = null;
            if (text.Length > 0)
            {
                try { parsed = JsonDocument.Parse(text).RootElement.Clone(); } catch (JsonException) { }
            }
            return (response.StatusCode, parsed);
        }
    }

    private async ValueTask<string?> TokenAsync(CancellationToken cancellationToken)
    {
        string? token;
        try { token = _options.TokenProvider is { } provider ? await provider(cancellationToken) : _options.Token; }
        catch (Exception ex) when (ex is not OperationCanceledException) { throw new SchedulerAuthException($"The scheduling token callback failed ({ex.GetType().Name}).", ex); }
        token = token?.Trim();
        if (string.IsNullOrEmpty(token)) return null;
        // Checked here so no message ever contains the token.
        if (!SafeToken().IsMatch(token)) throw new SchedulerAuthException("The configured scheduling token contains whitespace or non-ASCII characters and is not a valid bearer token.");
        return token;
    }

    private static SchedulingGatewayException Error(HttpStatusCode status, JsonElement? body, bool write)
    {
        var code = Code(body);
        var message = body is { ValueKind: JsonValueKind.Object } d && Text(d, "message") is { } m ? m : "";
        var http = (int)status;
        if (http is 401 or 403) return new SchedulerAuthException($"The scheduling gateway refused the request (HTTP {http}{(code.Length > 0 ? ", " + code : "")}): {message}");
        if (http is 400 or 413 or 422 || code is "invalid_request" or "contract_not_served" or "contract_invalid") return new ScheduleRejectedException(code.Length > 0 ? code : $"http_{http}", message);
        if (http == 404) return new ScheduleRejectedException(code.Length > 0 ? code : "not_found", message.Length > 0 ? message : "not found");
        if (code == "scheduler_unavailable" || !write)
            return new SchedulerUnavailableException($"The scheduling gateway failed (HTTP {http}{(code.Length > 0 ? ", " + code : "")}); nothing was changed.");
        return new SchedulerUnavailableException($"The scheduling gateway failed (HTTP {http}{(code.Length > 0 ? ", " + code : "")}); the request may have been applied.", maybeApplied: true);
    }

    private void Require(bool supported, string capability)
    {
        if (!supported) throw new SchedulerCapabilityException(Capabilities.Provider, capability);
    }

    private static void RequireUtc(DateTimeOffset value)
    {
        if (value.Offset != TimeSpan.Zero) throw new ArgumentException("A schedule's due time must be a UTC instant (offset zero).", nameof(value));
    }

    private static IReadOnlyCollection<ValidationError> ValidationErrors(JsonElement? body)
    {
        var list = new List<ValidationError>();
        if (body is { ValueKind: JsonValueKind.Object } d && d.TryGetProperty("errors", out var errors) && errors.ValueKind == JsonValueKind.Array)
            foreach (var e in errors.EnumerateArray().Where(e => e.ValueKind == JsonValueKind.Object)) list.Add(new ValidationError(Text(e, "path") ?? "$", Text(e, "message") ?? ""));
        if (list.Count == 0) list.Add(new ValidationError("$", body is { ValueKind: JsonValueKind.Object } o ? Text(o, "message") ?? "The payload does not satisfy the contract." : "The payload does not satisfy the contract."));
        return list;
    }

    private static MessageContractAttribute? ContractOf(Type type) =>
        type.GetCustomAttributes(typeof(MessageContractAttribute), inherit: false).Cast<MessageContractAttribute>().SingleOrDefault();

    private static string Code(JsonElement? body) => body is { ValueKind: JsonValueKind.Object } d ? Text(d, "code") ?? "" : "";

    private static string? Text(JsonElement element, string name) => element.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    private static bool Flag(JsonElement element, string name) => element.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.True;

    private static DateTimeOffset Instant(JsonElement element) =>
        DateTimeOffset.Parse(element.GetString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AssumeUniversal | System.Globalization.DateTimeStyles.AdjustToUniversal);

    private static string FormatInstant(DateTimeOffset value) =>
        // Rounded up to the millisecond: a due time is never sent earlier than requested.
        new DateTime((value.UtcDateTime.Ticks + TimeSpan.TicksPerMillisecond - 1) / TimeSpan.TicksPerMillisecond * TimeSpan.TicksPerMillisecond, DateTimeKind.Utc).ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", System.Globalization.CultureInfo.InvariantCulture);

    [GeneratedRegex(@"^[\x21-\x7e]+\z")]
    private static partial Regex SafeToken();
}
