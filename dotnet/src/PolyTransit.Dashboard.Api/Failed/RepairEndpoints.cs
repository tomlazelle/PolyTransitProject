using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using PolyTransit.Client.Contracts;
using PolyTransit.Contracts;
using PolyTransit.Dashboard.Api.Audit;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Api.Contracts;
using PolyTransit.Dashboard.Api.Endpoints;
using PolyTransit.Dashboard.Api.Environments;
using PolyTransit.Dashboard.Api.Security;
using PolyTransit.Dashboard.Audit;
using PolyTransit.Dashboard.Providers;

namespace PolyTransit.Dashboard.Api.Failed;

/// <summary>What an operator submits: the message, the contract version it is checked against (no default), the edited payload and, to send, a key that makes a repeated submission send once. Never an address.</summary>
public sealed record RepairRequest(string? OriginalMessageId, string? ContractVersion, JsonElement? Payload, string? IdempotencyKey);

/// <summary>
/// Repair and repost of one failed message (US-014). Only <c>repairer</c> who is also <c>payload-reader</c> (repairing means reading and editing the payload; no role implies another). The edited payload is checked on the server against the
/// chosen version's JSON Schema from the Contract Registry, and is sent only if it is valid: there is no override. It is sent as a <b>new</b> message (a new id, the original's correlation and trace kept) to the consumer that failed,
/// exactly where a replay would go, and the original is settled only after the new message was accepted. The browser never publishes to a broker and never names an address.
/// Checking reads the original (it is audited like a payload reveal); sending is audited as <c>repair</c> before the first broker call, with the original id, the new id, hashes and the diff (encrypted by the audit store).
/// </summary>
public sealed class RepairEndpoints : IDashboardEndpointModule
{
    /// <summary>The request body of every route is limited (64 KiB unless configured): a payload must leave room for the rest of the request.</summary>
    public const int MaxPayloadBytes = 56 * 1024;
    public const int MaxErrors = 50;
    public const int MaxIdLength = 256;

    private const string Accepted = "The repaired message was accepted, and the original was removed from the failure destination.";
    private const string Rejected = "The broker did not accept the repaired message. The original is still in the failure destination.";
    private const string AcceptedUnsettled = "The repaired message was accepted, but the broker did not confirm that the original was removed from the failure destination. It may still be there: a duplicate is possible, and consumers deduplicate by message id. Check the failure destination.";
    private const string Unknown = "The broker did not answer in time. The repaired message may have been sent; the original was not removed, so a duplicate is possible. Consumers deduplicate by message id.";

    public static void AddServices(IServiceCollection services)
    {
        services.AddSingleton(sp => new RepairLedger(sp.GetRequiredService<TimeProvider>()));
        services.AddSingleton<IDashboardEndpointModule, RepairEndpoints>();
    }

    public void Map(IEndpointRouteBuilder app)
    {
        const string root = "/api/environments/{environment}/failed/{provider}/{destination}/repair";

        // Check: nothing is sent. Reads the original on the server (so it is audited like a reveal) and answers what would be sent.
        app.MapPost(root + "/check", (string environment, string provider, string destination, RepairRequest? request, HttpContext http, EnvironmentCatalog catalog, IAuditTrail trail, RepairLedger ledger, RegistryGateway registry, ILogger<RepairEndpoints> log) =>
            HandleAsync(send: false, environment, provider, destination, request, http, catalog, trail, ledger, registry, log))
            .RequireAuthorization(DashboardPolicies.Repair).RequireAudited(AuditActions.PayloadReveal);

        app.MapPost(root, (string environment, string provider, string destination, RepairRequest? request, HttpContext http, EnvironmentCatalog catalog, IAuditTrail trail, RepairLedger ledger, RegistryGateway registry, ILogger<RepairEndpoints> log) =>
            HandleAsync(send: true, environment, provider, destination, request, http, catalog, trail, ledger, registry, log))
            .RequireAuthorization(DashboardPolicies.Repair).RequireAudited(AuditActions.Repair);
    }

    private sealed record Refusal(int Status, string Title, string Code, IReadOnlyList<ValidationError>? Errors = null)
    {
        public IResult ToResult() => Errors is null
            ? FailedMessageEndpoints.Problem(Status, Title, Code)
            : Results.Json(new { title = Title, code = Code, status = Status, validationErrors = Errors.Select(e => new { path = e.Path, message = e.Message }) }, statusCode: Status);

        public RepairAnswer ToAnswer() => new(Status, JsonSerializer.Serialize(new { title = Title, code = Code, status = Status, validationErrors = Errors?.Select(e => new { path = e.Path, message = e.Message }) }, Web));
    }

    private sealed record Prepared(string OriginalText, string FinalText, string Version, string Contract, DiffResult Shown, DiffResult Full, IReadOnlyList<ValidationError> Errors, string Target, string NativeAddress);

    private sealed record Preparation(Prepared? Ready, Refusal? Refused);

    private static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web) { Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    private static async Task<IResult> HandleAsync(bool send, string environment, string provider, string destination, RepairRequest? request, HttpContext http,
        EnvironmentCatalog catalog, IAuditTrail trail, RepairLedger ledger, RegistryGateway registry, ILogger log)
    {
        var entry = FailedMessageEndpoints.Env(environment, http, catalog);
        if (entry is null) return Results.NotFound();

        // ---- the request, checked as a whole before anything else happens ----------------------------------------------------------------
        if (request?.OriginalMessageId is not { Length: > 0 and <= MaxIdLength } originalId || !FailedMessageEndpoints.Plain(originalId))
            return Problem(400, "A message id is required.", "invalid-message-id");
        if (string.IsNullOrWhiteSpace(request.ContractVersion)) return Problem(400, "Choose the contract version to check the payload against. There is no default.", "contract-version-required");
        if (request.ContractVersion.Length > 50) return Problem(400, "That is not a valid contract version.", "invalid-contract-version");
        if (request.Payload is not { ValueKind: not (JsonValueKind.Undefined or JsonValueKind.Null) } payload) return Problem(400, "The edited payload is required.", "payload-required");
        if (send && (request.IdempotencyKey is not { Length: >= 8 and <= 128 } key || !FailedMessageEndpoints.Plain(key))) return Problem(400, "A submission key of 8 to 128 characters is required, so that a repeated submission sends once.", "idempotency-key-required");
        if (provider.Length > 64 || destination.Length > 256) return Problem(400, "The destination is not a configured destination id.", "invalid-destination");

        string editedText;
        JsonNode? edited;
        try
        {
            var raw = payload.GetRawText();
            if (Encoding.UTF8.GetByteCount(raw) > MaxPayloadBytes) return Problem(413, $"The edited payload is over the limit of {MaxPayloadBytes / 1024} KiB.", "payload-too-large");
            edited = JsonNode.Parse(raw, new JsonNodeOptions { PropertyNameCaseInsensitive = false }, new JsonDocumentOptions { MaxDepth = RepairDiff.MaxDepth });
            editedText = edited?.ToJsonString(Web) ?? "null";   // also walks the tree: a duplicate property name is noticed here
        }
        catch (Exception ex) when (ex is JsonException or ArgumentException or InvalidOperationException) { return Problem(400, "The edited payload is not valid JSON.", "payload-invalid"); }

        (IFailedMessageProvider Provider, DestinationInfo Info)? located;
        try { located = FailedMessageEndpoints.Locate(entry, provider, destination); }
        catch (FailedMessageProviderException ex) { return DashboardEndpoints.ProviderError(ex); }
        if (located is not { } target) return Problem(400, "The destination is not a configured destination id.", "invalid-destination");
        if (!target.Info.Capabilities.RepairAndSend.Allowed)
            return Problem(409, target.Info.Capabilities.RepairAndSend.Reason ?? "Repair is not available for this destination.", "repair-not-available");
        if (entry.Registry is not { } registryConfig)
            return Problem(409, "Repair needs the Contract Registry of this environment to check the payload, and none is configured.", "repair-needs-registry");
        if (SessionIdentity.SubjectOf(http.User) is not { Length: > 0 } owner) return Results.Unauthorized();
        if (!ContractEndpoints.TryIdentity("x.y", request.ContractVersion, out _)) return Problem(400, "That is not a valid contract version.", "invalid-contract-version");

        // ---- the same submission twice sends once ------------------------------------------------------------------------------------------
        RepairLedger.Entry? ledgerEntry = null;
        var ledgerKey = "";
        if (send)
        {
            var fingerprint = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(request.ContractVersion + "\n" + editedText)));
            ledgerKey = RepairLedger.KeyOf(owner, entry.Name, target.Provider.Provider, destination, originalId, request.IdempotencyKey!);
            var (start, found) = ledger.Begin(ledgerKey, fingerprint);
            if (start == RepairLedger.Start.Full) return Problem(503, "Too many repairs are being tracked. Try again in a moment.", "repair-busy");
            if (start == RepairLedger.Start.Existing)
            {
                if (!string.Equals(found!.Fingerprint, fingerprint, StringComparison.Ordinal)) return Problem(409, "This submission key was already used for different content.", "idempotency-key-reused");
                RepairAnswer first;
                try { first = await found.Answer.WaitAsync(http.RequestAborted); }
                catch (OperationCanceledException) { return Results.StatusCode(StatusCodes.Status499ClientClosedRequest); }
                http.Response.Headers["Idempotent-Replay"] = "true";
                return Results.Text(first.Json, "application/json", Encoding.UTF8, first.Status);
            }
            ledgerEntry = found;
        }

        var settled = false;
        try
        {
            // On the record before the first broker call (the original is read from the broker): no record, no repair (503).
            var action = await trail.BeginAsync(http, send ? AuditActions.Repair : AuditActions.PayloadReveal, entry.Name, target.Provider.Provider, destination, [originalId]);
            var auditDone = false;
            try
            {
                async Task<IResult> Refuse(Refusal refusal, string result = AuditResults.Rejected)
                {
                    auditDone = true;
                    await action.CompleteAsync(new AuditCompletion(result, Detail: (send ? "" : "repair-check:") + refusal.Code), CancellationToken.None);
                    if (ledgerEntry is not null) { ledger.Abandon(ledgerEntry, refusal.ToAnswer()); settled = true; }
                    return refusal.ToResult();
                }

                var prepared = await PrepareAsync(entry, target.Provider, target.Info, destination, originalId, request.ContractVersion, edited, registry, registryConfig, http.RequestAborted);
                if (prepared.Refused is { } refused) return await Refuse(refused, refused.Status >= 500 ? AuditResults.Failed : AuditResults.Rejected);
                var ready = prepared.Ready!;

                if (!send)
                {
                    auditDone = true;
                    await action.CompleteAsync(new AuditCompletion(AuditResults.Accepted, Detail: "repair-check"), CancellationToken.None);
                    return Results.Ok(new
                    {
                        valid = ready.Errors.Count == 0,
                        errors = ready.Errors.Take(MaxErrors).Select(e => new { path = e.Path, message = e.Message }),
                        errorsTruncated = ready.Errors.Count > MaxErrors,
                        changed = ready.Full.Entries.Count > 0,
                        diff = ready.Shown.Entries,
                        diffTruncated = ready.Shown.Truncated,
                        contract = new { name = ready.Contract, version = ready.Version },
                        target = ready.Target,
                        destination = ready.NativeAddress,
                        originalMessageId = originalId,
                    });
                }

                if (ready.Errors.Count > 0)
                    return await Refuse(new Refusal(422, $"The edited payload does not satisfy {ready.Contract} version {ready.Version}. Nothing was sent.", "payload-invalid-for-contract", [.. ready.Errors.Take(MaxErrors)]));
                if (ready.Full.Entries.Count == 0) return await Refuse(new Refusal(422, "The payload was not changed, so there is nothing to repair. Replay it instead.", "no-change"));

                var newId = NewIdOf(ledgerKey);
                var repairAudit = new RepairAudit(originalId, newId, Sha256(ready.OriginalText), Sha256(ready.FinalText), JsonSerializer.Serialize(new { entries = ready.Full.Entries, truncated = ready.Full.Truncated }, Web));

                FailedMessageRepairReport report;
                try { report = await target.Provider.RepairAndSendAsync(new FailedMessageScope(entry.Name), destination, originalId, new RepairInstruction(newId, ready.Version, ready.FinalText), http.RequestAborted); }
                catch (FailedMessageProviderException ex) when (ex.Kind != ProviderFailureKind.Failed)
                {
                    // A refusal before anything was sent (no permission, nothing to send to, not supported): the key is free again.
                    log.LogWarning("Repair on {Environment}/{Destination} was refused ({Kind}).", entry.Name, destination, ex.Kind);
                    auditDone = true;
                    await action.CompleteAsync(new AuditCompletion(ex.Kind is ProviderFailureKind.Failed or ProviderFailureKind.ResourceMissing ? AuditResults.Failed : AuditResults.Rejected, Detail: "provider:" + ex.Kind, Repair: repairAudit), CancellationToken.None);
                    var answer = ex.Kind switch
                    {
                        ProviderFailureKind.PermissionDenied => new Refusal(403, "The dashboard's identity may not do this.", "broker-permission-denied"),
                        ProviderFailureKind.Unsupported => new Refusal(409, ex.Message, "repair-not-available"),
                        ProviderFailureKind.NotFound => new Refusal(404, "The destination was not found.", "not-found"),
                        ProviderFailureKind.ResourceMissing => new Refusal(502, "A broker entity this destination needs does not exist.", "destination-missing"),
                        _ => new Refusal(502, "The provider call failed. Nothing is known to have been sent: check the failure destination before trying again.", "provider-failed"),
                    };
                    ledger.Abandon(ledgerEntry!, answer.ToAnswer());
                    settled = true;
                    return answer.ToResult();
                }
                catch (Exception ex) when (ex is FailedMessageProviderException || ex is not (ArgumentException or InvalidOperationException) && !(ex is OperationCanceledException && http.RequestAborted.IsCancellationRequested))
                {
                    // A failure or a dropped connection that may come after the send started: nobody knows whether it was accepted. (A cancelled request, or a refused argument or state, happens before anything is sent and is handled below.)
                    log.LogError(ex, "Repair on {Environment}/{Destination} ended in an unexpected way; the outcome is unknown.", entry.Name, destination);
                    report = new FailedMessageRepairReport(RepairOutcome.Unknown, ready.Target);
                }

                if (report.Outcome == RepairOutcome.NotDone)
                {
                    auditDone = true;
                    await action.CompleteAsync(new AuditCompletion(AuditResults.Rejected, [new AuditMessageOutcome(originalId, "not-done")], "original-not-found", repairAudit), CancellationToken.None);
                    var gone = new Refusal(409, "The original could not be repaired now: it is no longer in the failure destination (it may have been replayed or repaired meanwhile), another operator holds it, or the request stopped before reaching it. Nothing was sent.", "original-not-found");
                    ledger.Abandon(ledgerEntry!, gone.ToAnswer());
                    settled = true;
                    return gone.ToResult();
                }

                var (outcome, result, detail) = report.Outcome switch
                {
                    RepairOutcome.Accepted => ("accepted", AuditResults.Accepted, report.OriginalSettled ? Accepted : AcceptedUnsettled),
                    RepairOutcome.Rejected => ("rejected", AuditResults.Rejected, Rejected),
                    _ => ("unknown", AuditResults.Unknown, Unknown),
                };
                var recorded = true;
                auditDone = true;
                try { await action.CompleteAsync(new AuditCompletion(result, [new AuditMessageOutcome(originalId, outcome)], Repair: repairAudit), CancellationToken.None); }
                catch (Exception ex)
                {
                    recorded = false;
                    log.LogError(ex, "The outcome of the repair on {Environment}/{Destination} could not be recorded; the intent stays on the audit trail without one.", entry.Name, destination);
                }
                var body = JsonSerializer.Serialize(new
                {
                    outcome,
                    originalMessageId = originalId,
                    newMessageId = newId,
                    target = report.Target ?? ready.Target,
                    detail,
                    originalSettled = report.Outcome == RepairOutcome.Accepted && report.OriginalSettled,
                    duplicateWarning = report.Outcome == RepairOutcome.Unknown ? Unknown : report.Outcome == RepairOutcome.Accepted && !report.OriginalSettled ? AcceptedUnsettled : null,
                    auditRecorded = recorded,
                }, Web);
                var done = new RepairAnswer(200, body);
                // A copy the broker refused was not sent and the original is where it was: the key is free for another try. Accepted and unknown are kept.
                if (report.Outcome == RepairOutcome.Rejected) ledger.Abandon(ledgerEntry!, done); else ledger.Complete(ledgerEntry!, done);
                settled = true;
                return Results.Text(body, "application/json", Encoding.UTF8, 200);
            }
            finally
            {
                // An unexpected failure before the outcome was written must not leave the intent hanging with a result of "nothing".
                if (!auditDone) await action.CompleteAsync(new AuditCompletion(AuditResults.Failed, Detail: "interrupted"), CancellationToken.None);
            }
        }
        finally
        {
            if (ledgerEntry is not null && !settled) ledger.Abandon(ledgerEntry, new Refusal(500, "The repair was interrupted before anything was sent.", "interrupted").ToAnswer());
        }
    }

    private static async Task<Preparation> PrepareAsync(EnvironmentEntry entry, IFailedMessageProvider provider, DestinationInfo info, string destination, string originalId, string version, JsonNode? edited,
        RegistryGateway registry, DashboardRegistryConfig registryConfig, CancellationToken ct)
    {
        static Preparation Refused(int status, string title, string code) => new(null, new Refusal(status, title, code));

        // The original, read on the server: what is compared, hashed and restored comes from the broker, never from the browser.
        InspectResult inspected;
        try { inspected = await provider.InspectAsync(new FailedMessageScope(entry.Name), destination, new FailedMessageSelection([originalId]), includePayload: true, ct); }
        catch (FailedMessageProviderException ex)
        {
            return ex.Kind switch
            {
                ProviderFailureKind.PermissionDenied => Refused(403, "The dashboard's identity may not read this destination.", "broker-permission-denied"),
                ProviderFailureKind.Unsupported => Refused(409, ex.Message, "repair-not-available"),
                ProviderFailureKind.NotFound => Refused(404, "The destination was not found.", "not-found"),
                ProviderFailureKind.ResourceMissing => Refused(502, "A broker entity this destination needs does not exist.", "destination-missing"),
                _ => Refused(502, "The provider call failed.", "provider-failed"),
            };
        }
        var record = inspected.Records.FirstOrDefault(r => string.Equals(r.MessageId, originalId, StringComparison.Ordinal));
        if (record is null) return Refused(409, "The original is no longer in the failure destination: it may have been replayed or repaired meanwhile.", "original-not-found");
        if (!record.PayloadRetrievable || string.IsNullOrEmpty(record.Payload)) return Refused(409, "The payload of this message is not retrievable.", "payload-unavailable");
        if (Encoding.UTF8.GetByteCount(record.Payload) > FailedMessageEndpoints.MaxRevealBytes) return Refused(409, "The payload is too large to repair here.", "payload-too-large");
        if (string.IsNullOrWhiteSpace(record.Contract)) return Refused(409, "This message does not say which contract it belongs to, so it cannot be checked.", "contract-unknown");
        if (!ContractEndpoints.TryIdentity(record.Contract, version, out var identity) || identity is null) return Refused(409, "This message's contract name is not one the registry can be asked about.", "contract-unknown");

        JsonNode? original, redacted;
        try
        {
            original = JsonNode.Parse(record.Payload, new JsonNodeOptions { PropertyNameCaseInsensitive = false }, new JsonDocumentOptions { MaxDepth = RepairDiff.MaxDepth });
            _ = original?.ToJsonString(Web);
            var shown = entry.Redactor.RedactPayload(record.Payload);
            if (shown.Withheld) return Refused(409, "The payload could not be checked against this environment's redaction rules, so it cannot be repaired here.", "payload-withheld");
            redacted = JsonNode.Parse(shown.Text!, new JsonNodeOptions { PropertyNameCaseInsensitive = false }, new JsonDocumentOptions { MaxDepth = RepairDiff.MaxDepth });
        }
        catch (Exception ex) when (ex is JsonException or ArgumentException or InvalidOperationException) { return Refused(409, "The original payload is not JSON, so it cannot be repaired here.", "payload-not-json"); }

        var restore = RedactionRestore.Apply(original, redacted, edited?.DeepClone());
        if (restore.Strays > 0) return Refused(422, "The payload has a [redacted] marker where the original had no redacted value (an item was moved, added or removed in a list, or the marker was typed). Keep [redacted] values where they are, or type the real value over them.", "redaction-misplaced");
        var final = restore.Payload;
        var finalText = final?.ToJsonString(Web) ?? "null";

        var contract = await registry.GetAsync(registryConfig, identity, ct);
        if (contract.Outcome == RegistryOutcome.NotFound) return Refused(409, $"Version {version} of {record.Contract} is not in the Contract Registry, so the payload cannot be checked.", "contract-version-not-found");
        if (!contract.IsOk) return Refused(502, "The Contract Registry could not be reached, so the payload cannot be checked. Nothing was sent.", "registry-unavailable");
        if (!string.Equals(contract.Value!.SchemaType, "json-schema", StringComparison.OrdinalIgnoreCase)) return Refused(409, "This contract's schema type cannot be checked here.", "schema-type-unsupported");

        JsonSchemaMessageValidator validator;
        try { validator = JsonSchemaMessageValidator.Create(contract.Value.Schema); }
        catch (InvalidContractSchemaException) { return Refused(409, "This contract version's schema cannot be used to check a payload.", "contract-schema-unusable"); }
        var validation = validator.Validate(Encoding.UTF8.GetBytes(finalText));

        return new Preparation(new Prepared(
            record.Payload, finalText, version, record.Contract,
            RepairDiff.Between(redacted, edited), RepairDiff.Between(original, final),
            validation.IsValid ? [] : [.. validation.Errors.Select(e => Safe(e, restore.Hidden))],
            // RabbitMQ sends to the queue this message names (x-original-queue), not to one worked out from the failure queue; the operator confirms the one the send will use.
            provider.Provider == "rabbitmq" && !string.IsNullOrWhiteSpace(record.OriginalDestination) ? record.OriginalDestination : info.Target ?? info.NativeAddress, info.NativeAddress), null);
    }

    /// <summary>
    /// A validator's message can quote the value it found, and a restored value is one the operator may not read. A message that mentions any restored value is replaced by fixed wording; path and message are cut to what the response allows.
    /// </summary>
    private static ValidationError Safe(ValidationError error, IReadOnlyList<string> hidden)
    {
        var message = hidden.Any(h => h.Length > 0 && error.Message.Contains(h, StringComparison.Ordinal))
            ? "A value that is kept as it was, and is hidden from you, does not satisfy the contract here."
            : error.Message;
        return new ValidationError(Cut(error.Path, 1000), Cut(message, 2000));
    }

    private static string Cut(string text, int max) => text.Length <= max ? text : text[..(max - 1)] + "…";

    /// <summary>The new message's id follows from who sent which submission of which message, so repeating it (even after a restart) never makes a second, different message.</summary>
    private static string NewIdOf(string ledgerKey)
    {
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes("polytransit-repair\n" + ledgerKey));
        var bytes = hash[..16];
        bytes[6] = (byte)((bytes[6] & 0x0F) | 0x50);
        bytes[8] = (byte)((bytes[8] & 0x3F) | 0x80);
        return new Guid(bytes, bigEndian: true).ToString();
    }

    private static string Sha256(string text) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text))).ToLowerInvariant();

    private static IResult Problem(int status, string title, string code) => FailedMessageEndpoints.Problem(status, title, code);
}
