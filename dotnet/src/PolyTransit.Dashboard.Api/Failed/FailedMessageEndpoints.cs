using System.Text.Json;
using System.Text.RegularExpressions;
using PolyTransit.Dashboard.Api.Audit;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Api.Contracts;
using PolyTransit.Dashboard.Api.Endpoints;
using PolyTransit.Dashboard.Api.Environments;
using PolyTransit.Dashboard.Api.Security;
using PolyTransit.Dashboard.Audit;
using PolyTransit.Dashboard.Providers;
using PolyTransit.Transport;

namespace PolyTransit.Dashboard.Api.Failed;

/// <summary>
/// Failed messages (US-012): a bounded, paged list; one message's detail; and a separate, audited reveal of one message's payload.
/// Looking at a message never settles or deletes it. A list or detail never carries a payload: only <c>payload-reader</c> can ask for one, one message at a time, and the host records that before reading it.
/// </summary>
public sealed class FailedMessageEndpoints : IDashboardEndpointModule
{
    public const int DefaultPageSize = 50;
    public const int MaxPageSize = 200;

    /// <summary>The most one destination is asked for, and the most one snapshot examines in all (the rest is reported as not examined).</summary>
    public const int PerDestinationLimit = 200;
    public const int TotalScanLimit = 500;

    /// <summary>The largest payload shown. A bigger one is refused, not cut: a cut payload can hide where a sensitive value is.</summary>
    public const int MaxRevealBytes = 1024 * 1024;
    // Identifiers come from broker headers a producer controls: they are cut well inside the web schema's limits so one odd header cannot make a page unreadable.
    private const int MaxIdentifier = 500;
    private const int MaxVersion = 40;

    private const int MaxReasonInList = 500;
    private const int MaxText = 4000;
    private const int MaxDiagnostics = 16000;

    private static readonly Regex EnvironmentName = new(@"^[a-z0-9][a-z0-9-]{0,62}\z", RegexOptions.Compiled);
    private static readonly Regex CursorPattern = new(@"^[A-Za-z0-9_-]{1,32}\.[0-9]{1,6}\z", RegexOptions.Compiled);

    public static void AddServices(IServiceCollection services)
    {
        services.AddSingleton<FailedMessageSnapshots>();
        services.AddSingleton<IDashboardEndpointModule, FailedMessageEndpoints>();
    }

    public void Map(IEndpointRouteBuilder app)
    {
        const string root = "/api/environments/{environment}/failed";

        app.MapGet(root, async (string environment, string? provider, string? destination, string? application, string? contract, string? stage, string? source, string? messageId, int? pageSize, string? token,
            HttpContext http, EnvironmentCatalog catalog, FailedMessageSnapshots snapshots) =>
        {
            var entry = Env(environment, http, catalog);
            if (entry is null) return Results.NotFound();
            var size = pageSize ?? DefaultPageSize;
            if (size is < 1 or > MaxPageSize) return Problem(400, $"pageSize must be between 1 and {MaxPageSize}.");
            if (Long(provider, 64) || Long(destination, 256) || Long(application, 256) || Long(contract, 256) || Long(messageId, 256) || (messageId is not null && !Plain(messageId))) return Problem(400, "A filter value is not valid.");
            if (stage is not null && stage != "unknown" && !Enum.GetNames<FailureStage>().Select(Camel).Contains(stage)) return Problem(400, "stage is not a failure stage.");
            FailureSource? sourceFilter = null;
            if (source is not null)
            {
                if (!Enum.TryParse<FailureSource>(source, ignoreCase: true, out var parsed) || !Enum.IsDefined(parsed)) return Problem(400, "source is not a failure source.");
                sourceFilter = parsed;
            }
            // A session with no subject could not be told apart from another, and snapshots belong to one person.
            if (SessionIdentity.SubjectOf(http.User) is not { Length: > 0 } owner) return Results.Unauthorized();

            FailedSnapshot snapshot;
            var offset = 0;
            if (token is not null)
            {
                // The cursor decides everything: the filters of the first request are the snapshot's.
                if (!CursorPattern.IsMatch(token) || snapshots.Find(token, owner, entry.Name) is not { } found)
                    return Problem(400, "This list has expired. Start the search again.", "snapshot-expired");
                (snapshot, offset) = found;
            }
            else
            {
                try { snapshot = await ScanAsync(entry, new ScanFilter(provider, destination, application, contract, stage, sourceFilter, messageId), owner, snapshots, http.RequestAborted); }
                catch (FailedMessageProviderException ex) { return DashboardEndpoints.ProviderError(ex); }
            }

            var readsText = http.User.IsInRole(DashboardRoles.PayloadReader);
            // A failure reason is free text and may quote message content: only a payload-reader sees it, like the payload itself.
            var page = snapshot.Rows.Skip(offset).Take(size).Select(r => readsText ? r : r with { Reason = null }).ToList();
            return Results.Ok(new
            {
                environment = entry.Name,
                items = page,
                textWithheld = !readsText,
                nextToken = offset + size < snapshot.Rows.Count ? FailedMessageSnapshots.Cursor(snapshot, offset + size) : null,
                total = snapshot.Rows.Count,
                scan = new { takenAt = snapshot.CreatedAt, snapshot.Examined, snapshot.Incomplete, limit = TotalScanLimit, destinations = snapshot.Destinations },
            });
        }).RequireAuthorization(DashboardPolicies.Read);

        app.MapGet(root + "/{provider}/{destination}", async (string environment, string provider, string destination, string? messageId,
            HttpContext http, EnvironmentCatalog catalog, RegistryGateway registry) =>
        {
            var entry = Env(environment, http, catalog);
            if (entry is null || !ValidKey(provider, destination, messageId)) return Results.NotFound();
            try
            {
                if (Locate(entry, provider, destination) is not { } target) return Results.NotFound();
                var inspected = await target.Provider.InspectAsync(new FailedMessageScope(entry.Name), destination, new FailedMessageSelection([messageId]), includePayload: false, http.RequestAborted);
                // Gone (replayed or settled by someone else) is simply not found.
                if (inspected.Records.FirstOrDefault(r => r.MessageId == messageId) is not { } record) return Results.NotFound();
                return Results.Ok(new
                {
                    item = Detail(record, entry.Redactor, http.User.IsInRole(DashboardRoles.PayloadReader)),
                    registration = await RegistrationAsync(entry, record, registry, http.RequestAborted),
                    incomplete = inspected.Incomplete,
                });
            }
            catch (FailedMessageProviderException ex) { return DashboardEndpoints.ProviderError(ex); }
        }).RequireAuthorization(DashboardPolicies.Read);

        app.MapPost(root + "/{provider}/{destination}/reveal", async (string environment, string provider, string destination, string? messageId,
            HttpContext http, EnvironmentCatalog catalog, IAuditTrail trail, ILogger<FailedMessageEndpoints> log) =>
        {
            var entry = Env(environment, http, catalog);
            if (entry is null || !ValidKey(provider, destination, messageId)) return Results.NotFound();
            (IFailedMessageProvider Provider, DestinationInfo Info)? located;
            try { located = Locate(entry, provider, destination); }
            catch (FailedMessageProviderException ex) { return DashboardEndpoints.ProviderError(ex); }
            if (located is not { } target) return Results.NotFound();

            // Recorded before anything is read. If it cannot be recorded nothing is read (503). The record names the message, never its content.
            var action = await trail.BeginAsync(http, AuditActions.PayloadReveal, entry.Name, target.Provider.Provider, destination, [messageId]);
            var completed = false;
            async Task Finish(string result, string outcome, string? detail = null)
            {
                completed = true;
                await action.CompleteAsync(new AuditCompletion(result, [new AuditMessageOutcome(messageId, outcome, detail)]), CancellationToken.None);
            }

            try
            {
                InspectResult inspected;
                try { inspected = await target.Provider.InspectAsync(new FailedMessageScope(entry.Name), destination, new FailedMessageSelection([messageId]), includePayload: true, http.RequestAborted); }
                catch (FailedMessageProviderException ex)
                {
                    await Finish(ex.Kind is ProviderFailureKind.PermissionDenied or ProviderFailureKind.Unsupported or ProviderFailureKind.NotFound ? AuditResults.Rejected : AuditResults.Failed, "provider-" + Camel(ex.Kind.ToString()));
                    return DashboardEndpoints.ProviderError(ex);
                }
                if (inspected.Records.FirstOrDefault(r => r.MessageId == messageId) is not { } record)
                {
                    await Finish(AuditResults.Rejected, "not-found");
                    return Results.NotFound();
                }
                if (!record.PayloadRetrievable || string.IsNullOrEmpty(record.Payload))
                {
                    await Finish(AuditResults.Failed, "payload-unavailable");
                    return Problem(409, "The payload of this message is not retrievable.", "payload-unavailable");
                }
                if (System.Text.Encoding.UTF8.GetByteCount(record.Payload) > MaxRevealBytes)
                {
                    await Finish(AuditResults.Rejected, "payload-too-large");
                    return Problem(409, "The payload is too large to show.", "payload-too-large");
                }
                var shown = entry.Redactor.RedactPayload(record.Payload);
                if (!shown.Withheld && System.Text.Encoding.UTF8.GetByteCount(shown.Text!) > MaxRevealBytes)
                {
                    // Pretty-printing can make a payload longer than it was sent.
                    await Finish(AuditResults.Rejected, "payload-too-large");
                    return Problem(409, "The payload is too large to show.", "payload-too-large");
                }
                if (shown.Withheld)
                {
                    await Finish(AuditResults.Rejected, "withheld");
                    return Problem(409, "The payload could not be checked against this environment's redaction rules, so it is not shown.", "payload-withheld");
                }
                // Completed before the payload leaves: if the outcome cannot be recorded the answer is a 503 and the payload is dropped.
                await Finish(AuditResults.Accepted, "revealed", $"redacted {shown.Redactions} value(s)");
                return Results.Ok(new
                {
                    messageId,
                    payload = shown.Text,
                    sizeBytes = record.SizeBytes,
                    redactions = shown.Redactions,
                    redactionConfigured = entry.Redactor.Configured,
                    diagnostics = Clip(entry.Redactor.RedactDiagnostics(record.Diagnostics), MaxDiagnostics),
                });
            }
            finally
            {
                if (!completed)
                {
                    try { await Finish(AuditResults.Failed, "interrupted"); }
                    catch (AuditUnavailableException) { log.LogError("The outcome of a payload reveal could not be audited."); }
                }
            }
        }).RequireAuthorization(DashboardPolicies.PayloadReader).RequireAudited(AuditActions.PayloadReveal);
    }

    // ---- scanning -------------------------------------------------------------------------------------------------------------------------

    private sealed record ScanFilter(string? Provider, string? Destination, string? Application, string? Contract, string? Stage, FailureSource? Source, string? MessageId);

    private static async Task<FailedSnapshot> ScanAsync(EnvironmentEntry entry, ScanFilter f, string owner, FailedMessageSnapshots snapshots, CancellationToken ct)
    {
        var scope = new FailedMessageScope(entry.Name);
        // Destinations that cannot hold what is asked for are not touched at all.
        var targets = Destinations(entry).Where(t =>
            (f.Provider is null || t.Provider.Provider == f.Provider)
            && (f.Destination is null || t.Info.Destination.Id == f.Destination)
            && (f.Source is null || t.Info.Destination.Source == f.Source)
            && (f.Application is null || t.Info.Destination.Application is null || t.Info.Destination.Application == f.Application)
            && (f.Contract is null || t.Info.Destination.Contract is null || t.Info.Destination.Contract == f.Contract)).ToList();

        var rows = new List<FailedRow>();
        var scans = new List<DestinationScan>();
        var examined = 0;
        var incomplete = false;
        foreach (var (provider, info) in targets)
        {
            var id = info.Destination.Id;
            DestinationScan Scan(int count, bool more, bool notExamined = false, string? kind = null, string? error = null) => new(provider.Provider, id, info.NativeAddress, info.InspectionEffect, count, more, notExamined, kind, error);
            if (!info.Capabilities.Inspect.Allowed)
            {
                // Said first, so a destination that can never be read is not blamed on the limit. A destination skipped is a list that is not the whole story.
                scans.Add(Scan(0, false, kind: "unsupported", error: info.Capabilities.Inspect.Reason ?? "This destination cannot be inspected."));
                incomplete = true;
                continue;
            }
            if (f.MessageId is null && TotalScanLimit - examined <= 0)
            {
                scans.Add(Scan(0, true, notExamined: true));
                incomplete = true;
                continue;
            }
            try
            {
                var selection = f.MessageId is null ? new FailedMessageSelection(null, Math.Min(PerDestinationLimit, TotalScanLimit - examined)) : new FailedMessageSelection([f.MessageId]);
                var result = await provider.InspectAsync(scope, id, selection, includePayload: false, ct);
                if (f.MessageId is null) examined += result.Records.Count;
                incomplete |= result.Incomplete;
                scans.Add(Scan(result.Records.Count, result.Incomplete));
                foreach (var record in result.Records)
                {
                    var row = Row(record, info);
                    if (f.Contract is not null && row.Contract != f.Contract) continue;
                    if (f.Stage is not null && row.Stage != f.Stage) continue;
                    if (f.Application is not null && info.Destination.Application != f.Application && row.ConsumerApplication != f.Application) continue;
                    if (f.MessageId is not null && row.MessageId != f.MessageId) continue;
                    rows.Add(row);
                }
            }
            catch (FailedMessageProviderException ex)
            {
                // The facade's own wording, never the broker's. One destination failing never hides the others.
                scans.Add(Scan(0, false, kind: Camel(ex.Kind.ToString()), error: ex.Kind switch
                {
                    ProviderFailureKind.PermissionDenied => "The dashboard's identity may not read this destination.",
                    ProviderFailureKind.ResourceMissing => "A broker entity this destination needs does not exist.",
                    ProviderFailureKind.Unsupported => ex.Message,
                    ProviderFailureKind.NotFound => "This destination is not available.",
                    _ => "The provider call failed.",
                }));
                incomplete = true;
            }
        }
        var ordered = rows.OrderByDescending(r => r.LastFailedAt.HasValue).ThenByDescending(r => r.LastFailedAt).ThenBy(r => r.Provider, StringComparer.Ordinal).ThenBy(r => r.Destination, StringComparer.Ordinal).ThenBy(r => r.MessageId, StringComparer.Ordinal).ToList();
        return snapshots.Add(owner, entry.Name, ordered, scans, f.MessageId is null ? examined : scans.Sum(s => s.Examined), incomplete);
    }

    // ---- shapes ---------------------------------------------------------------------------------------------------------------------------

    private static FailedRow Row(DashboardFailedMessage m, DestinationInfo info) => new(
        m.Provider, m.DestinationId, m.NativeAddress, m.MessageKind, m.FailureSource, Clip(m.MessageId, MaxIdentifier), Clip(m.Contract, MaxIdentifier), Clip(m.ContractVersion, MaxVersion), StageOf(m.FailureStage),
        Clip(m.ConsumerApplication, MaxIdentifier), Clip(m.SourceApplication, MaxIdentifier), Clip(m.NativeReason, MaxReasonInList), m.LastFailedAt, m.Attempts, m.ReplayCount, m.PayloadRetrievable, m.SizeBytes, m.InspectionEffect);

    private static object Detail(DashboardFailedMessage m, PayloadRedactor redactor, bool readsText) => new
    {
        provider = m.Provider,
        environment = m.Environment,
        destination = m.DestinationId,
        nativeAddress = m.NativeAddress,
        originalDestination = m.OriginalDestination,
        messageId = Clip(m.MessageId, MaxIdentifier),
        contract = Clip(m.Contract, MaxIdentifier),
        contractVersion = Clip(m.ContractVersion, MaxVersion),
        kind = m.MessageKind,
        source = m.FailureSource,
        stage = StageOf(m.FailureStage),
        sourceApplication = Clip(m.SourceApplication, MaxIdentifier),
        consumerApplication = Clip(m.ConsumerApplication, MaxIdentifier),
        // Free text (a reason, a description, diagnostics that are not a JSON document) may quote message content, so only a payload-reader gets it. Other readers still get structured diagnostics, redacted.
        textWithheld = !readsText,
        reason = readsText ? Clip(m.NativeReason, MaxText) : null,
        description = readsText ? Clip(m.NativeDescription, MaxText) : null,
        diagnostics = Clip(readsText ? redactor.RedactDiagnostics(m.Diagnostics) : StructuredOnly(redactor, m.Diagnostics), MaxDiagnostics),
        firstFailedAt = m.FirstFailedAt,
        lastFailedAt = m.LastFailedAt,
        attempts = m.Attempts,
        correlationId = m.CorrelationId,
        causationId = m.CausationId,
        traceParent = m.TraceParent,
        replayCount = m.ReplayCount,
        lastReplayedAt = m.LastReplayedAt,
        replayedFrom = m.ReplayedFrom,
        payloadRetrievable = m.PayloadRetrievable,
        sizeBytes = m.SizeBytes,
        inspectionEffect = m.InspectionEffect,
        quality = m.Quality,
    };

    /// <summary>Whether the message's contract version is in this environment's registry. A registry that does not answer is "unknown", never a failure of the detail.</summary>
    private static async Task<object> RegistrationAsync(EnvironmentEntry entry, DashboardFailedMessage m, RegistryGateway registry, CancellationToken ct)
    {
        if (m.Contract is null || m.ContractVersion is null) return new { state = "no-contract" };
        if (entry.Registry is null) return new { state = "registry-not-configured", contract = m.Contract, version = m.ContractVersion };
        if (!ContractEndpoints.TryIdentity(m.Contract, m.ContractVersion, out var identity)) return new { state = "unknown", contract = m.Contract, version = m.ContractVersion };
        var reply = await registry.GetAsync(entry.Registry, identity!, ct);
        var state = reply.IsOk ? "registered" : reply.Outcome == RegistryOutcome.NotFound ? "not-registered" : "unknown";
        return new { state, contract = identity!.Name, version = identity.Version };
    }

    /// <summary>Broker text of unbounded length is cut so that one long reason cannot make a page unreadable. A cut is marked.</summary>
    private static string? StructuredOnly(PayloadRedactor redactor, string? diagnostics) =>
        diagnostics?.TrimStart() is { Length: > 0 } t && (t[0] == '{' || t[0] == '[') && IsWholeJson(t) ? redactor.RedactDiagnostics(diagnostics) : null;

    /// <summary>True only when the whole text is one JSON document: "Handler failed: {...}" is free text and is not.</summary>
    private static bool IsWholeJson(string text)
    {
        try { using var _ = JsonDocument.Parse(text, new JsonDocumentOptions { MaxDepth = 64 }); return true; }
        catch (JsonException) { return false; }
    }

    private static string? Clip(string? value, int max) => value is not null && value.Length > max ? value[..max] + "…" : value;

    private static string StageOf(FailureStage? stage) => stage is { } s ? Camel(s.ToString()) : "unknown";

    internal static string Camel(string name) => char.ToLowerInvariant(name[0]) + name[1..];

    // ---- request checks -------------------------------------------------------------------------------------------------------------------

    internal static EnvironmentEntry? Env(string environment, HttpContext http, EnvironmentCatalog catalog) =>
        EnvironmentName.IsMatch(environment) ? catalog.Find(environment, SessionIdentity.RolesOf(http.User)) : null;

    private static List<(IFailedMessageProvider Provider, DestinationInfo Info)> Destinations(EnvironmentEntry entry)
    {
        var scope = new FailedMessageScope(entry.Name);
        var all = new List<(IFailedMessageProvider, DestinationInfo)>();
        foreach (var provider in entry.Providers)
        {
            string? continuation = null;
            do
            {
                var page = provider.ListDestinations(scope, pageSize: MaxPageSize, continuation: continuation);
                all.AddRange(page.Items.Select(i => (provider, i)));
                continuation = page.Continuation;
            } while (continuation is not null);
        }
        return all;
    }

    internal static (IFailedMessageProvider Provider, DestinationInfo Info)? Locate(EnvironmentEntry entry, string provider, string destination)
    {
        foreach (var t in Destinations(entry))
            if (t.Provider.Provider == provider && t.Info.Destination.Id == destination) return t;
        return null;
    }

    /// <summary>The message id travels in the query, not the path: an id may hold a slash, which a path segment cannot carry safely.</summary>
    private static bool ValidKey(string provider, string destination, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] string? messageId) => provider.Length <= 64 && destination.Length <= 256 && messageId is { Length: > 0 and <= 256 } && Plain(messageId);

    /// <summary>No control characters: an id ends up in audit records and logs.</summary>
    internal static bool Plain(string value) => value.Length > 0 && !value.Any(char.IsControl);

    private static bool Long(string? value, int max) => value is { } v && v.Length > max;

    internal static IResult Problem(int status, string title, string? code = null) =>
        Results.Problem(statusCode: status, title: title, extensions: code is null ? null : new Dictionary<string, object?> { ["code"] = code });
}
