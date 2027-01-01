using System.Text.RegularExpressions;
using PolyTransit.Dashboard.Api.Audit;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Api.Endpoints;
using PolyTransit.Dashboard.Api.Environments;
using PolyTransit.Dashboard.Api.Security;
using PolyTransit.Dashboard.Audit;
using PolyTransit.Dashboard.Providers;
using PolyTransit.Transport;

namespace PolyTransit.Dashboard.Api.Failed;

/// <summary>What an operator asks for: the ids of the messages, and (for a live replay) that they have read the warning about validation failures. Never an address: the destination is a configured id in the path.</summary>
public sealed record ReplayRequest(string[]? MessageIds, bool? AcknowledgeValidation);

/// <summary>
/// Preview and replay of chosen failed messages (US-013). Only <c>replayer</c>. The request names a configured destination and message ids; the existing admin libraries do the replay (to the failed consumer only,
/// message id kept, the original settled only after the copy was accepted). A preview settles nothing. A live replay runs in the background so that it can be cancelled between messages and its report read afterwards.
/// Every request is on the audit trail before the first broker call; a failure to record it refuses the request.
/// </summary>
public sealed class ReplayEndpoints : IDashboardEndpointModule
{
    public const int MaxIdLength = 256;

    /// <summary>What is said when a send timed out: the original was not settled, so the message may now exist twice.</summary>
    public const string DuplicateWarning = "A duplicate is possible: the original was not settled, so the message may now be in both places. Consumers deduplicate by message id.";

    private const string ValidationWarning = "This message failed validation. It will fail validation again when replayed until the source or the contract problem is fixed.";

    private static readonly Regex RunId = new(@"^[A-Za-z0-9_-]{16,64}\z", RegexOptions.Compiled);

    public static void AddServices(IServiceCollection services)
    {
        services.AddSingleton<ReplayRuns>();
        services.AddSingleton<IDashboardEndpointModule, ReplayEndpoints>();
    }

    public void Map(IEndpointRouteBuilder app)
    {
        const string root = "/api/environments/{environment}";

        app.MapPost(root + "/failed/{provider}/{destination}/replay/preview", (string environment, string provider, string destination, ReplayRequest? request,
            HttpContext http, EnvironmentCatalog catalog, IAuditTrail trail, ILogger<ReplayEndpoints> log) =>
            HandleAsync(environment, provider, destination, request, dryRun: true, http, catalog, trail, null!, null!, log))
            .RequireAuthorization(DashboardPolicies.Replayer).RequireAudited(AuditActions.ReplayDryRun);

        app.MapPost(root + "/failed/{provider}/{destination}/replay", (string environment, string provider, string destination, ReplayRequest? request,
            HttpContext http, EnvironmentCatalog catalog, IAuditTrail trail, ReplayRuns runs, IHostApplicationLifetime lifetime, ILogger<ReplayEndpoints> log) =>
            HandleAsync(environment, provider, destination, request, dryRun: false, http, catalog, trail, runs, lifetime, log))
            .RequireAuthorization(DashboardPolicies.Replayer).RequireAudited(AuditActions.ReplayExecute);

        app.MapGet(root + "/replay-runs/{runId}", (string environment, string runId, HttpContext http, EnvironmentCatalog catalog, ReplayRuns runs) =>
        {
            if (FailedMessageEndpoints.Env(environment, http, catalog) is null || !RunId.IsMatch(runId) || SessionIdentity.SubjectOf(http.User) is not { Length: > 0 } owner) return Results.NotFound();
            return runs.Find(runId, owner, environment) is { } run ? Results.Ok(Describe(run)) : Results.NotFound();
        }).RequireAuthorization(DashboardPolicies.Replayer);

        app.MapPost(root + "/replay-runs/{runId}/cancel", (string environment, string runId, HttpContext http, EnvironmentCatalog catalog, ReplayRuns runs) =>
        {
            if (FailedMessageEndpoints.Env(environment, http, catalog) is null || !RunId.IsMatch(runId) || SessionIdentity.SubjectOf(http.User) is not { Length: > 0 } owner) return Results.NotFound();
            if (runs.Find(runId, owner, environment) is not { } run) return Results.NotFound();
            if (run.Result is null) run.Cancel();
            return Results.Ok(Describe(run));
        }).RequireAuthorization(DashboardPolicies.Replayer);
    }

    private static async Task<IResult> HandleAsync(string environment, string provider, string destination, ReplayRequest? request, bool dryRun, HttpContext http,
        EnvironmentCatalog catalog, IAuditTrail trail, ReplayRuns runs, IHostApplicationLifetime lifetime, ILogger log)
    {
        var entry = FailedMessageEndpoints.Env(environment, http, catalog);
        if (entry is null) return Results.NotFound();

        // ---- the request, checked as a whole before anything else happens ----------------------------------------------------------------
        if (request?.MessageIds is not { Length: > 0 } ids) return Problem(400, "Select at least one message.", "no-messages");
        if (ids.Length > entry.ReplayBatchLimit) return Problem(400, $"At most {entry.ReplayBatchLimit} messages may be replayed in one request; nothing was replayed.", "batch-too-large");
        if (ids.Any(id => string.IsNullOrEmpty(id) || id.Length > MaxIdLength || !FailedMessageEndpoints.Plain(id))) return Problem(400, "A message id is not valid.", "invalid-message-id");
        if (ids.Distinct(StringComparer.Ordinal).Count() != ids.Length) return Problem(400, "A message id is listed more than once.", "duplicate-message-id");
        if (provider.Length > 64 || destination.Length > 256) return Problem(400, "The destination is not a configured destination id.", "invalid-destination");

        (IFailedMessageProvider Provider, DestinationInfo Info)? located;
        try { located = FailedMessageEndpoints.Locate(entry, provider, destination); }
        catch (FailedMessageProviderException ex) { return DashboardEndpoints.ProviderError(ex); }
        // An address, a queue name or a topic name is not a destination id: only what this environment configures can be replayed from.
        if (located is not { } target) return Problem(400, "The destination is not a configured destination id.", "invalid-destination");

        if (!target.Info.Capabilities.Replay.Allowed)
            return Problem(409, target.Info.Capabilities.Replay.Reason ?? "Replay is not available for this destination.", "replay-not-available");

        if (SessionIdentity.SubjectOf(http.User) is not { Length: > 0 } owner) return Results.Unauthorized();

        // ---- on the record before the first broker call: no record, no replay (503) -----------------------------------------------------
        var action = await trail.BeginAsync(http, dryRun ? AuditActions.ReplayDryRun : AuditActions.ReplayExecute, entry.Name, target.Provider.Provider, destination, ids);
        var scope = new FailedMessageScope(entry.Name);
        var completed = false;
        // Every requested id gets an outcome, also when the whole request is refused: the record says what happened to each message (nothing).
        IReadOnlyList<AuditMessageOutcome> Unprocessed(string outcome, IReadOnlySet<string>? marked = null, string markedOutcome = "") =>
            [.. ids.Order(StringComparer.Ordinal).Select(id => new AuditMessageOutcome(id, marked is not null && marked.Contains(id) ? markedOutcome : outcome))];
        async Task<IResult> Refuse(string result, string code, int status, string title, string? detail = null)
        {
            completed = true;
            await action.CompleteAsync(new AuditCompletion(result, Unprocessed("not-attempted"), detail ?? code), CancellationToken.None);
            return Problem(status, title, code);
        }

        try
        {
            // The failure stage of each message, read without payloads: it decides which carry the validation warning.
            InspectResult inspected;
            try { inspected = await target.Provider.InspectAsync(scope, destination, new FailedMessageSelection(ids), includePayload: false, http.RequestAborted); }
            catch (FailedMessageProviderException ex)
            {
                var failed = DashboardEndpoints.ProviderError(ex);
                completed = true;
                await action.CompleteAsync(new AuditCompletion(ex.Kind == ProviderFailureKind.Failed || ex.Kind == ProviderFailureKind.ResourceMissing ? AuditResults.Failed : AuditResults.Rejected, Unprocessed("not-attempted"), "inspect:" + ex.Kind), CancellationToken.None);
                return failed;
            }
            var stages = inspected.Records.Where(r => r.MessageId is not null).GroupBy(r => r.MessageId!, StringComparer.Ordinal).ToDictionary(g => g.Key, g => g.First().FailureStage, StringComparer.Ordinal);
            // Only a message the inspection saw is replayed: its stage is known, so the validation warning cannot be missed. One the inspection did not return (gone, or held by another reader just now) is left alone.
            var checkedIds = ids.Where(stages.ContainsKey).ToList();
            var validationIds = ids.Where(id => stages.TryGetValue(id, out var s) && s == FailureStage.Validation).Order(StringComparer.Ordinal).ToList();

            if (dryRun)
            {
                FailedMessageReplayReport? preview = null;
                try { if (checkedIds.Count > 0) preview = await target.Provider.ReplayAsync(scope, destination, new FailedMessageSelection(checkedIds), dryRun: true, http.RequestAborted); }
                catch (FailedMessageProviderException ex)
                {
                    var failed = DashboardEndpoints.ProviderError(ex);
                    completed = true;
                    await action.CompleteAsync(new AuditCompletion(ex.Kind is ProviderFailureKind.Failed or ProviderFailureKind.ResourceMissing ? AuditResults.Failed : AuditResults.Rejected, Unprocessed("not-attempted"), "preview:" + ex.Kind), CancellationToken.None);
                    return failed;
                }
                var items = Items(ids, preview, stages, cancelled: false);
                completed = true;
                await action.CompleteAsync(new AuditCompletion(AuditResults.DryRun, [.. items.Select(i => new AuditMessageOutcome(i.MessageId, i.Outcome, null))]), CancellationToken.None);
                if (preview?.Failure is not null) log.LogWarning("Replay preview on {Environment}/{Destination} stopped early: {Failure}", entry.Name, destination, preview.Failure);
                return Results.Ok(new
                {
                    dryRun = true,
                    items,
                    incomplete = (preview?.Incomplete ?? true) || items.Any(i => i.Outcome == "incomplete"),
                    requiresAcknowledgement = validationIds.Count > 0,
                    validationIds,
                    batchLimit = entry.ReplayBatchLimit,
                });
            }

            if (validationIds.Count > 0 && request.AcknowledgeValidation != true)
            {
                completed = true;
                await action.CompleteAsync(new AuditCompletion(AuditResults.Rejected, Unprocessed("not-attempted", validationIds.ToHashSet(StringComparer.Ordinal), "acknowledgement-required"), "validation failures were not acknowledged"), CancellationToken.None);
                return Results.Json(new { title = "Some of these messages failed validation and will fail again. Acknowledge that to replay them.", code = "acknowledgement-required", status = 409, validationIds }, statusCode: 409);
            }

            var (run, refusal) = runs.TryStart(owner, entry.Name, target.Provider.Provider, destination, ids, lifetime.ApplicationStopping);
            if (run is null)
                return refusal == ReplayRuns.StartRefusal.AlreadyRunning
                    ? await Refuse(AuditResults.Rejected, "replay-in-progress", 409, "You already have a replay running on this destination. Wait for it to finish or cancel it.")
                    : await Refuse(AuditResults.Rejected, "replay-busy", 503, "Too many replays are running. Try again in a moment.");

            // The run outlives this request. It completes the audit record itself, whatever happens.
            completed = true;
            _ = Task.Run(() => ExecuteAsync(runs, run, target.Provider, scope, action, stages, log));
            return Results.Json(new { runId = run.Id, state = "running", startedAt = run.StartedAt }, statusCode: 202);
        }
        finally
        {
            // An unexpected failure before the outcome was written must not leave the intent hanging with a result of "nothing".
            if (!completed) await action.CompleteAsync(new AuditCompletion(AuditResults.Failed, Detail: "interrupted"), CancellationToken.None);
        }
    }

    private static async Task ExecuteAsync(ReplayRuns runs, ReplayRun run, IFailedMessageProvider provider, FailedMessageScope scope, IAuditAction action, IReadOnlyDictionary<string, FailureStage?> stages, ILogger log)
    {
        try
        {
            FailedMessageReplayReport? report = null;
            ProviderFailureKind? refused = null;
            var cancelled = false;
            var timedOut = false;
            // Only ids the inspection saw are sent (see HandleAsync); the rest are reported as not checked.
            var sendIds = run.MessageIds.Where(stages.ContainsKey).ToList();
            try { if (sendIds.Count > 0) report = await provider.ReplayAsync(scope, run.Destination, new FailedMessageSelection(sendIds), dryRun: false, run.Token); }
            catch (OperationCanceledException) when (run.Token.IsCancellationRequested) { cancelled = true; }
            // A cancellation nobody asked for is a timeout inside the broker's client: a send may have been accepted, so it is an unknown outcome, never "cancelled".
            catch (OperationCanceledException) { timedOut = true; }
            catch (FailedMessageProviderException ex) { refused = ex.Kind; log.LogWarning("Replay on {Environment}/{Destination} was refused ({Kind}).", run.Environment, run.Destination, ex.Kind); }
            catch (Exception ex) { refused = ProviderFailureKind.Failed; log.LogError(ex, "Replay on {Environment}/{Destination} failed unexpectedly.", run.Environment, run.Destination); }

            if (report?.Failure is not null) log.LogWarning("Replay on {Environment}/{Destination} stopped early: {Failure}", run.Environment, run.Destination, report.Failure);
            var stopped = cancelled || run.CancelRequested;
            var items = timedOut ? TimedOut(run.MessageIds, stages)
                : refused is { } kind ? Refused(run.MessageIds, kind, stages)
                : Items(run.MessageIds, report, stages, stopped);
            // A run that stopped on a failure is a failed run even if it replayed some messages first: the failed one may not be identifiable, and "accepted" would hide it.
            var result = ResultOf(items);
            if (report?.Failure is not null && result == AuditResults.Accepted) result = AuditResults.Failed;
            // Cancelled means the cancel stopped something: a click that came after the last message was handled changed nothing.
            var wasCancelled = stopped && items.Any(i => i.Outcome == "incomplete");
            var recorded = true;
            try
            {
                await action.CompleteAsync(new AuditCompletion(result, [.. items.Select(i => new AuditMessageOutcome(i.MessageId, i.Outcome, i.Outcome is "unknown" or "failed" ? i.Detail : null))], wasCancelled ? "cancelled by the operator" : null), CancellationToken.None);
            }
            catch (Exception ex)
            {
                recorded = false;
                log.LogError(ex, "The outcome of the replay on {Environment}/{Destination} could not be recorded; the intent stays on the audit trail without one.", run.Environment, run.Destination);
            }
            var incomplete = (report?.Incomplete ?? true) || items.Any(i => i.Outcome == "incomplete");
            // The registry is told last, so anyone who sees "finished" also sees the outcome.
            runs.Finish(run, new ReplayRunResult(items, incomplete, wasCancelled, recorded, DateTimeOffset.UtcNow));
        }
        catch (Exception ex)
        {
            log.LogError(ex, "The replay on {Environment}/{Destination} ended in an unexpected way.", run.Environment, run.Destination);
            try { await action.CompleteAsync(new AuditCompletion(AuditResults.Failed, Detail: "interrupted"), CancellationToken.None); }
            catch (Exception) { /* the intent stays on the trail without a result, which is what it is */ }
        }
        finally
        {
            // Whatever happened, the run ends: a run that never finishes would hold its destination and a slot for as long as the process lives.
            if (run.Result is null) runs.Finish(run, new ReplayRunResult(Refused(run.MessageIds, ProviderFailureKind.Failed, stages), true, false, false, DateTimeOffset.UtcNow));
        }
    }

    /// <summary>What the audit trail calls the whole request, worst first: an unknown send, a failure, then any message replayed, otherwise nothing was done.</summary>
    public static string ResultOf(IReadOnlyList<ReplayRunItem> items) =>
        items.Any(i => i.Outcome == "unknown") ? AuditResults.Unknown
        : items.Any(i => i.Outcome == "failed") ? AuditResults.Failed
        : items.Any(i => i.Outcome == "replayed") ? AuditResults.Accepted
        : AuditResults.Rejected;

    private static object Describe(ReplayRun run) => new
    {
        runId = run.Id,
        state = run.Result is null ? "running" : "finished",
        cancelRequested = run.CancelRequested,
        provider = run.Provider,
        destination = run.Destination,
        startedAt = run.StartedAt,
        messageCount = run.MessageIds.Count,
        finishedAt = run.Result?.FinishedAt,
        items = run.Result?.Items ?? [],
        incomplete = run.Result?.Incomplete,
        cancelled = run.Result?.Cancelled,
        auditRecorded = run.Result?.AuditRecorded,
        duplicateWarning = run.Result?.Items.Any(i => i.Outcome == "unknown") == true ? DuplicateWarning : null,
    };

    // ---- outcomes, in fixed words ---------------------------------------------------------------------------------------------------------

    internal static List<ReplayRunItem> Items(IReadOnlyList<string> ids, FailedMessageReplayReport? report, IReadOnlyDictionary<string, FailureStage?> stages, bool cancelled)
    {
        var byId = (report?.Items ?? []).Where(i => i.MessageId is not null).GroupBy(i => i.MessageId!, StringComparer.Ordinal).ToDictionary(g => g.Key, g => g.First(), StringComparer.Ordinal);
        var list = new List<ReplayRunItem>();
        foreach (var id in ids.Order(StringComparer.Ordinal))
        {
            stages.TryGetValue(id, out var stage);
            var warnings = stage == FailureStage.Validation ? new List<string> { ValidationWarning } : [];
            if (!stages.ContainsKey(id)) { list.Add(NotChecked(id)); continue; }
            if (!byId.TryGetValue(id, out var item))
            {
                list.Add(new ReplayRunItem(id, "incomplete", null, cancelled ? CancelledDetail : StoppedDetail, StageName(stage), warnings));
                continue;
            }
            var outcome = FailedMessageEndpoints.Camel(item.Outcome.ToString());
            if (item.Outcome == ReplayOutcome.Unknown) warnings.Add(DuplicateWarning);
            list.Add(new ReplayRunItem(id, outcome, item.Target, DetailOf(item, cancelled), StageName(stage), warnings));
        }
        return list;
    }

    private static List<ReplayRunItem> TimedOut(IReadOnlyList<string> ids, IReadOnlyDictionary<string, FailureStage?> stages) =>
        [.. ids.Order(StringComparer.Ordinal).Select(id => !stages.ContainsKey(id) ? NotChecked(id)
            : new ReplayRunItem(id, "unknown", null, DetailOf(ReplayOutcome.Unknown, false), StageName(stages[id]), [DuplicateWarning]))];

    /// <summary>An id the first check did not find is never sent, whatever happened to the others.</summary>
    private static ReplayRunItem NotChecked(string id) => new(id, "incomplete", null, NotCheckedDetail, null, []);

    private static List<ReplayRunItem> Refused(IReadOnlyList<string> ids, ProviderFailureKind kind, IReadOnlyDictionary<string, FailureStage?> stages) =>
        [.. ids.Order(StringComparer.Ordinal).Select(id => !stages.ContainsKey(id) ? NotChecked(id) : new ReplayRunItem(id, "failed", null, kind switch
        {
            ProviderFailureKind.PermissionDenied => "The dashboard's identity may not replay here. Nothing was changed.",
            ProviderFailureKind.Unsupported => "This provider cannot replay here. Nothing was changed.",
            ProviderFailureKind.ResourceMissing => "A broker entity this replay needs does not exist. Nothing was changed.",
            ProviderFailureKind.NotFound => "The message or destination was not found.",
            _ => "The replay could not be started. Check the failure destination before trying again.",
        }, stages.TryGetValue(id, out var s) ? StageName(s) : null, []))];

    private const string CancelledDetail = "Cancelled before this message was reached. If a send was in progress when you cancelled, a copy may exist: check the failure destination.";
    private const string NotCheckedDetail = "Not replayed. It was not found when the failure destination was checked first: it may not be there any more, or another operator may hold it.";
    private const string StoppedDetail = "The replay stopped before this message was reached.";

    /// <summary>An id the provider did not report on is not necessarily "not reached": it may be missing or held by someone else, and the provider says it does not know which.</summary>
    private static string DetailOf(ReplayItem item, bool cancelled) =>
        item.Outcome == ReplayOutcome.Incomplete && item.Detail?.StartsWith(ReplayDetails.NotReportedPrefix, StringComparison.Ordinal) == true
            ? "Not replayed. It may not be in the failure destination any more, or another operator may hold it."
            : DetailOf(item.Outcome, cancelled);

    private static string DetailOf(ReplayOutcome outcome, bool cancelled) => outcome switch
    {
        ReplayOutcome.WouldReplay => "Would be replayed. Nothing has changed.",
        ReplayOutcome.Replayed => "Replayed.",
        ReplayOutcome.SkippedLocked => "Held by another operator or consumer, so it was left alone.",
        ReplayOutcome.NotFound => "Not in the failure destination any more: it may already have been replayed.",
        ReplayOutcome.Unreplayable => "This message cannot be replayed.",
        ReplayOutcome.Failed => "The broker did not accept the replacement. The original is still in the failure destination.",
        ReplayOutcome.Unknown => "The broker did not answer in time. " + DuplicateWarning,
        _ => cancelled ? CancelledDetail : StoppedDetail,
    };

    private static string? StageName(FailureStage? stage) => stage is { } s ? FailedMessageEndpoints.Camel(s.ToString()) : null;

    private static IResult Problem(int status, string title, string code) => FailedMessageEndpoints.Problem(status, title, code);
}
