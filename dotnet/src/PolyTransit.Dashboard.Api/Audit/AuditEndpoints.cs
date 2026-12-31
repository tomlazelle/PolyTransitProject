using System.Buffers.Text;
using System.Globalization;
using System.Text;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Audit;

namespace PolyTransit.Dashboard.Api.Audit;

/// <summary>
/// Reading the audit log, for the <c>audit-reader</c> role only. There is no endpoint that changes or deletes a record: records are added by the dashboard's own actions and removed by the retention job.
/// Reading a repair diff is itself recorded as a <c>payload-reveal</c>. An audit reader sees every environment (the log is the compliance view); the role does not imply that failed messages may be read.
/// </summary>
public static class AuditEndpoints
{
    public static void MapAuditEndpoints(this IEndpointRouteBuilder app)
    {
        app.MapGet("/api/audit", async (HttpContext http, IAuditTrail trail, string? actor, string? action, string? environment, string? from, string? to, string? messageId, int? limit, string? cursor) =>
        {
            if (Check(actor, 256) || Check(environment, 64) || Check(messageId, 256)) return Bad("A filter value is too long.");
            if (action is not null && !AuditActions.All.Contains(action)) return Bad("action is not an audit action.");
            if (!TryDate(from, out var fromDate) || !TryDate(to, out var toDate)) return Bad("from and to must be ISO 8601 dates.");
            if (limit is < 1 or > AuditQuery.MaxLimit) return Bad($"limit must be between 1 and {AuditQuery.MaxLimit}.");
            long? before = null;
            if (cursor is not null) { if (!TryDecode(cursor, out var value)) return Bad("cursor is not valid."); before = value; }

            var page = await trail.QueryAsync(new AuditQuery(actor, action, environment, fromDate, toDate, messageId, limit ?? AuditQuery.DefaultLimit, before), http.RequestAborted);
            return Results.Ok(new { items = page.Items.Select(i => Shape(i, includeDiff: false)), nextCursor = page.NextBefore is { } next ? Encode(next) : null });
        }).RequireAuthorization(DashboardPolicies.AuditReader);

        app.MapGet("/api/audit/{id:guid}", async (Guid id, bool? includeRepairDiff, HttpContext http, IAuditTrail trail) =>
        {
            var record = await trail.GetAsync(id, includeRepairDiff: false, http.RequestAborted);
            if (record is null) return Results.NotFound();
            if (includeRepairDiff != true || record.Repair is not { HasDiff: true }) return Results.Ok(Shape(record, includeDiff: false));

            // A repair diff is message content. Reading it is a payload reveal like any other: recorded first (so an unrecorded read does not happen, 503), then decrypted.
            var reveal = await trail.BeginAsync(http, AuditActions.PayloadReveal, record.Environment, record.Provider, record.Destination, record.MessageIds);
            var revealed = await trail.GetAsync(id, includeRepairDiff: true, http.RequestAborted);
            var unreadable = revealed?.Repair is not { Diff: not null };
            await reveal.CompleteAsync(new AuditCompletion(unreadable ? AuditResults.Failed : AuditResults.Accepted,
                [new AuditMessageOutcome(id.ToString(), unreadable ? "diff-unavailable" : "diff-revealed", "repair diff of an audit record")]), http.RequestAborted);
            return revealed is null ? Results.NotFound() : Results.Ok(Shape(revealed, includeDiff: true));
        }).RequireAuthorization(DashboardPolicies.AuditReader);
    }

    private static object Shape(AuditRecord r, bool includeDiff) => new
    {
        id = r.Id,
        actor = new { subject = r.Actor.Subject, name = r.Actor.Name, roles = r.Actor.Roles },
        action = r.Action,
        environment = r.Environment,
        provider = r.Provider,
        destination = r.Destination,
        messageIds = r.MessageIds,
        correlationId = r.CorrelationId,
        startedAt = r.StartedAt,
        completedAt = r.CompletedAt,
        status = r.Result ?? "incomplete",
        outcomes = r.Outcomes.Select(o => new { messageId = o.MessageId, outcome = o.Outcome, detail = o.Detail }),
        detail = r.Detail,
        repair = r.Repair is null ? null : new
        {
            originalMessageId = r.Repair.OriginalMessageId,
            newMessageId = r.Repair.NewMessageId,
            originalSha256 = r.Repair.OriginalSha256,
            newSha256 = r.Repair.NewSha256,
            hasDiff = r.Repair.HasDiff,
            diff = includeDiff ? r.Repair.Diff : null,
            diffUnavailable = includeDiff ? r.Repair.DiffUnavailable : null,
        },
    };

    private static bool Check(string? value, int max) => value is { } v && v.Length > max;

    private static bool TryDate(string? raw, out DateTimeOffset? value)
    {
        value = null;
        if (string.IsNullOrEmpty(raw)) return true;
        if (!DateTimeOffset.TryParse(raw, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var parsed)) return false;
        value = parsed;
        return true;
    }

    private static string Encode(long seq) => Base64Url.EncodeToString(Encoding.UTF8.GetBytes(seq.ToString(CultureInfo.InvariantCulture)));

    private static bool TryDecode(string cursor, out long seq)
    {
        seq = 0;
        try { return long.TryParse(Encoding.UTF8.GetString(Base64Url.DecodeFromChars(cursor)), NumberStyles.None, CultureInfo.InvariantCulture, out seq); }
        catch (FormatException) { return false; }
    }

    private static IResult Bad(string title) => Results.Problem(statusCode: StatusCodes.Status400BadRequest, title: title);
}
