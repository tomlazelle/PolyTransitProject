namespace PolyTransit.Dashboard.Providers;

/// <summary>Wording the host recognises in a replay report.</summary>
public static class ReplayDetails
{
    /// <summary>How the detail of an id the provider did not report on begins.</summary>
    public const string NotReportedPrefix = "Not replayed; the provider does not report";
}

/// <summary>
/// Turns what an admin reports into one outcome per message. When ids were named, every requested id gets an outcome; an id the admin neither replayed nor reported on is <c>Incomplete</c>,
/// because the Azure and AWS admins do not say whether it was missing, locked or simply not reached.
/// </summary>
internal static class ReplayMapping
{
    public const string NotReported = ReplayDetails.NotReportedPrefix + " why (missing, held by another operator, or not reached).";

    public static FailedMessageReplayReport Build(
        bool dryRun,
        IReadOnlyCollection<string>? requested,
        IEnumerable<(string? Id, string Target)> replayed,
        IEnumerable<string>? unreplayable,
        IEnumerable<string>? notFound,
        (string? Id, string Target, string Error, bool Unknown)? failed,
        bool incomplete,
        string? failure,
        string stoppedDetail)
    {
        var items = new List<ReplayItem>();
        var accounted = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (id, target) in replayed)
        {
            items.Add(new ReplayItem(id, dryRun ? ReplayOutcome.WouldReplay : ReplayOutcome.Replayed, target));
            if (id is not null) accounted.Add(id);
        }
        foreach (var id in unreplayable ?? [])
        {
            items.Add(new ReplayItem(id, ReplayOutcome.Unreplayable, null, "The message cannot be replayed."));
            accounted.Add(id);
        }
        foreach (var id in notFound ?? [])
        {
            items.Add(new ReplayItem(id, ReplayOutcome.NotFound, null));
            accounted.Add(id);
        }
        if (failed is { } f)
        {
            items.Add(new ReplayItem(f.Id, f.Unknown ? ReplayOutcome.Unknown : ReplayOutcome.Failed, f.Target, f.Error));
            if (f.Id is not null) accounted.Add(f.Id);
        }
        if (requested is not null)
        {
            foreach (var id in requested.Order(StringComparer.Ordinal).Where(id => !accounted.Contains(id)))
                items.Add(new ReplayItem(id, ReplayOutcome.Incomplete, null, failure is not null || incomplete ? stoppedDetail : NotReported));
        }
        var anyIncomplete = incomplete || failure is not null || items.Any(i => i.Outcome == ReplayOutcome.Incomplete);
        return new FailedMessageReplayReport(dryRun, items, anyIncomplete, failure);
    }
}
