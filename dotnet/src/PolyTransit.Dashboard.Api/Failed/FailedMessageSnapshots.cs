using System.Buffers.Text;
using System.Security.Cryptography;
using PolyTransit.Dashboard.Providers;

namespace PolyTransit.Dashboard.Api.Failed;

/// <summary>One failed message as the list shows it. There is no payload here, and none is ever held in a snapshot.</summary>
public sealed record FailedRow(
    string Provider, string Destination, string NativeAddress, MessageKind Kind, FailureSource Source, string? MessageId, string? Contract, string? ContractVersion, string Stage,
    string? ConsumerApplication, string? SourceApplication, string? Reason, DateTimeOffset? LastFailedAt, int? Attempts, int ReplayCount, bool PayloadRetrievable, int SizeBytes, InspectionEffect Effect);

/// <summary>What happened at one destination: how many were examined, whether it may hold more, or why it could not be read. <c>NotExamined</c> means the scan limit was reached before it.</summary>
public sealed record DestinationScan(string Provider, string Destination, string NativeAddress, InspectionEffect Effect, int Examined, bool Incomplete, bool NotExamined, string? ErrorKind, string? Error);

/// <summary>One inspection of an environment, kept briefly so that paging does not inspect the brokers again (on SQS and RabbitMQ every inspection touches the messages).</summary>
public sealed record FailedSnapshot(string Id, string Owner, string Environment, DateTimeOffset CreatedAt, IReadOnlyList<FailedRow> Rows, IReadOnlyList<DestinationScan> Destinations, int Examined, bool Incomplete);

/// <summary>
/// Short-lived, per-user, in-memory snapshots. A cursor names a snapshot and a position; another user's cursor, an expired one and one for another environment all answer the same (nothing found).
/// There are caps per user and overall, so a script cannot grow it without limit. Nothing is persisted.
/// </summary>
public sealed class FailedMessageSnapshots(TimeProvider clock)
{
    public static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(2);
    public const int PerUser = 4;
    public const int Overall = 200;

    private readonly object _gate = new();
    private readonly List<FailedSnapshot> _items = [];

    public FailedSnapshot Add(string owner, string environment, IReadOnlyList<FailedRow> rows, IReadOnlyList<DestinationScan> destinations, int examined, bool incomplete)
    {
        var snapshot = new FailedSnapshot(Base64Url.EncodeToString(RandomNumberGenerator.GetBytes(16)), owner, environment, clock.GetUtcNow(), rows, destinations, examined, incomplete);
        lock (_gate)
        {
            Expire();
            _items.Add(snapshot);
            while (_items.Count(s => s.Owner == owner) > PerUser) _items.Remove(_items.First(s => s.Owner == owner));
            while (_items.Count > Overall) _items.RemoveAt(0);
        }
        return snapshot;
    }

    /// <summary>The snapshot and offset a cursor names, for this user and environment; null for anything else.</summary>
    public (FailedSnapshot Snapshot, int Offset)? Find(string cursor, string owner, string environment)
    {
        var dot = cursor.IndexOf('.');
        if (dot < 1 || !int.TryParse(cursor.AsSpan(dot + 1), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var offset)) return null;
        var id = cursor[..dot];
        lock (_gate)
        {
            Expire();
            var snapshot = _items.FirstOrDefault(s => string.Equals(s.Id, id, StringComparison.Ordinal));
            return snapshot is not null && snapshot.Owner == owner && snapshot.Environment == environment && offset <= snapshot.Rows.Count ? (snapshot, offset) : null;
        }
    }

    public static string Cursor(FailedSnapshot snapshot, int offset) => snapshot.Id + "." + offset.ToString(System.Globalization.CultureInfo.InvariantCulture);

    private void Expire()
    {
        var cutoff = clock.GetUtcNow() - Lifetime;
        _items.RemoveAll(s => s.CreatedAt < cutoff);
    }
}
