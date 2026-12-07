using PolyTransit.Contracts;

namespace PolyTransit.Client.Tests;

[MessageContract("orders.order-submitted", Version = "1.0")]
public sealed record OrderSubmitted(Guid OrderId, decimal Total, DateTimeOffset SubmittedAt);

public sealed record NoContract(int X);

[MessageContract("BadName", Version = "1.0")]
public sealed record BadContract(int X);

public enum Status { PendingReview, Done }

public sealed record WithEnum(Status Status, string? Note);

public sealed class Priority : PolyTransit.Messages.Enumeration
{
    public static readonly Priority Low = new(1, "low");
    public static readonly Priority High = new(2, "high");
    public Priority() { }
    private Priority(int v, string n) : base(v, n) { }
}

public sealed record WithPriority(Priority Priority);
