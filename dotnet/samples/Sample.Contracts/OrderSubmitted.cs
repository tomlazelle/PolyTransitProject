using PolyTransit.Contracts;

namespace Sample.Contracts;

/// <summary>C# implementation of the canonical contract orders.order-submitted:1.0 (contracts/orders/order-submitted/1.0.json).</summary>
[MessageContract("orders.order-submitted", Version = "1.0")]
public sealed record OrderSubmitted(
    Guid OrderId,
    decimal Total,
    DateTimeOffset SubmittedAt);
