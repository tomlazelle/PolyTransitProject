using PolyTransit.Contracts;

namespace Sample.Contracts;

/// <summary>C# implementation of the canonical contract orders.order-cancelled:1.0 (contracts/orders/order-cancelled/1.0.json).</summary>
[MessageContract("orders.order-cancelled", Version = "1.0")]
public sealed record OrderCancelled(
    Guid OrderId,
    string Reason,
    DateTimeOffset CancelledAt);
