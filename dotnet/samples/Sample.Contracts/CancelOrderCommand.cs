using PolyTransit.Contracts;

namespace Sample.Contracts;

/// <summary>C# implementation of the canonical contract orders.cancel-order:1.0 (contracts/orders/cancel-order/1.0.json), used as a command.</summary>
[MessageContract("orders.cancel-order", Version = "1.0")]
public sealed record CancelOrderCommand(Guid OrderId, string Reason);
