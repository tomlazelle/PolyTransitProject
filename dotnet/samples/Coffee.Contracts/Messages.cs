using PolyTransit.Contracts;

namespace Coffee.Contracts;

// One C# type per canonical contract in /contracts/coffee. The attribute is SDK metadata and never goes on the wire.
// Drink, size and milk are plain strings so the *contract* (not the C# type) is what rejects "gigantic".

public sealed record DrinkItem(string Drink, string Size, string Milk, int ExtraShots);

[MessageContract("coffee.order-placed", Version = "1.0")]
public sealed record OrderPlaced(
    Guid OrderId, string CustomerName, IReadOnlyList<DrinkItem> Items, string PaymentToken, decimal Total, DateTimeOffset PlacedAt);

[MessageContract("coffee.payment-captured", Version = "1.0")]
public sealed record PaymentCaptured(Guid OrderId, Guid PaymentId, decimal Amount, DateTimeOffset CapturedAt);

[MessageContract("coffee.payment-declined", Version = "1.0")]
public sealed record PaymentDeclined(Guid OrderId, string Reason, DateTimeOffset DeclinedAt);

[MessageContract("coffee.drink-requested", Version = "1.0")]
public sealed record DrinkRequested(
    Guid OrderId, Guid DrinkId, string CustomerName, string Drink, string Size, string Milk, int ExtraShots, DateTimeOffset RequestedAt);

[MessageContract("coffee.drink-started", Version = "1.0")]
public sealed record DrinkStarted(Guid OrderId, Guid DrinkId, string BaristaName, DateTimeOffset StartedAt);

[MessageContract("coffee.drink-ready", Version = "1.0")]
public sealed record DrinkReady(Guid OrderId, Guid DrinkId, DateTimeOffset ReadyAt);

[MessageContract("coffee.drink-delivered", Version = "1.0")]
public sealed record DrinkDelivered(Guid OrderId, Guid DrinkId, DateTimeOffset DeliveredAt);
