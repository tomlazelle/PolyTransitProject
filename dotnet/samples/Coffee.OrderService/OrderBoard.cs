using System.Collections.Concurrent;
using Coffee.Contracts;

namespace Coffee.OrderService;

public sealed record TimelineEntry(DateTimeOffset At, string Event, string Detail);

public sealed class OrderState(Guid orderId, string customerName, IReadOnlyList<DrinkItem> items, decimal total)
{
    private readonly object _gate = new();
    private readonly List<TimelineEntry> _timeline = [];
    private readonly Dictionary<Guid, string> _drinks = [];   // drinkId -> state (requested|started|ready|delivered)
    private bool _paid, _declined;

    public Guid OrderId { get; } = orderId;
    public string CustomerName { get; } = customerName;
    public IReadOnlyList<DrinkItem> Items { get; } = items;
    public decimal Total { get; } = total;

    public void Record(string @event, string detail, Action<OrderState>? update = null)
    {
        lock (_gate)
        {
            update?.Invoke(this);
            _timeline.Add(new TimelineEntry(DateTimeOffset.UtcNow, @event, detail));
        }
    }

    public void MarkPaid() => _paid = true;
    public void MarkDeclined() => _declined = true;
    public void SetDrink(Guid drinkId, string state) => _drinks[drinkId] = state;

    public object Snapshot()
    {
        lock (_gate)
        {
            var status = _declined ? "declined"
                : !_paid ? "placed"
                : _drinks.Count == 0 ? "paid"
                : _drinks.Values.All(s => s == "delivered") && _drinks.Count == Items.Count ? "completed"
                : _drinks.Values.All(s => s is "ready" or "delivered") && _drinks.Count == Items.Count ? "ready"
                : _drinks.Values.Any(s => s is "started" or "ready" or "delivered") ? "preparing"
                : "paid";
            return new
            {
                orderId = OrderId, customerName = CustomerName, total = Total, status,
                drinks = _drinks.Select(d => new { drinkId = d.Key, state = d.Value }),
                timeline = _timeline.Select(t => new { at = t.At, @event = t.Event, detail = t.Detail }),
            };
        }
    }
}

/// <summary>In-memory view of every order, fed by the events this service consumes (a real service would persist it).</summary>
public sealed class OrderBoard
{
    private readonly ConcurrentDictionary<Guid, OrderState> _orders = new();

    public OrderState Add(OrderState order) => _orders[order.OrderId] = order;
    public OrderState? Find(Guid orderId) => _orders.GetValueOrDefault(orderId);
    public void Remove(Guid orderId) => _orders.TryRemove(orderId, out _);
}
