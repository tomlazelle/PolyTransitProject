using Coffee.Contracts;

namespace Coffee.OrderService;

/// <summary>Menu prices. Unknown values price at zero on purpose: the contract, not this code, rejects them.</summary>
public static class Pricing
{
    public static decimal PriceOf(DrinkItem item) =>
        item.Drink switch { "latte" or "cappuccino" => 4.25m, "americano" => 3.25m, "mocha" => 4.95m, "cold-brew" => 4.45m, _ => 0m }
        + item.Size switch { "grande" => 0.50m, "venti" => 1.00m, _ => 0m }
        + item.Milk switch { "oat" or "almond" => 0.70m, _ => 0m }
        + Math.Max(0, item.ExtraShots) * 0.80m;

    public static decimal Total(IEnumerable<DrinkItem> items) => items.Sum(PriceOf);
}
