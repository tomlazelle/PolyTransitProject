using PolyTransit.Transport;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>Queue-type policies against a real broker (docs/topology.md, ADR 005).</summary>
[Collection("rabbit")]
public class TopologyPolicyTests(TestRegistry registry, RabbitMqFixture rabbit) : IClassFixture<TestRegistry>
{
    private const string Contract = "orders.order-submitted";

    private async Task<string> TypeOfAsync(string queue)
    {
        var listing = await rabbit.CtlOutputAsync("list_queues", "name", "type", "--formatter", "json");
        using var doc = System.Text.Json.JsonDocument.Parse(listing[listing.IndexOf('[')..]);
        return doc.RootElement.EnumerateArray().Single(q => q.GetProperty("name").GetString() == queue).GetProperty("type").GetString()!;
    }

    private Task<TestApp> StartAsync(string name, Action<PolyTransit.RabbitMQ.Configuration.RabbitMqOptions> tune) =>
        TestApp.StartAsync(registry, rabbit, "topo", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>(), name: name, tune: tune);

    [Fact]
    public async Task Quorum_policy_declares_quorum_consumer_invalid_and_error_queues()
    {
        var name = $"topo-q-{Guid.NewGuid():N}"[..20];
        await using var app = await StartAsync(name, r => r.QueueType = "quorum");
        foreach (var suffix in new[] { "", "._invalid", "._error" })
            Assert.Equal("quorum", await TypeOfAsync($"{name}.{Contract}{suffix}"));
    }

    [Fact]
    public async Task Default_policy_declares_classic_queues()
    {
        var name = $"topo-c-{Guid.NewGuid():N}"[..20];
        await using var app = await StartAsync(name, _ => { });
        Assert.Equal("classic", await TypeOfAsync($"{name}.{Contract}"));
    }

    [Fact]
    public async Task A_contract_override_applies_to_that_contract_only()
    {
        var name = $"topo-o-{Guid.NewGuid():N}"[..20];
        await using var app = await StartAsync(name, r => r.ContractQueueTypes[Contract] = "quorum");
        Assert.Equal("quorum", await TypeOfAsync($"{name}.{Contract}"));
    }

    [Fact]
    public async Task Changing_the_type_of_an_existing_queue_fails_startup_and_leaves_the_queue_alone()
    {
        var name = $"topo-x-{Guid.NewGuid():N}"[..20];
        await using (await StartAsync(name, _ => { })) { }                       // creates classic queues
        var ex = await Assert.ThrowsAnyAsync<Exception>(() => StartAsync(name, r => r.QueueType = "quorum"));
        var conflict = Flatten(ex).OfType<TopologyConflictException>().FirstOrDefault();
        Assert.NotNull(conflict);
        Assert.Equal($"{name}.{Contract}", conflict!.Queue);
        Assert.Equal("quorum", conflict.Requested);
        Assert.Contains("never deletes", conflict.Message);
        Assert.Equal("classic", await TypeOfAsync($"{name}.{Contract}"));        // not mutated, not deleted
    }

    [Fact]
    public async Task A_conflict_on_a_later_endpoint_prevents_any_consumer_from_starting()
    {
        var name = $"topo-p-{Guid.NewGuid():N}"[..20];
        Task<TestApp> Start(Action<PolyTransit.RabbitMQ.Configuration.RabbitMqOptions> tune) => TestApp.StartAsync(registry, rabbit, "topo",
            o => { o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>(); o.AddConsumer<OrderCancelled, RecordingCancelledConsumer>(); }, name: name, tune: tune);
        await using (await Start(_ => { })) { }                                   // both queues exist as classic
        await Assert.ThrowsAnyAsync<Exception>(() => Start(r => r.ContractQueueTypes["orders.order-cancelled"] = "quorum"));   // the second conflicts
        var listing = await rabbit.CtlOutputAsync("list_queues", "name", "consumers");
        var line = listing.Split('\n').Single(l => l.StartsWith($"{name}.{Contract}\t"));
        Assert.EndsWith("\t0", line.TrimEnd());                                  // all queues are declared before any consumer starts, so the first endpoint never consumed
    }

    [Fact]
    public async Task Invalid_options_fail_startup_before_any_queue_exists()
    {
        var name = $"topo-v-{Guid.NewGuid():N}"[..20];
        var ex = await Assert.ThrowsAnyAsync<Exception>(() => StartAsync(name, r => { r.PrefetchCount = 1; r.ConsumerConcurrency = 4; }));
        Assert.Contains(Flatten(ex), e => e is ArgumentException);
        var listing = await rabbit.CtlOutputAsync("list_queues", "name");
        Assert.DoesNotContain(name, listing);
    }

    private static IEnumerable<Exception> Flatten(Exception e)
    {
        for (var c = e; c is not null; c = c.InnerException)
        {
            yield return c;
            if (c is AggregateException agg) foreach (var i in agg.InnerExceptions.SelectMany(Flatten)) yield return i;
        }
    }
}
