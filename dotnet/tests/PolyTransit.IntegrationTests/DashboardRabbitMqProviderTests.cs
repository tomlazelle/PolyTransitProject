using System.Text;
using PolyTransit.Dashboard.Providers;
using RabbitMQ.Client;

namespace PolyTransit.IntegrationTests;

/// <summary>US-007 against a real RabbitMQ: the facade over the existing admin, including the queue-depth count the admin itself lacks.</summary>
[Collection("rabbit")]
public class DashboardRabbitMqProviderTests(RabbitMqFixture rabbit) : IAsyncLifetime
{
    private IConnection _raw = null!;

    public async Task InitializeAsync() => _raw = await rabbit.OpenRawConnectionAsync();
    public async Task DisposeAsync() => await _raw.CloseAsync();

    private RabbitMqFailedMessageProvider Provider(string queue, bool allowReplay = true) => new(
        new RabbitMqFailedMessageClient(new Uri($"amqp://test:test@{rabbit.Host}:{rabbit.Port}/")),
        new FailedMessageProviderOptions("it", [new FailedMessageDestination("d", MessageKind.Event, Queue: queue)], allowReplay));

    private async Task<List<string>> SeedAsync(string queueBase, string kind, int count)
    {
        await using var ch = await _raw.CreateChannelAsync();
        await ch.QueueDeclareAsync(queueBase, durable: true, exclusive: false, autoDelete: false);
        await ch.QueueDeclareAsync($"{queueBase}._{kind}", durable: true, exclusive: false, autoDelete: false);
        var ids = new List<string>();
        for (var i = 0; i < count; i++)
        {
            var id = Guid.NewGuid().ToString();
            ids.Add(id);
            await ch.BasicPublishAsync(string.Empty, $"{queueBase}._{kind}", mandatory: false, new BasicProperties
            {
                MessageId = id, ContentType = "application/json",
                Headers = new Dictionary<string, object?>
                {
                    ["x-message-id"] = id, ["x-message-type"] = "orders.order-submitted", ["x-error-reason"] = "boom",
                    ["x-retry-count"] = "4", ["x-original-queue"] = queueBase,
                },
            }, Encoding.UTF8.GetBytes($"{{\"n\":{i}}}"));
        }
        return ids;
    }

    private async Task<int> DepthAsync(string queue)
    {
        await using var ch = await _raw.CreateChannelAsync();
        return (int)(await ch.QueueDeclarePassiveAsync(queue)).MessageCount;
    }

    [Fact]
    public async Task Count_is_the_exact_queue_depth_and_inspect_hides_payloads_and_leaves_the_queue_unchanged()
    {
        var b = "pt-dash-" + Guid.NewGuid().ToString("N")[..8];
        var ids = await SeedAsync(b, "error", 3);
        var p = Provider($"{b}._error");
        var scope = new FailedMessageScope("it");

        var count = await p.CountAsync(scope, "d");
        Assert.Equal((3L, CountQuality.Exact, "ready-count"), (count.Value, count.Quality, count.Method));

        var result = await p.InspectAsync(scope, "d", new FailedMessageSelection());
        Assert.Equal(ids.Order(), result.Records.Select(r => r.MessageId!).Order());
        Assert.All(result.Records, r => { Assert.Null(r.Payload); Assert.Equal(PolyTransit.Transport.FailureStage.ConsumerProcessing, r.FailureStage); Assert.Equal($"{b}._error", r.NativeAddress); Assert.Equal(b, r.OriginalDestination); });
        Assert.Equal(3, await DepthAsync($"{b}._error"));
    }

    [Fact]
    public async Task Dry_run_changes_nothing_and_a_live_replay_settles_only_the_chosen_message()
    {
        var b = "pt-dash-" + Guid.NewGuid().ToString("N")[..8];
        var ids = await SeedAsync(b, "error", 3);
        var p = Provider($"{b}._error");
        var scope = new FailedMessageScope("it");

        var dry = await p.ReplayAsync(scope, "d", new FailedMessageSelection([ids[0], "no-such-id"]), dryRun: true);
        Assert.Equal([ReplayOutcome.WouldReplay, ReplayOutcome.NotFound], dry.Items.OrderBy(i => i.MessageId == ids[0] ? 0 : 1).Select(i => i.Outcome));
        Assert.Equal(3, await DepthAsync($"{b}._error"));
        Assert.Equal(0, await DepthAsync(b));

        var live = await p.ReplayAsync(scope, "d", new FailedMessageSelection([ids[1]]), dryRun: false);
        var item = Assert.Single(live.Items);
        Assert.Equal((ids[1], ReplayOutcome.Replayed, b), (item.MessageId, item.Outcome, item.Target));
        Assert.Equal(2, await DepthAsync($"{b}._error"));
        Assert.Equal(1, await DepthAsync(b));
    }

    [Fact]
    public async Task A_read_only_environment_cannot_replay_and_nothing_moves()
    {
        var b = "pt-dash-" + Guid.NewGuid().ToString("N")[..8];
        var ids = await SeedAsync(b, "invalid", 1);
        var p = Provider($"{b}._invalid", allowReplay: false);
        var ex = await Assert.ThrowsAsync<FailedMessageProviderException>(() => p.ReplayAsync(new FailedMessageScope("it"), "d", new FailedMessageSelection(ids), dryRun: false));
        Assert.Equal(ProviderFailureKind.Unsupported, ex.Kind);
        Assert.Equal(1, await DepthAsync($"{b}._invalid"));
        Assert.Equal(PolyTransit.Transport.FailureStage.Validation, (await p.InspectAsync(new FailedMessageScope("it"), "d", new FailedMessageSelection())).Records.Single().FailureStage);
    }

    [Fact]
    public async Task A_missing_queue_is_reported_not_created()
    {
        var p = Provider("pt-dash-missing-" + Guid.NewGuid().ToString("N")[..8] + "._error");
        await Assert.ThrowsAnyAsync<Exception>(() => p.CountAsync(new FailedMessageScope("it"), "d"));
    }
}
