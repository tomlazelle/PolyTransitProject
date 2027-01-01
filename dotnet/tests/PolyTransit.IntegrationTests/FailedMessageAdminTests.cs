using System.Text;
using PolyTransit.RabbitMQ.Admin;
using RabbitMQ.Client;

namespace PolyTransit.IntegrationTests;

[Collection("rabbit")]
public class FailedMessageAdminTests(RabbitMqFixture rabbit) : IAsyncLifetime
{
    private IConnection _raw = null!;
    private FailedMessageAdmin Admin => new(new Uri($"amqp://test:test@{rabbit.Host}:{rabbit.Port}/"));

    public async Task InitializeAsync() => _raw = await rabbit.OpenRawConnectionAsync();
    public async Task DisposeAsync() => await _raw.CloseAsync();

    private static string Base() => "pt-admin-" + Guid.NewGuid().ToString("N")[..8];

    private async Task<List<string>> SeedAsync(string queueBase, string kind, int count = 3, string? original = null)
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
                    ["x-retry-count"] = "4", ["x-original-queue"] = original ?? queueBase,
                },
            }, Encoding.UTF8.GetBytes($"{{\"n\":{i}}}"));
        }
        return ids;
    }

    private async Task<List<BasicGetResult>> DrainAsync(string queue)
    {
        await using var ch = await _raw.CreateChannelAsync();
        var all = new List<BasicGetResult>();
        while (await ch.BasicGetAsync(queue, autoAck: true) is { } m) all.Add(m);
        return all;
    }

    [Fact]
    public void Replay_headers_drop_failure_and_retry_metadata_but_keep_identity()
    {
        var h = FailedMessageAdmin.ReplayHeaders("a.q._error", new Dictionary<string, object?>
        {
            ["x-message-id"] = "m1", ["x-source"] = "svc", ["x-retry-count"] = "4", ["x-retry-reason"] = "x", ["x-error-reason"] = "x",
            ["x-replay-count"] = "1", ["x-replayed-at"] = "t", ["x-replayed-from"] = "q", ["x-death"] = "x",
        });
        Assert.Equal("m1", h["x-message-id"]);
        Assert.Equal("svc", h["x-source"]);
        Assert.Equal("2", h["x-replay-count"]);
        Assert.Equal("a.q._error", h["x-replayed-from"]);
        Assert.Equal("a.q", h["x-original-queue"]);
        Assert.DoesNotContain(h.Keys, k => k.StartsWith("x-error-") || k.StartsWith("x-retry-") || k.StartsWith("x-death"));
    }

    [Fact]
    public void Repair_headers_give_the_message_its_own_id_and_version_and_no_replay_bookkeeping()
    {
        var h = FailedMessageAdmin.RepairHeaders("a.q._error", new Dictionary<string, object?>
        {
            ["x-message-id"] = "m1", ["x-correlation-id"] = "corr", ["x-causation-id"] = "cause", ["traceparent"] = "00-t", ["x-contract-version"] = "1.0",
            ["x-retry-count"] = "4", ["x-error-reason"] = "x", ["x-replay-count"] = "1", ["x-death"] = "x",
        }, new RepairSpec("m2", "2.0", "{}"));
        Assert.Equal("m2", h["x-message-id"]);
        Assert.Equal("2.0", h["x-contract-version"]);
        Assert.Equal("corr", h["x-correlation-id"]);
        Assert.Equal("cause", h["x-causation-id"]);
        Assert.Equal("00-t", h["traceparent"]);
        Assert.Equal("a.q", h["x-original-queue"]);   // back to the consumer that failed
        Assert.DoesNotContain(h.Keys, k => k.StartsWith("x-error-") || k.StartsWith("x-retry-") || k.StartsWith("x-death") || k.StartsWith("x-replay"));
    }

    [Fact]
    public async Task Inspect_lists_without_consuming_and_hides_payloads_by_default()
    {
        var b = Base();
        var ids = await SeedAsync(b, "error");
        var first = await Admin.InspectAsync($"{b}._error");
        Assert.Equal(ids.Order(), first.Select(m => m.MessageId!).Order());
        Assert.All(first, m => Assert.Null(m.Payload));
        Assert.Equal(4, first[0].RetryCount);
        Assert.Equal(3, (await Admin.InspectAsync($"{b}._error")).Count);
        Assert.NotNull((await Admin.InspectAsync($"{b}._error", showPayload: true))[0].Payload);
    }

    [Fact]
    public async Task Dry_run_changes_nothing()
    {
        var b = Base();
        await SeedAsync(b, "error");
        var r = await Admin.ReplayAsync($"{b}._error", dryRun: true);
        Assert.Equal(3, r.Replayed.Count);
        Assert.Empty(await DrainAsync(b));
        Assert.Equal(3, (await Admin.InspectAsync($"{b}._error")).Count);
    }

    [Fact]
    public async Task Replay_of_a_selected_message_keeps_its_id_and_resets_the_retry_counter()
    {
        var b = Base();
        var ids = await SeedAsync(b, "error");
        var r = await Admin.ReplayAsync($"{b}._error", [ids[1]]);
        Assert.Equal([ids[1]], r.Replayed.Select(x => x.Message.MessageId));
        var back = await DrainAsync(b);
        var m = Assert.Single(back);
        Assert.Equal(ids[1], m.BasicProperties.MessageId);
        var headers = m.BasicProperties.Headers!;
        Assert.Equal("1", Encoding.UTF8.GetString((byte[])headers["x-replay-count"]!));
        Assert.False(headers.ContainsKey("x-retry-count"));
        Assert.False(headers.ContainsKey("x-error-reason"));
        Assert.Equal(2, (await DrainAsync($"{b}._error")).Count);
    }

    [Fact]
    public async Task A_repair_sends_the_new_content_as_a_new_message_to_the_failed_consumer_and_settles_the_original_only_after_it_was_accepted()
    {
        var b = Base();
        var ids = await SeedAsync(b, "error");
        var newId = Guid.NewGuid().ToString();
        var r = await Admin.ReplayAsync($"{b}._error", [ids[1]], ct: default, repair: new RepairSpec(newId, "2.0", "{\"n\":99}"));
        Assert.Null(r.Failed);
        Assert.Equal([ids[1]], r.Replayed.Select(x => x.Message.MessageId));
        var m = Assert.Single(await DrainAsync(b));                               // delivered to the queue the message failed in
        Assert.Equal(newId, m.BasicProperties.MessageId);
        Assert.Equal("{\"n\":99}", Encoding.UTF8.GetString(m.Body.Span));
        var headers = m.BasicProperties.Headers!;
        Assert.Equal(newId, Encoding.UTF8.GetString((byte[])headers["x-message-id"]!));
        Assert.Equal("2.0", Encoding.UTF8.GetString((byte[])headers["x-contract-version"]!));
        Assert.False(headers.ContainsKey("x-replay-count"));                      // it is not a replay
        Assert.False(headers.ContainsKey("x-retry-count"));
        var left = await DrainAsync($"{b}._error");
        Assert.Equal(2, left.Count);                                              // the original left the failure queue, and only it
        Assert.DoesNotContain(left, x => x.BasicProperties.MessageId == ids[1]);
    }

    [Fact]
    public async Task A_repair_of_a_message_that_is_not_there_sends_nothing()
    {
        var b = Base();
        await SeedAsync(b, "error");
        var r = await Admin.ReplayAsync($"{b}._error", ["not-there"], ct: default, repair: new RepairSpec(Guid.NewGuid().ToString(), "2.0", "{}"));
        Assert.Empty(r.Replayed);
        Assert.Equal(["not-there"], r.NotFound);
        Assert.Empty(await DrainAsync(b));
        Assert.Equal(3, (await Admin.InspectAsync($"{b}._error")).Count);
    }

    [Fact]
    public async Task A_second_replay_of_the_same_id_finds_nothing_and_delivers_once()
    {
        var b = Base();
        var ids = await SeedAsync(b, "error", 1);
        await Admin.ReplayAsync($"{b}._error", ids);
        var again = await Admin.ReplayAsync($"{b}._error", ids);
        Assert.Empty(again.Replayed);
        Assert.Equal(ids, again.NotFound);
        Assert.Single(await DrainAsync(b));
    }

    [Fact]
    public async Task A_batch_is_bounded_by_the_limit()
    {
        var b = Base();
        await SeedAsync(b, "error", 5);
        Assert.Equal(2, (await Admin.ReplayAsync($"{b}._error", limit: 2)).Replayed.Count);
        Assert.Equal(2, (await DrainAsync(b)).Count);
        Assert.Equal(3, (await DrainAsync($"{b}._error")).Count);
    }

    [Fact]
    public async Task A_publish_failure_keeps_the_original_in_the_error_queue()
    {
        var b = Base();
        var ids = await SeedAsync(b, "error", 1, original: $"{b}.missing");
        var r = await Admin.ReplayAsync($"{b}._error");
        Assert.Equal(ids[0], r.Failed?.MessageId);
        Assert.Empty(r.Replayed);
        Assert.Single(await DrainAsync($"{b}._error"));
    }

    [Fact]
    public async Task Cancellation_leaves_everything_in_place()
    {
        var b = Base();
        await SeedAsync(b, "error", 3);
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        var r = await Admin.ReplayAsync($"{b}._error", ct: cts.Token);
        Assert.True(r.Cancelled);
        Assert.Equal(3, (await DrainAsync($"{b}._error")).Count);
    }

    [Fact]
    public async Task Invalid_messages_replay_to_their_consumer_queue_and_other_queues_are_refused()
    {
        var b = Base();
        await SeedAsync(b, "invalid", 1);
        Assert.Single((await Admin.ReplayAsync($"{b}._invalid")).Replayed);
        Assert.Single(await DrainAsync(b));
        await Assert.ThrowsAsync<AdminException>(() => Admin.ReplayAsync("some.regular.queue"));
    }

    [Fact]
    public void Describe_hides_validation_text_unless_the_payload_is_requested()
    {
        var headers = new Dictionary<string, object?> { ["x-invalid-errors"] = "[{\"path\":\"$.card\",\"message\":\"4111 is bad\"}]" };
        var hidden = FailedMessageAdmin.Describe("a.q._invalid", "m", headers, Encoding.UTF8.GetBytes("{}"));
        Assert.DoesNotContain("4111", hidden.Errors!.Value.GetRawText());
        Assert.Contains("$.card", hidden.Errors!.Value.GetRawText());
        Assert.Contains("4111", FailedMessageAdmin.Describe("a.q._invalid", "m", headers, Encoding.UTF8.GetBytes("{}"), true).Errors!.Value.GetRawText());
    }

    [Fact]
    public async Task An_id_bounced_back_is_replayed_only_once_per_run()
    {
        var b = Base();
        var ids = await SeedAsync(b, "error", 1);
        await using (var ch = await _raw.CreateChannelAsync())
            await ch.BasicPublishAsync(string.Empty, $"{b}._error", mandatory: false, new BasicProperties
            { MessageId = ids[0], Headers = new Dictionary<string, object?> { ["x-original-queue"] = b } }, "{}"u8.ToArray());
        var r = await Admin.ReplayAsync($"{b}._error", ids, limit: 10);
        Assert.Single(r.Replayed);
        Assert.Single(await DrainAsync($"{b}._error"));
    }

    /// <summary>PT-905 audit: what a replay must keep (identity, correlation, causation, trace, source, body) and where it goes (only the queue the message failed in).</summary>
    [Fact]
    public async Task A_replay_keeps_identity_correlation_causation_trace_and_body_and_targets_the_failing_queue()
    {
        var failing = Base();
        await using (var ch = await _raw.CreateChannelAsync())
        {
            await ch.QueueDeclareAsync(failing, durable: true, exclusive: false, autoDelete: false);
            await ch.QueueDeclareAsync($"{failing}._error", durable: true, exclusive: false, autoDelete: false);
        }
        var id = Guid.NewGuid().ToString();
        const string traceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        await using (var ch = await _raw.CreateChannelAsync())
            await ch.BasicPublishAsync(string.Empty, $"{failing}._error", mandatory: false, new BasicProperties
            {
                MessageId = id, ContentType = "application/json",
                Headers = new Dictionary<string, object?>
                {
                    ["x-message-id"] = id, ["x-message-type"] = "orders.order-submitted", ["x-correlation-id"] = "corr-42", ["x-causation-id"] = "cause-7",
                    ["x-source"] = "billing", ["traceparent"] = traceParent, ["x-error-reason"] = "boom", ["x-error-consumer"] = failing, ["x-retry-count"] = "4", ["x-original-queue"] = failing,
                },
            }, Encoding.UTF8.GetBytes("{\"n\":9}"));

        var report = await Admin.ReplayAsync($"{failing}._error", [id]);
        Assert.Equal(failing, Assert.Single(report.Replayed).Target);   // recipient targeting: only the queue it failed in

        var back = Assert.Single(await DrainAsync(failing));
        Assert.Equal(id, back.BasicProperties.MessageId);
        var h = back.BasicProperties.Headers!;
        string Text(string key) => Encoding.UTF8.GetString((byte[])h[key]!);
        Assert.Equal(id, Text("x-message-id"));             // canonical identity: the inbox suppresses it if it was in fact processed
        Assert.Equal("corr-42", Text("x-correlation-id"));
        Assert.Equal("cause-7", Text("x-causation-id"));
        Assert.Equal("billing", Text("x-source"));
        Assert.Equal(traceParent, Text("traceparent"));
        Assert.Equal("{\"n\":9}", Encoding.UTF8.GetString(back.Body.ToArray()));
        Assert.False(h.ContainsKey("x-retry-count"));       // a full set of attempts
        Assert.False(h.ContainsKey("x-error-reason"));
        Assert.False(h.ContainsKey("x-error-consumer"));
    }
}
