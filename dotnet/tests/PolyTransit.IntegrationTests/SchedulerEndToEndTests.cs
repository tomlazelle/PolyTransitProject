using Microsoft.Extensions.DependencyInjection;
using PolyTransit.Client.Configuration;
using PolyTransit.Consumers;
using PolyTransit.Publishing;
using PolyTransit.Scheduling;
using PolyTransit.Scheduling.BodyStore.FileSystem;
using PolyTransit.Scheduling.Postgres;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// The native scheduler over real PostgreSQL and RabbitMQ (ADR 009): a service that only schedules, a separate worker process that dispatches,
/// and consumers on the other side of the broker.
/// </summary>
[Collection("rabbit")]   // serialized with the other broker tests: they share one broker and process-wide trace listeners
public class SchedulerEndToEndTests(TestRegistry registry, RabbitMqFixture rabbit, PostgresFixture pg) : IClassFixture<TestRegistry>
{
    private static readonly Action<NativeSchedulerOptions> FastWorker = x =>
    {
        x.PollInterval = TimeSpan.FromMilliseconds(100);
        x.Lease = TimeSpan.FromSeconds(10);
        x.RetryInitialDelay = TimeSpan.FromMilliseconds(200);
        x.RetryMaxDelay = TimeSpan.FromSeconds(1);
        x.MaxAttempts = 100;
    };

    private async Task<(string Connection, TestApp Scheduler)> SchedulerAsync(string? owner = "orders-service")
    {
        var connection = await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString);   // a database per test: workers claim only this test's rows
        var app = await TestApp.StartAsync(registry, rabbit, "scheduler", o =>
        {
            o.AddPublisher<OrderSubmitted>();
            o.AddCommandSender<OrderSubmitted>();
            // The scheduling side needs no worker: ordinary publish/consume apps deploy no scheduler.
            o.ConfigureServices(s => s.AddPostgresScheduling(connection, configureScheduling: x => x.Owner = owner, runWorker: false));
        });
        return (connection, app);
    }

    private async Task<TestApp> WorkerAsync(string connection, Action<NativeSchedulerOptions>? tune = null, Action<PolyTransit.RabbitMQ.Configuration.RabbitMqOptions>? rabbitTune = null) =>
        await TestApp.StartAsync(registry, rabbit, "worker", o =>
            o.ConfigureServices(s => s.AddPostgresScheduling(connection, x => { FastWorker(x); tune?.Invoke(x); }, runWorker: true)), tune: rabbitTune);

    private static Task<bool> UntilAsync(Func<bool> cond, TimeSpan wait) => Raw.UntilAsync(cond, wait);

    [Fact]
    public async Task A_scheduled_event_reaches_a_consumer_after_the_due_time_and_not_before()
    {
        await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        var (connection, scheduling) = await SchedulerAsync();
        await using var _ = scheduling;
        await using var worker = await WorkerAsync(connection);
        var scheduler = scheduling.Services.GetRequiredService<IMessageScheduler>();
        var order = new OrderSubmitted(Guid.NewGuid(), 42m, DateTimeOffset.UtcNow);
        var due = DateTimeOffset.UtcNow.AddSeconds(4);

        var result = await scheduler.ScheduleEventAsync(order, due, new ScheduleOptions { CorrelationId = "order-42", IdempotencyKey = $"order-42:{order.OrderId}" });
        Assert.Equal(CreateOutcome.Created, result.Outcome);

        await Task.Delay(2000);
        Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == order.OrderId);        // not before its time
        Assert.Equal(ScheduleStatus.Scheduled, (await scheduler.GetStatusAsync(result.Id))!.Status);

        Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == order.OrderId), TimeSpan.FromSeconds(30)));
        var received = consumer.Received.Messages.Single(m => m.Message.OrderId == order.OrderId);
        Assert.True(DateTimeOffset.UtcNow >= due - TimeSpan.FromMilliseconds(50));
        Assert.Equal(result.MessageId, received.MessageId);                                               // the id frozen at submission
        Assert.Equal("order-42", received.CorrelationId);
        Assert.Equal(scheduling.Name, received.Source);
        Assert.True(await UntilAsync(() => scheduler.GetStatusAsync(result.Id).Result?.Status == ScheduleStatus.Dispatched, TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task A_large_body_is_kept_in_server_storage_and_still_reaches_the_consumer_intact()
    {
        var dir = Path.Combine(Path.GetTempPath(), "pt-bodies-" + Guid.NewGuid().ToString("N"));
        try
        {
            await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
            var connection = await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString);
            await using var scheduling = await TestApp.StartAsync(registry, rabbit, "scheduler", o =>
            {
                o.AddPublisher<OrderSubmitted>();
                o.ConfigureServices(s =>
                {
                    s.AddFileSystemBodyStore(x => x.Path = dir);
                    s.AddPostgresScheduling(connection, configureScheduling: x => x.InlineMaxBytes = 16, runWorker: false);   // every message counts as large
                });
            });
            await using var worker = await TestApp.StartAsync(registry, rabbit, "worker", o => o.ConfigureServices(s =>
            {
                s.AddFileSystemBodyStore(x => x.Path = dir);
                s.AddPostgresScheduling(connection, x => { FastWorker(x); }, runWorker: true);
            }));
            var scheduler = scheduling.Services.GetRequiredService<IMessageScheduler>();
            var order = new OrderSubmitted(Guid.NewGuid(), 77m, DateTimeOffset.UtcNow);

            var result = await scheduler.ScheduleEventAsync(order, DateTimeOffset.UtcNow.AddSeconds(2));

            var stored = Assert.Single(Directory.EnumerateFiles(dir, "*.body", SearchOption.AllDirectories));
            Assert.Contains(order.OrderId.ToString(), await File.ReadAllTextAsync(stored));
            await using (var db = Npgsql.NpgsqlDataSource.Create(connection))
            {
                var kept = (string)(await db.CreateCommand("SELECT body FROM polytransit_schedules LIMIT 1").ExecuteScalarAsync())!;
                Assert.Contains("polytransit.bodyRef", kept);
                Assert.DoesNotContain(order.OrderId.ToString(), kept);   // the engine's table holds no payload
            }
            Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == order.OrderId), TimeSpan.FromSeconds(30)));
            Assert.Equal(result.MessageId, consumer.Received.Messages.Single(m => m.Message.OrderId == order.OrderId).MessageId);

            // Once the engine records the dispatch, the sweeper removes the body; before that it must not.
            var sweeper = new PolyTransit.Client.Scheduling.ScheduledBodySweeper(
                scheduling.Services.GetRequiredService<IScheduledBodyStore>(), scheduling.Services.GetRequiredService<IScheduleProvider>(),
                new PolyTransit.Client.Scheduling.BodySweeperOptions { MinAge = TimeSpan.Zero, UnknownMinAge = TimeSpan.Zero }, Microsoft.Extensions.Logging.Abstractions.NullLogger<PolyTransit.Client.Scheduling.ScheduledBodySweeper>.Instance);
            Assert.True(await UntilAsync(() => scheduler.GetStatusAsync(result.Id).Result?.Status == ScheduleStatus.Dispatched, TimeSpan.FromSeconds(10)));
            Assert.Equal(1, await sweeper.SweepOnceAsync(default));
            Assert.Empty(Directory.EnumerateFiles(dir, "*.body", SearchOption.AllDirectories));

            var later = await scheduler.ScheduleEventAsync(new OrderSubmitted(Guid.NewGuid(), 78m, DateTimeOffset.UtcNow), DateTimeOffset.UtcNow.AddHours(1));
            Assert.Equal(0, await sweeper.SweepOnceAsync(default));                                   // still scheduled: kept
            Assert.Equal(CancelOutcome.Cancelled, await scheduler.CancelAsync(later.Id));              // cancel removes it at once
            Assert.Empty(Directory.EnumerateFiles(dir, "*.body", SearchOption.AllDirectories));
        }
        finally { if (Directory.Exists(dir)) Directory.Delete(dir, true); }
    }

    [Fact]
    public async Task A_scheduled_command_goes_to_one_endpoint_and_a_cancelled_one_never_arrives()
    {
        CommandHandled.Seen.Clear();
        var endpoint = $"billing-{Guid.NewGuid():N}"[..20];
        await using var handler = await TestApp.StartAsync(registry, rabbit, "h", o => o.AddCommandHandler<OrderSubmitted, CommandHandled>(), name: endpoint);
        var (connection, scheduling) = await SchedulerAsync();
        await using var _ = scheduling;
        await using var worker = await WorkerAsync(connection);
        var scheduler = scheduling.Services.GetRequiredService<IMessageScheduler>();
        var kept = new OrderSubmitted(Guid.NewGuid(), 1m, DateTimeOffset.UtcNow);
        var dropped = new OrderSubmitted(Guid.NewGuid(), 2m, DateTimeOffset.UtcNow);

        var keep = await scheduler.ScheduleCommandAsync(endpoint, kept, DateTimeOffset.UtcNow.AddSeconds(2));
        var drop = await scheduler.ScheduleCommandAsync(endpoint, dropped, DateTimeOffset.UtcNow.AddSeconds(3));
        Assert.Equal(CancelOutcome.Cancelled, await scheduler.CancelAsync(drop.Id));

        Assert.True(await UntilAsync(() => CommandHandled.Seen.Count >= 1, TimeSpan.FromSeconds(30)));
        await Task.Delay(3000);
        Assert.Equal(keep.MessageId, Assert.Single(CommandHandled.Seen).MessageId);
        Assert.Equal(ScheduleStatus.Cancelled, (await scheduler.GetStatusAsync(drop.Id))!.Status);
    }

    [Fact]
    public async Task Scheduling_survives_a_scheduler_restart_because_state_lives_in_the_database()
    {
        await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        var (connection, scheduling) = await SchedulerAsync();
        var order = new OrderSubmitted(Guid.NewGuid(), 7m, DateTimeOffset.UtcNow);
        var result = await scheduling.Services.GetRequiredService<IMessageScheduler>().ScheduleEventAsync(order, DateTimeOffset.UtcNow.AddSeconds(3));
        await scheduling.DisposeAsync();                                                                  // the scheduling service is gone; no worker existed yet

        await using var worker = await WorkerAsync(connection);                                           // a worker starts later and finds it
        Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == order.OrderId), TimeSpan.FromSeconds(30)));

        var (_, again) = (connection, await TestApp.StartAsync(registry, rabbit, "scheduler2", o =>
        {
            o.AddPublisher<OrderSubmitted>();
            o.ConfigureServices(s => s.AddPostgresScheduling(connection, configureScheduling: x => x.Owner = "orders-service", runWorker: false));
        }));
        await using var __ = again;
        // The consumer can receive the message a moment before the worker records "Dispatched" (it is "Dispatching" in between), so wait for the state.
        var scheduler2 = again.Services.GetRequiredService<IMessageScheduler>();
        var status = (await scheduler2.GetStatusAsync(result.Id))!.Status;
        for (var i = 0; i < 100 && status != ScheduleStatus.Dispatched; i++)
        {
            await Task.Delay(100);
            status = (await scheduler2.GetStatusAsync(result.Id))!.Status;
        }
        Assert.Equal(ScheduleStatus.Dispatched, status);
    }

    [Fact]
    public async Task A_schedule_due_while_the_broker_is_down_is_delivered_when_it_returns()
    {
        await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        var (connection, scheduling) = await SchedulerAsync();
        await using var _ = scheduling;
        await using var worker = await WorkerAsync(connection, x => x.Lease = TimeSpan.FromSeconds(6), r => r.ConfirmTimeout = TimeSpan.FromSeconds(2));
        var scheduler = scheduling.Services.GetRequiredService<IMessageScheduler>();
        var order = new OrderSubmitted(Guid.NewGuid(), 9m, DateTimeOffset.UtcNow);

        await rabbit.PauseAsync();
        try
        {
            await scheduler.ScheduleEventAsync(order, DateTimeOffset.UtcNow.AddSeconds(1));              // scheduling needs only the database
            await Task.Delay(5000);
            Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == order.OrderId);
        }
        finally { await rabbit.UnpauseAsync(); }

        Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == order.OrderId), TimeSpan.FromSeconds(60)));
    }

    [Fact]
    public async Task Two_workers_never_dispatch_the_same_schedule_twice()
    {
        await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        var (connection, scheduling) = await SchedulerAsync();
        await using var _ = scheduling;
        await using var worker1 = await WorkerAsync(connection);
        await using var worker2 = await WorkerAsync(connection);
        var scheduler = scheduling.Services.GetRequiredService<IMessageScheduler>();
        var ids = new List<Guid>();
        for (var i = 0; i < 30; i++)
        {
            var order = new OrderSubmitted(Guid.NewGuid(), i, DateTimeOffset.UtcNow);
            ids.Add(order.OrderId);
            await scheduler.ScheduleEventAsync(order, DateTimeOffset.UtcNow.AddSeconds(2));
        }

        Assert.True(await UntilAsync(() => consumer.Received.Messages.Count >= 30, TimeSpan.FromSeconds(60)));
        await Task.Delay(2000);
        Assert.Equal(30, consumer.Received.Messages.Count);
        Assert.Equal(30, consumer.Received.Messages.Select(m => m.MessageId).Distinct().Count());
    }

    [Fact]
    public async Task An_invalid_payload_is_rejected_at_schedule_time_and_nothing_is_stored()
    {
        var (connection, scheduling) = await SchedulerAsync();
        await using var _ = scheduling;
        var scheduler = scheduling.Services.GetRequiredService<IMessageScheduler>();

        await Assert.ThrowsAsync<PolyTransit.Contracts.ContractValidationException>(() =>
            scheduler.ScheduleEventAsync(new OrderSubmitted(Guid.NewGuid(), -5m, DateTimeOffset.UtcNow), DateTimeOffset.UtcNow.AddMinutes(1)));
        Assert.Null(await scheduler.GetStatusAsync(ScheduleId.New()));                                    // creates the table if the failed call did not
        await using var source = Npgsql.NpgsqlDataSource.Create(connection);
        await using var count = source.CreateCommand("SELECT count(*) FROM polytransit_schedules");
        Assert.Equal(0L, await count.ExecuteScalarAsync());
    }
}
