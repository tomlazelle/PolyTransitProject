using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.Client.Outbox;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using PolyTransit.Outbox;
using PolyTransit.Publishing;
using PolyTransit.Transport;

namespace PolyTransit.Transport.Conformance;

/// <summary>
/// The transport conformance suite (PT-802, ADR 015). A provider's test project subclasses it and supplies an <see cref="ITransportHarness"/>; every adapter must pass the
/// same scenarios. Scenarios that need a capability the adapter does not report are skipped by their precondition, and the "unsupported is refused" scenarios take their place.
/// Contract validation and schema checks happen in the shared consumer pipeline, not in the transport, so they are covered by the pipeline tests and the cross-language wire suite;
/// what the transport owes the pipeline (an invalid delivery is parked, never lost or looped) is tested here.
/// </summary>
public abstract class TransportConformanceTests : IAsyncLifetime
{
    protected static readonly TimeSpan Wait = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Quiet = TimeSpan.FromSeconds(1.5);
    private static readonly RetrySchedule Fast = new(maxAttempts: 5, initialDelay: TimeSpan.FromMilliseconds(300), maxDelay: TimeSpan.FromMilliseconds(300), backoffFactor: 1, jitter: false);

    private ITransportHarness _h = null!;
    private readonly List<IMessageTransport> _started = [];

    /// <summary>The provider's harness for a fresh broker session.</summary>
    protected abstract Task<ITransportHarness> CreateHarnessAsync();

    public async Task InitializeAsync() => _h = await CreateHarnessAsync();

    public async Task DisposeAsync()
    {
        foreach (var t in _started)
            try { await t.StopAsync(CancellationToken.None); } catch { /* already stopped by the test */ }
        if (_h is not null) await _h.DisposeAsync();
    }

    private string NewContract() => _h.AllocateContract();

    private string NewApp(string role) => _h.AllocateApplication(role);

    private async Task<IMessageTransport> StartAsync(TransportAppSpec spec)
    {
        var transport = await _h.CreateAsync(spec);
        await transport.StartAsync(CancellationToken.None);
        _started.Add(transport);
        return transport;
    }

    private async Task StopAsync(IMessageTransport transport)
    {
        await transport.StopAsync(CancellationToken.None);
        _started.Remove(transport);
    }

    private async Task ConsumeAsync(IMessageTransport transport, string contract, IInboundMessageHandler handler, bool command = false)
    {
        var consumer = Assert.IsAssignableFrom<IConsumerTransport>(transport);
        await consumer.StartConsumingAsync([new ConsumerEndpoint(new ContractIdentity(contract, "1.0"), handler, command)], CancellationToken.None);
    }

    private static OutboundTransportMessage Message(string contract, Guid? id = null, string body = "{\"n\":1}", string? endpoint = null, IDictionary<string, string>? extra = null)
    {
        var messageId = (id ?? Guid.NewGuid()).ToString();
        var headers = new Dictionary<string, string>
        {
            [MessageHeaders.MessageId] = messageId,
            [MessageHeaders.MessageType] = contract,
            [MessageHeaders.ContractVersion] = "1.0",
            [MessageHeaders.CorrelationId] = "corr-" + messageId,
            [MessageHeaders.CausationId] = "cause-" + messageId,
            [MessageHeaders.Source] = "conformance",
            [MessageHeaders.TraceParent] = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
        };
        if (extra is not null) foreach (var (k, v) in extra) headers[k] = v;
        return new OutboundTransportMessage(contract, Encoding.UTF8.GetBytes(body), headers, endpoint);
    }

    /// <summary>A started publisher for <paramref name="contract"/> (the event route declared, where the adapter needs it).</summary>
    private async Task<IMessageTransport> PublisherAsync(string contract, TransportAppSpec? spec = null)
    {
        var publisher = await StartAsync(spec ?? new TransportAppSpec(NewApp("pub")));
        await _h.DeclareEventPublisherAsync(publisher, contract);
        return publisher;
    }

    [Fact]
    public void An_adapter_that_cannot_pause_drop_connections_or_create_resources_here_documents_why()
    {
        if (!_h.CanPauseBroker) Assert.False(string.IsNullOrWhiteSpace(_h.NoPauseReason), "CanPauseBroker is false: set NoPauseReason to say why (the unknown-outcome scenarios are not run)");
        if (_h.ExpectedCapabilities.HasFlag(TransportCapabilities.CreatesResources) && !_h.CanTestResourceCreation) Assert.False(string.IsNullOrWhiteSpace(_h.NoResourceCreationReason), "CanTestResourceCreation is false: set NoResourceCreationReason to say why (the create-from-nothing scenario is not run)");
        if (!_h.CanDropConnections) Assert.False(string.IsNullOrWhiteSpace(_h.NoDropReason), "CanDropConnections is false: set NoDropReason to say why (the connection-recovery scenario is not run)");
    }

    // ---- capabilities ------------------------------------------------------------------------------------------

    [Fact]
    public async Task The_adapter_reports_exactly_the_capabilities_the_harness_expects()
    {
        var transport = await _h.CreateAsync(new TransportAppSpec(NewApp("caps"), ReportUnroutable: true));   // the mode in which the adapter claims its full set
        Assert.Equal(_h.ExpectedProvider, transport.ProviderName());
        Assert.Equal(_h.ExpectedCapabilities, transport.GetCapabilities());   // no more (an untested claim) and no less (silently lost feature)
    }

    [Fact]
    public async Task A_capability_the_adapter_lacks_is_refused_and_never_degraded()
    {
        var transport = await _h.CreateAsync(new TransportAppSpec(NewApp("refuse"), ReportUnroutable: true));
        foreach (var capability in Enum.GetValues<TransportCapabilities>().Where(c => c != TransportCapabilities.None && !_h.ExpectedCapabilities.HasFlag(c)))
        {
            var ex = Assert.Throws<UnsupportedTransportCapabilityException>(() => transport.Require(capability, "conformance"));
            Assert.Equal(capability, ex.Capability);
            Assert.Equal(_h.ExpectedProvider, ex.Provider);
        }
        if (!_h.ExpectedCapabilities.HasFlag(TransportCapabilities.CreatesResources))
            Assert.Throws<UnsupportedTransportCapabilityException>(() => transport.RequireProvisioning(TransportProvisioningMode.CreateIfMissing));
        if (!_h.ExpectedCapabilities.HasFlag(TransportCapabilities.PreprovisionedResources))
            Assert.Throws<UnsupportedTransportCapabilityException>(() => transport.RequireProvisioning(TransportProvisioningMode.VerifyExisting));
    }

    [Fact]
    public async Task Without_the_commands_capability_the_dispatcher_refuses_a_command_and_it_is_never_fanned_out_as_an_event()
    {
        if (_h.ExpectedCapabilities.HasFlag(TransportCapabilities.Commands)) return;   // the adapter supports commands: scenario not applicable
        var contract = NewContract();
        var app = NewApp("sub");
        var recorder = new Recorder();
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app)), contract, new ScriptedHandler(recorder));
        var publisher = await PublisherAsync(contract);

        var id = Guid.NewGuid();
        var store = new InMemoryOutboxStore();
        store.Add(new NewOutboxEntry(id, contract, app, null, new Dictionary<string, string> { [MessageHeaders.MessageId] = id.ToString() }, "{}"));
        await new OutboxBatchPublisher(store, publisher, new OutboxOptions { MaxAttempts = 1 }, NullLogger<OutboxBatchPublisher>.Instance).DispatchOnceAsync(CancellationToken.None);

        await Task.Delay(Quiet);
        Assert.Equal(0, recorder.Count);                          // the endpoint was not ignored and the command was not published as an event
        Assert.Equal(1, store.Count(OutboxState.Failed));         // refused: poison with the capability error
    }

    // ---- events ------------------------------------------------------------------------------------------------

    [Fact]
    public async Task An_event_reaches_every_consuming_application_with_the_envelope_and_headers_unchanged()
    {
        var contract = NewContract();
        var recorders = new[] { new Recorder(), new Recorder() };
        foreach (var recorder in recorders) await ConsumeAsync(await StartAsync(new TransportAppSpec(NewApp("sub"))), contract, new ScriptedHandler(recorder));
        var publisher = await PublisherAsync(contract);

        var body = "{\"text\":\"héllo ü \\\"quoted\\\" \U0001F600\",\"pad\":\"" + new string('x', 100_000) + "\"}";
        var sent = Message(contract, body: body, extra: new Dictionary<string, string> { ["x-custom"] = "välue", ["x-empty"] = "" });
        await publisher.PublishAsync(sent, CancellationToken.None);   // returning = the broker accepted it

        foreach (var recorder in recorders)
        {
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, Wait), "every application receives its own copy");
            var got = Assert.Single(recorder.Messages);
            Assert.Equal(body, Encoding.UTF8.GetString(got.Body.Span));   // byte for byte
            foreach (var (key, value) in sent.Headers)
            {
                Assert.True(got.Headers.TryGetValue(key, out var seen), $"header {key} is delivered");
                Assert.Equal(value, seen);   // identity, correlation, causation, source, trace context and custom headers all survive
            }
            Assert.Equal(0, Recorder.RetryCount(got));
        }
    }

    [Fact]
    public async Task Workers_of_one_application_compete_so_each_message_is_handled_by_one_of_them()
    {
        var contract = NewContract();
        var app = NewApp("workers");
        var one = new Recorder(); var two = new Recorder();
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app)), contract, new ScriptedHandler(one));
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app)), contract, new ScriptedHandler(two));
        var publisher = await PublisherAsync(contract);

        var ids = Enumerable.Range(0, 20).Select(_ => Guid.NewGuid()).ToList();
        foreach (var id in ids) await publisher.PublishAsync(Message(contract, id), CancellationToken.None);

        Assert.True(await one.WaitForAsync(_ => one.Count + two.Count >= ids.Count, Wait));
        await Task.Delay(Quiet);
        var all = one.Ids.Concat(two.Ids).ToList();
        Assert.Equal(ids.Select(i => i.ToString()).Order(), all.Order());   // every message exactly once across the workers
    }

    [Fact]
    public async Task A_publish_with_no_one_to_receive_it_is_reported_only_where_the_adapter_can_detect_it()
    {
        var contract = NewContract();
        var publisher = await PublisherAsync(contract, new TransportAppSpec(NewApp("pub"), ReportUnroutable: true));
        if (_h.ExpectedCapabilities.HasFlag(TransportCapabilities.UnroutableDetection))
        {
            var ex = await Assert.ThrowsAnyAsync<UnroutableMessageException>(() => publisher.PublishAsync(Message(contract), CancellationToken.None));
            Assert.Equal(PublishOutcome.Unroutable, PublishOutcomeClassifier.Classify(ex));
        }
        else
        {
            await publisher.PublishAsync(Message(contract), CancellationToken.None);   // accepted: nothing to detect, and nothing pretends otherwise
            Assert.Equal(PublishOutcome.Accepted, PublishOutcomeClassifier.Classify(null));
        }
    }

    // ---- commands ----------------------------------------------------------------------------------------------

    [Fact]
    public async Task A_command_goes_to_the_named_endpoint_only()
    {
        if (!_h.ExpectedCapabilities.HasFlag(TransportCapabilities.Commands)) return;
        var billing = NewApp("billing"); var audit = NewApp("audit");
        var contract = _h.AllocateCommandContract(billing);
        var billingCommands = new Recorder(); var billingEvents = new Recorder(); var auditEvents = new Recorder();
        var billingTransport = await StartAsync(new TransportAppSpec(billing));
        await ConsumeAsync(billingTransport, contract, new ScriptedHandler(billingCommands), command: true);
        await ConsumeAsync(billingTransport, contract, new ScriptedHandler(billingEvents));   // the same application also subscribes to the event of that contract
        await ConsumeAsync(await StartAsync(new TransportAppSpec(audit)), contract, new ScriptedHandler(auditEvents));   // an event subscriber of the same contract
        var sender = await PublisherAsync(contract);

        var id = Guid.NewGuid();
        await sender.PublishAsync(Message(contract, id, endpoint: billing), CancellationToken.None);

        Assert.True(await billingCommands.WaitForAsync(r => r.Count >= 1, Wait));
        Assert.Equal(id.ToString(), Assert.Single(billingCommands.Ids));
        await Task.Delay(Quiet);
        Assert.Equal(0, auditEvents.Count);     // never fanned out to event subscribers
        Assert.Equal(0, billingEvents.Count);   // not even to the addressee's own event subscription
    }

    [Fact]
    public async Task A_command_to_an_endpoint_that_does_not_exist_is_reported_not_dropped()
    {
        if (!_h.ExpectedCapabilities.HasFlag(TransportCapabilities.Commands)) return;
        var contract = NewContract();
        var sender = await PublisherAsync(contract);
        var ex = await Assert.ThrowsAsync<EndpointNotFoundException>(() => sender.PublishAsync(Message(contract, endpoint: NewApp("nobody")), CancellationToken.None));
        Assert.Equal(PublishOutcome.Unroutable, PublishOutcomeClassifier.Classify(ex));
    }

    [Fact]
    public async Task Workers_of_one_endpoint_compete_for_commands_so_each_command_is_handled_once()
    {
        if (!_h.ExpectedCapabilities.HasFlag(TransportCapabilities.Commands)) return;
        var app = NewApp("cmdworkers");
        var contract = _h.AllocateCommandContract(app);
        var one = new Recorder(); var two = new Recorder();
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app)), contract, new ScriptedHandler(one), command: true);
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app)), contract, new ScriptedHandler(two), command: true);
        var sender = await PublisherAsync(contract);

        var ids = Enumerable.Range(0, 20).Select(_ => Guid.NewGuid()).ToList();
        foreach (var id in ids) await sender.PublishAsync(Message(contract, id, endpoint: app), CancellationToken.None);

        Assert.True(await one.WaitForAsync(_ => one.Count + two.Count >= ids.Count, Wait));
        await Task.Delay(Quiet);
        Assert.Equal(ids.Select(i => i.ToString()).Order(), one.Ids.Concat(two.Ids).Order());   // every command exactly once across the workers, never fanned out
    }

    [Fact]
    public async Task A_command_keeps_its_envelope_and_a_failing_one_is_retried_then_parked()
    {
        if (!_h.ExpectedCapabilities.HasFlag(TransportCapabilities.Commands)) return;
        var app = NewApp("cmdsettle");
        var contract = _h.AllocateCommandContract(app);
        var recorder = new Recorder();
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app, Retry: Fast)), contract,
            new ScriptedHandler(recorder, (_, attempt, _) => Task.FromResult(attempt < 2 ? new InboundResult(InboundDisposition.Retry, "again") : new InboundResult(InboundDisposition.Fault, "conformance"))), command: true);
        var id = Guid.NewGuid();
        await (await PublisherAsync(contract)).PublishAsync(Message(contract, id, endpoint: app), CancellationToken.None);

        Assert.True(await recorder.WaitForAsync(r => r.Count >= 2, Wait));
        var deadline = DateTime.UtcNow + Wait;
        while (await _h.CountParkedAsync(app, contract, command: true, ParkedKind.Fault) < 1 && DateTime.UtcNow < deadline) await Task.Delay(100);
        await Task.Delay(Quiet);
        Assert.Equal(2, recorder.Count);
        Assert.Equal(1, await _h.CountParkedAsync(app, contract, command: true, ParkedKind.Fault));
        Assert.All(recorder.Messages, m =>
        {
            Assert.Equal(id.ToString(), m.Headers[MessageHeaders.MessageId]);
            Assert.Equal("corr-" + id, m.Headers[MessageHeaders.CorrelationId]);
            Assert.Equal("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", m.Headers[MessageHeaders.TraceParent]);
        });
    }

    // ---- request / response ------------------------------------------------------------------------------------

    private static IReadOnlyDictionary<string, string> ReplyHeaders(string requestId, string status = "ok") => new Dictionary<string, string>
    {
        [MessageHeaders.MessageId] = Guid.NewGuid().ToString(),
        [MessageHeaders.MessageKind] = MessageHeaders.ResponseKind,
        [MessageHeaders.InReplyTo] = requestId,
        [MessageHeaders.ReplyStatus] = status,
        [MessageHeaders.CausationId] = requestId,
        [MessageHeaders.ExpiresAt] = DateTime.UtcNow.AddSeconds(30).ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", System.Globalization.CultureInfo.InvariantCulture),
    };

    private async Task<(IRequestTransport Transport, Recorder Replies, string Address)> RequesterAsync(string app)
    {
        var transport = Assert.IsAssignableFrom<IRequestTransport>(await StartAsync(new TransportAppSpec(app)));
        var replies = new Recorder();
        var address = await transport.StartReplyConsumerAsync(m => { replies.Add(m); return Task.CompletedTask; }, CancellationToken.None);
        return (transport, replies, address);
    }

    [Fact]
    public async Task A_request_is_answered_through_the_reply_address_of_the_process_that_asked()
    {
        if (!_h.ExpectedCapabilities.HasFlag(TransportCapabilities.RequestReply)) return;
        var responderApp = NewApp("responder"); var callerApp = NewApp("caller");
        var contract = _h.AllocateCommandContract(responderApp);
        var responder = await StartAsync(new TransportAppSpec(responderApp));
        var requests = new Recorder();
        await ConsumeAsync(responder, contract, new ScriptedHandler(requests, async (m, _, ct) =>
        {
            var id = m.Headers[MessageHeaders.MessageId];
            await ((IRequestTransport)responder).PublishReplyAsync(m.Headers[MessageHeaders.ReplyTo], Encoding.UTF8.GetBytes("{\"doubled\":2}"), ReplyHeaders(id), ct);
            return new InboundResult(InboundDisposition.Ack);
        }), command: true);
        var (caller, replies, address) = await RequesterAsync(callerApp);
        Assert.True(ReplyAddresses.IsValid(address));

        var requestId = Guid.NewGuid();
        var request = Message(contract, requestId, endpoint: responderApp, extra: new Dictionary<string, string>
        {
            [MessageHeaders.MessageKind] = MessageHeaders.RequestKind, [MessageHeaders.ReplyTo] = address,
        });
        await caller.PublishAsync(request with { Expiration = TimeSpan.FromSeconds(30) }, CancellationToken.None);

        Assert.True(await replies.WaitForAsync(r => r.Count >= 1, Wait));
        var reply = Assert.Single(replies.Messages);
        Assert.Equal(requestId.ToString(), reply.Headers[MessageHeaders.InReplyTo]);
        Assert.Equal("ok", reply.Headers[MessageHeaders.ReplyStatus]);
        Assert.Equal("{\"doubled\":2}", Encoding.UTF8.GetString(reply.Body.Span));
    }

    private static OutboundTransportMessage Request(string contract, string endpoint, string replyTo, Guid? id = null) =>
        Message(contract, id, endpoint: endpoint, extra: new Dictionary<string, string>
        {
            [MessageHeaders.MessageKind] = MessageHeaders.RequestKind, [MessageHeaders.ReplyTo] = replyTo,
            [MessageHeaders.ExpiresAt] = DateTime.UtcNow.AddSeconds(60).ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", System.Globalization.CultureInfo.InvariantCulture),
        }) with { Expiration = TimeSpan.FromSeconds(60) };

    [Fact]
    public async Task A_reply_goes_to_one_process_only_even_when_several_instances_of_the_application_ask()
    {
        if (!_h.ExpectedCapabilities.HasFlag(TransportCapabilities.RequestReply)) return;
        var responderApp = NewApp("replier"); var app = NewApp("twins");
        var contract = _h.AllocateCommandContract(responderApp);
        var responder = Assert.IsAssignableFrom<IRequestTransport>(await StartAsync(new TransportAppSpec(responderApp)));
        var requests = new Recorder();
        await ConsumeAsync(responder, contract, new ScriptedHandler(requests), command: true);
        var (first, firstReplies, firstAddress) = await RequesterAsync(app);
        var (second, secondReplies, secondAddress) = await RequesterAsync(app);
        Assert.NotEqual(firstAddress, secondAddress);
        var one = Guid.NewGuid(); var two = Guid.NewGuid();
        await first.PublishAsync(Request(contract, responderApp, firstAddress, one), CancellationToken.None);
        await second.PublishAsync(Request(contract, responderApp, secondAddress, two), CancellationToken.None);
        Assert.True(await requests.WaitForAsync(r => r.Count >= 2, Wait));

        foreach (var request in requests.Messages.OrderBy(m => m.Headers[MessageHeaders.MessageId] == two.ToString() ? 0 : 1))   // the second caller is answered first
            await responder.PublishReplyAsync(request.Headers[MessageHeaders.ReplyTo], Encoding.UTF8.GetBytes("{}"), ReplyHeaders(request.Headers[MessageHeaders.MessageId]), CancellationToken.None);

        Assert.True(await firstReplies.WaitForAsync(r => r.Count >= 1, Wait));
        Assert.True(await secondReplies.WaitForAsync(r => r.Count >= 1, Wait));
        await Task.Delay(Quiet);
        Assert.Equal(one.ToString(), Assert.Single(firstReplies.Messages).Headers[MessageHeaders.InReplyTo]);
        Assert.Equal(two.ToString(), Assert.Single(secondReplies.Messages).Headers[MessageHeaders.InReplyTo]);
    }

    [Fact]
    public async Task A_reply_to_a_caller_that_has_stopped_is_not_an_error_for_the_responder_and_a_restarted_caller_never_sees_it()
    {
        if (!_h.ExpectedCapabilities.HasFlag(TransportCapabilities.RequestReply)) return;
        var responderApp = NewApp("late"); var app = NewApp("goner");
        var contract = _h.AllocateCommandContract(responderApp);
        var responder = Assert.IsAssignableFrom<IRequestTransport>(await StartAsync(new TransportAppSpec(responderApp)));
        var requests = new Recorder();
        await ConsumeAsync(responder, contract, new ScriptedHandler(requests), command: true);
        var (caller, _, gone) = await RequesterAsync(app);
        await caller.PublishAsync(Request(contract, responderApp, gone), CancellationToken.None);
        Assert.True(await requests.WaitForAsync(r => r.Count >= 1, Wait));
        await StopAsync(caller);   // a graceful stop: its reply address is gone
        var (restartedCaller, restartedReplies, restarted) = await RequesterAsync(app);
        Assert.NotEqual(gone, restarted);   // a new process, a new address
        await restartedCaller.PublishAsync(Request(contract, responderApp, restarted), CancellationToken.None);   // it is listening too (on AWS only while a request is pending)

        var old = requests.Messages.First(m => m.Headers[MessageHeaders.ReplyTo] == gone);
        await responder.PublishReplyAsync(gone, Encoding.UTF8.GetBytes("{}"), ReplyHeaders(old.Headers[MessageHeaders.MessageId]), CancellationToken.None);   // the caller no longer exists: not an error

        await Task.Delay(Quiet);
        Assert.Equal(0, restartedReplies.Count);
    }

    // ---- settlement --------------------------------------------------------------------------------------------

    [Fact]
    public async Task An_acknowledged_message_is_not_delivered_again()
    {
        var contract = NewContract(); var app = NewApp("ack");
        var recorder = new Recorder();
        var consumer = await StartAsync(new TransportAppSpec(app));
        await ConsumeAsync(consumer, contract, new ScriptedHandler(recorder));
        await (await PublisherAsync(contract)).PublishAsync(Message(contract), CancellationToken.None);
        Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, Wait));

        await StopAsync(consumer);                                                   // a restart would redeliver anything unacknowledged
        var again = new Recorder();
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app)), contract, new ScriptedHandler(again));
        await Task.Delay(Quiet);
        Assert.Equal(1, recorder.Count);
        Assert.Equal(0, again.Count);
    }

    [Fact]
    public async Task A_retry_redelivers_the_same_message_after_the_delay_and_counts_the_attempt()
    {
        var contract = NewContract(); var app = NewApp("retry");
        var recorder = new Recorder();
        var times = new List<DateTime>();
        var handler = new ScriptedHandler(recorder, (_, attempt, _) =>
        {
            lock (times) times.Add(DateTime.UtcNow);
            return Task.FromResult(attempt < 3 ? new InboundResult(InboundDisposition.Retry, "try again") : InboundResult.Ack);
        });
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app, Retry: Fast)), contract, handler);
        var id = Guid.NewGuid();
        await (await PublisherAsync(contract)).PublishAsync(Message(contract, id), CancellationToken.None);

        Assert.True(await recorder.WaitForAsync(r => r.Count >= 3, Wait));
        await Task.Delay(Quiet);
        var got = recorder.Messages.ToList();
        Assert.Equal(3, got.Count);
        Assert.All(got, m => Assert.Equal(id.ToString(), m.Headers[MessageHeaders.MessageId]));   // the same identity every time
        Assert.Equal(new[] { 0, 1, 2 }, got.Select(Recorder.RetryCount));                          // attempts are counted
        Assert.True((times[2] - times[0]).TotalMilliseconds >= 450, "two retries wait at least their delay each (allowing clock slack)");
    }

    [Fact]
    public async Task A_deferred_message_comes_back_without_spending_an_attempt()
    {
        var contract = NewContract(); var app = NewApp("defer");
        var recorder = new Recorder();
        var handler = new ScriptedHandler(recorder, (_, attempt, _) => Task.FromResult(attempt == 1 ? new InboundResult(InboundDisposition.Defer, "busy") : InboundResult.Ack));
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app, Retry: Fast)), contract, handler);
        await (await PublisherAsync(contract)).PublishAsync(Message(contract), CancellationToken.None);

        Assert.True(await recorder.WaitForAsync(r => r.Count >= 2, Wait));
        Assert.All(recorder.Messages, m => Assert.Equal(0, Recorder.RetryCount(m)));
    }

    [Theory]
    [InlineData(InboundDisposition.Fault, ParkedKind.Fault)]
    [InlineData(InboundDisposition.Invalid, ParkedKind.Invalid)]
    public async Task A_fault_or_invalid_message_is_parked_once_and_never_redelivered(InboundDisposition disposition, ParkedKind kind)
    {
        var contract = NewContract(); var app = NewApp("park");
        var recorder = new Recorder();
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app, Retry: Fast)), contract,
            new ScriptedHandler(recorder, (_, _, _) => Task.FromResult(new InboundResult(disposition, "conformance"))));
        await (await PublisherAsync(contract)).PublishAsync(Message(contract), CancellationToken.None);

        Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, Wait));
        var deadline = DateTime.UtcNow + Wait;
        while (await _h.CountParkedAsync(app, contract, command: false, kind) < 1 && DateTime.UtcNow < deadline) await Task.Delay(100);
        await Task.Delay(Quiet);
        Assert.Equal(1, await _h.CountParkedAsync(app, contract, command: false, kind));
        Assert.Equal(1, recorder.Count);
    }

    [Fact]
    public async Task A_discarded_message_is_dropped_without_being_parked_or_redelivered()
    {
        var contract = NewContract(); var app = NewApp("discard");
        var recorder = new Recorder();
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app, Retry: Fast)), contract,
            new ScriptedHandler(recorder, (_, _, _) => Task.FromResult(new InboundResult(InboundDisposition.Discard, "conformance"))));
        await (await PublisherAsync(contract)).PublishAsync(Message(contract), CancellationToken.None);

        Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, Wait));
        await Task.Delay(Quiet);
        Assert.Equal(1, recorder.Count);
        Assert.Equal(0, await _h.CountParkedAsync(app, contract, false, ParkedKind.Fault));
        Assert.Equal(0, await _h.CountParkedAsync(app, contract, false, ParkedKind.Invalid));
    }

    [Fact]
    public async Task A_handler_that_outlives_the_brokers_hold_window_keeps_its_message_and_is_not_redelivered_while_it_runs()
    {
        if (_h.HoldWindowToOutlast is not { } running) return;
        var contract = NewContract(); var app = NewApp("longrun");
        var recorder = new Recorder();
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app)), contract,
            new ScriptedHandler(recorder, async (_, _, ct) => { await Task.Delay(running, ct); return InboundResult.Ack; }));
        var id = Guid.NewGuid();
        await (await PublisherAsync(contract)).PublishAsync(Message(contract, id), CancellationToken.None);

        Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, Wait));
        await Task.Delay(running + Quiet);   // the handler finishes and settles; the message must not have come back meanwhile or afterwards
        Assert.Equal(id.ToString(), Assert.Single(recorder.Ids));
    }

    // ---- shutdown, redelivery, concurrency -----------------------------------------------------------------------

    [Fact]
    public async Task A_message_in_flight_at_shutdown_is_redelivered_with_the_same_id_never_lost()
    {
        var contract = NewContract(); var app = NewApp("shutdown");
        var first = new Recorder();
        var stuck = new ScriptedHandler(first, async (_, _, ct) => { await Task.Delay(Timeout.Infinite, ct); return InboundResult.Ack; });   // finishes only when cancelled
        var spec = new TransportAppSpec(app, ShutdownTimeout: TimeSpan.FromSeconds(1));
        var consumer = await StartAsync(spec);
        await ConsumeAsync(consumer, contract, stuck);
        var id = Guid.NewGuid();
        await (await PublisherAsync(contract)).PublishAsync(Message(contract, id), CancellationToken.None);
        Assert.True(await first.WaitForAsync(r => r.Count >= 1, Wait));

        var stopped = System.Diagnostics.Stopwatch.StartNew();
        await StopAsync(consumer);                                          // graceful: waits up to the shutdown timeout, then cancels the handler
        Assert.True(stopped.Elapsed < TimeSpan.FromSeconds(20), "shutdown is bounded by the shutdown timeout");

        var second = new Recorder();
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app)), contract, new ScriptedHandler(second));
        Assert.True(await second.WaitForAsync(r => r.Count >= 1, Wait), "the unacknowledged message is delivered again");
        Assert.Equal(id.ToString(), Assert.Single(second.Ids));
    }

    [Fact]
    public async Task Handler_concurrency_never_exceeds_the_configured_limit()
    {
        foreach (var limit in new[] { 1, 3 })
        {
            var c = NewContract(); var app = NewApp("conc");   // fresh names per limit keep the runs independent
            var recorder = new Recorder();
            var handler = new ScriptedHandler(recorder, async (_, _, ct) => { await Task.Delay(150, ct); return InboundResult.Ack; });
            await ConsumeAsync(await StartAsync(new TransportAppSpec(app, HandlerConcurrency: limit)), c, handler);
            var publisher = await PublisherAsync(c);
            for (var i = 0; i < 9; i++) await publisher.PublishAsync(Message(c), CancellationToken.None);
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 9, Wait));
            Assert.True(handler.MaxConcurrent <= limit, $"limit {limit}, saw {handler.MaxConcurrent}");
            if (limit > 1) Assert.True(handler.MaxConcurrent > 1, "the limit is actually used");
        }
    }

    // ---- provisioning ------------------------------------------------------------------------------------------

    [Fact]
    public async Task An_adapter_that_creates_resources_starts_from_nothing_and_the_mapping_is_the_adapters_own()
    {
        if (!_h.ExpectedCapabilities.HasFlag(TransportCapabilities.CreatesResources) || !_h.CanTestResourceCreation) return;
        var contract = NewContract(); var app = NewApp("fresh");
        Assert.False(await _h.ConsumerResourceExistsAsync(app, contract, command: false));
        var recorder = new Recorder();
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app)), contract, new ScriptedHandler(recorder));
        Assert.True(await _h.ConsumerResourceExistsAsync(app, contract, command: false));
        // Starting again over the existing resources is idempotent.
        var second = new Recorder();
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app)), contract, new ScriptedHandler(second));
        await (await PublisherAsync(contract)).PublishAsync(Message(contract), CancellationToken.None);
        Assert.True(await recorder.WaitForAsync(_ => recorder.Count + second.Count >= 1, Wait), "the message reaches one of the workers over the existing resources");
    }

    [Fact]
    public async Task An_adapter_that_supports_preprovisioned_resources_verifies_and_never_creates()
    {
        if (!_h.ExpectedCapabilities.HasFlag(TransportCapabilities.PreprovisionedResources)) return;
        await _h.RunPreprovisionedScenarioAsync();
    }

    // ---- connection ----------------------------------------------------------------------------------------------

    [Fact]
    public async Task After_the_connection_drops_consuming_and_publishing_resume()
    {
        if (!_h.CanDropConnections) return;
        var contract = NewContract(); var app = NewApp("drop");
        var recorder = new Recorder();
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app)), contract, new ScriptedHandler(recorder));
        var publisher = await PublisherAsync(contract);
        await publisher.PublishAsync(Message(contract), CancellationToken.None);
        Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, Wait));

        await _h.DropConnectionsAsync();
        var second = Guid.NewGuid();
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(60);
        while (true)
        {
            try { await publisher.PublishAsync(Message(contract, second), CancellationToken.None); break; }
            catch (Exception ex) when (ex is TransportUnavailableException or UnroutableMessageException or InvalidOperationException && DateTime.UtcNow < deadline) { await Task.Delay(500); }
        }
        Assert.True(await recorder.WaitForAsync(r => r.Ids.Contains(second.ToString()), TimeSpan.FromSeconds(60)), "the consumer recovered and receives new messages");
    }

    // ---- unknown outcome and the outbox -----------------------------------------------------------------------------

    [Fact]
    public async Task A_publish_whose_answer_never_arrives_is_unknown_and_a_retry_carries_the_same_message_id()
    {
        if (!_h.CanPauseBroker) return;
        var contract = NewContract(); var app = NewApp("unknown");
        var recorder = new Recorder();
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app)), contract, new ScriptedHandler(recorder));
        var publisher = await PublisherAsync(contract, new TransportAppSpec(NewApp("pub"), ConfirmTimeout: TimeSpan.FromSeconds(2)));
        var message = Message(contract);

        await _h.PauseBrokerAsync();
        try
        {
            var ex = await Assert.ThrowsAsync<PublishOutcomeUnknownException>(() => publisher.PublishAsync(message, CancellationToken.None));
            Assert.Equal(PublishOutcome.Unknown, PublishOutcomeClassifier.Classify(ex));
        }
        finally { await _h.ResumeBrokerAsync(); }

        await publisher.PublishAsync(message, CancellationToken.None);   // retried with the identical message
        Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, Wait));
        Assert.All(recorder.Ids, id => Assert.Equal(message.Headers[MessageHeaders.MessageId], id));   // it may arrive twice; it is always the same id
    }

    [Fact]
    public async Task A_handler_that_acknowledges_into_a_broker_outage_leaves_a_consumer_that_recovers_and_every_delivery_keeps_its_message_id()
    {
        if (!_h.CanPauseBroker) return;
        var contract = NewContract(); var app = NewApp("outage");
        var recorder = new Recorder();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handler = new ScriptedHandler(recorder, async (_, attempt, ct) =>
        {
            if (attempt == 1) await release.Task.WaitAsync(ct);   // the handler is still running when the broker goes away
            return InboundResult.Ack;
        });
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app)), contract, handler);
        var publisher = await PublisherAsync(contract);
        var first = Guid.NewGuid();
        await publisher.PublishAsync(Message(contract, first), CancellationToken.None);
        Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, Wait));

        await _h.PauseBrokerAsync();
        release.SetResult();                                   // the handler finishes and acknowledges into the outage
        await Task.Delay(TimeSpan.FromSeconds(1));
        await _h.ResumeBrokerAsync();

        // Whether the acknowledgement was applied or lost is the broker's business (a lost one means a redelivery, which the assertions allow); what is asserted is that the consumer recovers and ids are never altered.
        var sentinel = Guid.NewGuid();
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(60);
        while (true)
        {
            try { await publisher.PublishAsync(Message(contract, sentinel), CancellationToken.None); break; }
            catch (Exception ex) when (ex is TransportUnavailableException or PublishOutcomeUnknownException or UnroutableMessageException or InvalidOperationException && DateTime.UtcNow < deadline) { await Task.Delay(500); }
        }
        Assert.True(await recorder.WaitForAsync(r => r.Ids.Contains(sentinel.ToString()), TimeSpan.FromSeconds(60)), "the consumer recovered after the outage");
        Assert.All(recorder.Ids, id => Assert.Contains(id, new[] { first.ToString(), sentinel.ToString() }));   // redeliveries keep the canonical message id
    }

    [Fact]
    public async Task A_message_published_twice_under_one_id_is_delivered_twice_with_that_id_so_the_inbox_can_collapse_it()
    {
        // At-least-once is the contract: the transport neither de-duplicates nor loses; the consumer pipeline's inbox (covered by its own tests and the provider reliability tests) collapses the copies.
        var contract = NewContract(); var app = NewApp("dup");
        var recorder = new Recorder();
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app)), contract, new ScriptedHandler(recorder));
        var publisher = await PublisherAsync(contract);
        var message = Message(contract);
        await publisher.PublishAsync(message, CancellationToken.None);
        await publisher.PublishAsync(message, CancellationToken.None);   // a publisher retry after an unknown outcome
        Assert.True(await recorder.WaitForAsync(r => r.Count >= 2, Wait));
        Assert.All(recorder.Ids, id => Assert.Equal(message.Headers[MessageHeaders.MessageId], id));
    }

    [Fact]
    public async Task An_outbox_dispatcher_that_dies_after_the_broker_accepted_a_message_publishes_it_again_under_the_same_id_and_never_loses_it()
    {
        var contract = NewContract(); var app = NewApp("crash");
        var recorder = new Recorder();
        await ConsumeAsync(await StartAsync(new TransportAppSpec(app)), contract, new ScriptedHandler(recorder));
        var transport = await PublisherAsync(contract);
        var store = new InMemoryOutboxStore { FailNextMarkSent = true };
        var id = Guid.NewGuid();
        store.Add(new NewOutboxEntry(id, contract, null, null, new Dictionary<string, string> { [MessageHeaders.MessageId] = id.ToString(), [MessageHeaders.MessageType] = contract }, "{\"n\":1}"));
        var options = new OutboxOptions { Lease = TimeSpan.FromSeconds(4), RetryInitialDelay = TimeSpan.FromMilliseconds(100), RetryMaxDelay = TimeSpan.FromMilliseconds(200), MaxAttempts = 20 };
        var dispatcher = new OutboxBatchPublisher(store, transport, options, NullLogger<OutboxBatchPublisher>.Instance);

        await Assert.ThrowsAsync<IOException>(() => dispatcher.DispatchOnceAsync(CancellationToken.None));   // published, then "died" before recording it
        Assert.Equal(0, store.Count(OutboxState.Sent));
        Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, Wait), "the broker had accepted it");

        var deadline = DateTime.UtcNow + Wait;
        while (store.Count(OutboxState.Sent) < 1 && DateTime.UtcNow < deadline) { await dispatcher.DispatchOnceAsync(CancellationToken.None); await Task.Delay(200); }
        Assert.Equal(1, store.Count(OutboxState.Sent));
        Assert.True(await recorder.WaitForAsync(r => r.Count >= 2, Wait), "at least once: the row was published again after its lease expired");
        Assert.All(recorder.Ids, got => Assert.Equal(id.ToString(), got));
    }

    [Fact]
    public async Task The_outbox_dispatcher_delivers_events_and_commands_through_the_transport_and_recovers_from_an_unknown_outcome()
    {
        var app = NewApp("outbox");
        var eventContract = NewContract(); var commandContract = _h.AllocateCommandContract(app);
        var events = new Recorder(); var commands = new Recorder();
        var consumer = await StartAsync(new TransportAppSpec(app));
        await ConsumeAsync(consumer, eventContract, new ScriptedHandler(events));
        var supportsCommands = _h.ExpectedCapabilities.HasFlag(TransportCapabilities.Commands);
        if (supportsCommands) await ConsumeAsync(consumer, commandContract, new ScriptedHandler(commands), command: true);

        var dispatcherTransport = await PublisherAsync(eventContract, new TransportAppSpec(NewApp("disp"), ConfirmTimeout: TimeSpan.FromSeconds(2)));
        var store = new InMemoryOutboxStore();
        NewOutboxEntry Row(string contract, string? endpoint)
        {
            var id = Guid.NewGuid();
            return new NewOutboxEntry(id, contract, endpoint, null, new Dictionary<string, string> { [MessageHeaders.MessageId] = id.ToString(), [MessageHeaders.MessageType] = contract }, "{\"n\":1}");
        }
        var eventRow = Row(eventContract, null);
        store.Add(eventRow);
        var commandRow = supportsCommands ? Row(commandContract, app) : null;
        if (commandRow is not null) store.Add(commandRow);
        var expected = commandRow is null ? 1 : 2;

        var options = new OutboxOptions { RetryInitialDelay = TimeSpan.FromMilliseconds(100), RetryMaxDelay = TimeSpan.FromMilliseconds(200), MaxAttempts = 20 };
        var dispatcher = new OutboxBatchPublisher(store, dispatcherTransport, options, NullLogger<OutboxBatchPublisher>.Instance);

        if (_h.CanPauseBroker)
        {
            await _h.PauseBrokerAsync();
            try { await dispatcher.DispatchOnceAsync(CancellationToken.None); }   // sent, no answer: unknown, so the rows stay pending for another attempt
            finally { await _h.ResumeBrokerAsync(); }
            Assert.Equal(0, store.Count(OutboxState.Sent));
        }

        var deadline = DateTime.UtcNow + Wait;
        while (store.Count(OutboxState.Sent) < expected && DateTime.UtcNow < deadline)
        {
            await dispatcher.DispatchOnceAsync(CancellationToken.None);
            await Task.Delay(150);
        }
        Assert.Equal(expected, store.Count(OutboxState.Sent));
        Assert.True(await events.WaitForAsync(r => r.Count >= 1, Wait));
        Assert.All(events.Ids, id => Assert.Equal(eventRow.MessageId.ToString(), id));   // possibly delivered twice, never under another identity
        if (commandRow is not null)
        {
            Assert.True(await commands.WaitForAsync(r => r.Count >= 1, Wait));
            Assert.All(commands.Ids, id => Assert.Equal(commandRow.MessageId.ToString(), id));
        }
    }
}
