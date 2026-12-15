// PT-936: the Azure Service Bus event transport (docs/azure-service-bus-go.md).
// The first group needs no broker. The rest run against the Service Bus emulator (`docker compose -f docker-compose.servicebus.yml up -d --wait`,
// POLYTRANSIT_ASB_CONNECTION_STRING): its entities come from conformance/servicebus/emulator-config.json (topics conf.az00.., subscriptions azapp1..azapp4 with
// the target rule), so the adapter runs VerifyExisting without the management API, exactly how a namespace managed by infrastructure code is used.
// The real-namespace test runs only with POLYTRANSIT_ASB_REAL_CONNECTION_STRING (a disposable Standard-tier namespace with Manage rights; docs/live-cloud.md).
package azureservicebus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

var (
	emulatorCS = os.Getenv("POLYTRANSIT_ASB_CONNECTION_STRING")
	realCS     = os.Getenv("POLYTRANSIT_ASB_REAL_CONNECTION_STRING")
	topicSeq   atomic.Int32
)

func needEmulator(t *testing.T) {
	t.Helper()
	if emulatorCS == "" {
		t.Skip("POLYTRANSIT_ASB_CONNECTION_STRING is not set (the Service Bus emulator)")
	}
}

// nextTopic hands out the emulator's pre-created topics conf.az00 .. conf.az39, one per test.
func nextTopic(t *testing.T) string {
	n := int(topicSeq.Add(1)) - 1
	if n >= 40 {
		t.Fatal("the emulator configuration has 40 topics; add more to conformance/servicebus/emulator-config.json")
	}
	return fmt.Sprintf("conf.az%02d", n)
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func until(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func emulatorOptions() Options {
	return Options{ConnectionString: emulatorCS, DisableManagementAPI: true, OperationTimeout: 10 * time.Second}
}

type got struct {
	mu   sync.Mutex
	msgs []*polytransit.Message
}

func (g *got) add(m *polytransit.Message) { g.mu.Lock(); g.msgs = append(g.msgs, m); g.mu.Unlock() }
func (g *got) len() int                   { g.mu.Lock(); defer g.mu.Unlock(); return len(g.msgs) }
func (g *got) all() []*polytransit.Message {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]*polytransit.Message(nil), g.msgs...)
}

// bus builds a Messaging for one application on the emulator: it consumes topic with handler (when set) and publishes it (when publish).
func bus(t *testing.T, app, topic string, handler polytransit.Handler, publish bool, tune func(*polytransit.Config, *Options)) (*polytransit.Messaging, *Transport) {
	t.Helper()
	o := emulatorOptions()
	cfg := polytransit.Config{ApplicationName: app, MaxConsumerAttempts: 3, Retry: &polytransit.RetryConfig{BackoffFactor: 1}, ShutdownTimeout: 5 * time.Second}
	if tune != nil {
		tune(&cfg, &o)
	}
	tr, err := New(app, o)
	must(t, err)
	cfg.Transport = tr
	m, err := polytransit.New(cfg)
	must(t, err)
	if publish {
		must(t, m.Publishes(topic+":1.0", polytransit.Unvalidated()))
	}
	if handler != nil {
		must(t, m.Consumes(topic+":1.0", handler, polytransit.Unvalidated()))
	}
	return m, tr
}

func start(t *testing.T, ms ...*polytransit.Messaging) {
	t.Helper()
	for _, m := range ms {
		must(t, m.Start(context.Background()))
	}
	t.Cleanup(func() {
		for _, m := range ms {
			_ = m.Stop(context.Background())
		}
	})
}

// deadLetters takes everything off the dead-letter queue of one application's subscription.
func deadLetters(t *testing.T, topic, app string, wait time.Duration) []*azservicebus.ReceivedMessage {
	t.Helper()
	client, err := azservicebus.NewClientFromConnectionString(emulatorCS, nil)
	must(t, err)
	defer client.Close(context.Background())
	r, err := client.NewReceiverForSubscription(topic, app, &azservicebus.ReceiverOptions{SubQueue: azservicebus.SubQueueDeadLetter, ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete})
	must(t, err)
	defer r.Close(context.Background())
	// Poll: a receive can come back empty before the broker has dead-lettered anything.
	var msgs []*azservicebus.ReceivedMessage
	deadline := time.Now().Add(wait)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		got, _ := r.ReceiveMessages(ctx, 10, nil)
		cancel()
		msgs = append(msgs, got...)
		if len(msgs) > 0 {
			time.Sleep(500 * time.Millisecond) // collect what else is arriving
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			more, _ := r.ReceiveMessages(ctx, 10, nil)
			cancel()
			return append(msgs, more...)
		}
		time.Sleep(200 * time.Millisecond)
	}
	return msgs
}

// ---- no broker needed -------------------------------------------------------------------------------------------------------

func TestNamesEntitiesLikeTheDotNetAdapter(t *testing.T) {
	topic, err := TopicFor("orders.order-submitted")
	if err != nil || topic != "orders.order-submitted" {
		t.Fatalf("topic %q, %v", topic, err)
	}
	if _, err := TopicFor(strings.Repeat("a", MaxTopicLength+1)); err == nil {
		t.Error("a topic name over 260 characters was accepted")
	}
	if _, err := TopicFor(".orders"); err == nil {
		t.Error("a topic name starting with a dot was accepted")
	}
	if s, err := SubscriptionFor("billing"); err != nil || s != "billing" {
		t.Fatalf("subscription %q, %v", s, err)
	}
	if _, err := SubscriptionFor(strings.Repeat("a", MaxSubscriptionLength+1)); err == nil {
		t.Error("a subscription name over 50 characters was accepted")
	}
	if _, err := SubscriptionFor("bad/name"); err == nil {
		t.Error("a subscription name with a slash was accepted")
	}
	if got, want := TargetFilter("o'brien"), `[x-target-application] IS NULL OR [x-target-application] = 'o''brien'`; got != want {
		t.Errorf("filter %q, want %q", got, want)
	}
}

func TestOptionsAreValidatedBeforeAnythingConnects(t *testing.T) {
	cs := "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=v;UseDevelopmentEmulator=true;"
	for name, tc := range map[string]struct {
		app string
		o   Options
	}{
		"neither":                        {"app", Options{}},
		"both":                           {"app", Options{ConnectionString: cs, FullyQualifiedNamespace: "x.servicebus.windows.net"}},
		"namespace without a credential": {"app", Options{FullyQualifiedNamespace: "x.servicebus.windows.net"}},
		"blank application":              {" ", Options{ConnectionString: cs}},
		"application too long":           {strings.Repeat("a", 51), Options{ConnectionString: cs}},
		"create without management":      {"app", Options{ConnectionString: cs, ProvisioningMode: polytransit.CreateIfMissing, DisableManagementAPI: true}},
		"lock duration":                  {"app", Options{ConnectionString: cs, LockDuration: time.Second}},
		"concurrent calls":               {"app", Options{ConnectionString: cs, MaxConcurrentCalls: -1}},
	} {
		if _, err := New(tc.app, tc.o); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := New("app", Options{ConnectionString: cs}); err != nil {
		t.Errorf("a plain connection string was refused: %v", err)
	}
}

func TestCreatesNothingByDefaultAndDeclaresWhatItSupports(t *testing.T) {
	tr, err := New("app", Options{ConnectionString: "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=v;"})
	must(t, err)
	if tr.o.ProvisioningMode != polytransit.VerifyExisting {
		t.Error("the default provisioning mode creates resources")
	}
	c := tr.Capabilities()
	for _, want := range []polytransit.Capabilities{polytransit.CapEvents, polytransit.CapConsuming, polytransit.CapEventRouteProvisioning, polytransit.CapPreprovisionedResources, polytransit.CapCreatesResources} {
		if !c.Has(want) {
			t.Errorf("missing %s", want)
		}
	}
	for _, not := range []polytransit.Capabilities{polytransit.CapCommands, polytransit.CapRequestReply, polytransit.CapDelayedDelivery, polytransit.CapNotifications} {
		if c.Has(not) {
			t.Errorf("claims %s", not)
		}
	}
	if tr.Provider() != "azure-service-bus" || tr.IsReady() {
		t.Error("provider or readiness")
	}
	noMgmt, _ := New("app", Options{ConnectionString: "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=v;", DisableManagementAPI: true})
	if noMgmt.Capabilities().Has(polytransit.CapCreatesResources) {
		t.Error("claims to create resources without the management API")
	}
	id, _ := polytransit.NewContractIdentity("a.b", "1.0")
	if tr.ConsumerName(id, false) != "app.a.b" {
		t.Errorf("consumer name %q", tr.ConsumerName(id, false))
	}
}

func TestCommandsAndRequestReplyFailExplicitly(t *testing.T) {
	tr, _ := New("app", Options{ConnectionString: "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=v;"})
	m, err := polytransit.New(polytransit.Config{ApplicationName: "app", Transport: tr})
	must(t, err)
	for name, err := range map[string]error{
		"send":     m.Sends("a.cmd:1.0", polytransit.Unvalidated()),
		"handle":   m.Handles("a.cmd:1.0", func(context.Context, *polytransit.Message) error { return nil }, polytransit.Unvalidated()),
		"requests": m.Requests("a.ask:1.0", "a.answer:1.0", polytransit.Unvalidated()),
	} {
		if !errors.Is(err, polytransit.ErrUnsupportedCapability) {
			t.Errorf("%s: %v", name, err)
		}
	}
	id, _ := polytransit.NewContractIdentity("a.cmd", "1.0")
	err = tr.Publish(context.Background(), polytransit.OutboundMessage{Contract: id, Endpoint: "billing", Body: []byte("{}")})
	if !errors.Is(err, polytransit.ErrUnsupportedCapability) {
		t.Errorf("a command published directly: %v", err)
	}
}

func TestClassifiesSendFailuresAsTheNeutralOutcomes(t *testing.T) {
	tr, _ := New("app", Options{ConnectionString: "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=v;"})
	ctx := context.Background()
	cases := []struct {
		name string
		err  error
		want polytransit.PublishOutcome
	}{
		{"missing topic", &azservicebus.Error{Code: azservicebus.CodeNotFound}, polytransit.OutcomeNotSent},
		{"denied", errors.New("amqp:unauthorized-access: nope"), polytransit.OutcomeRejected},
		{"too large", errors.New("amqp:link:message-size-exceeded"), polytransit.OutcomeRejected},
		{"server busy", errors.New("com.microsoft:server-busy"), polytransit.OutcomeNotSent},
		{"timeout", context.DeadlineExceeded, polytransit.OutcomeUnknown},
		{"lost connection", &azservicebus.Error{Code: azservicebus.CodeConnectionLost}, polytransit.OutcomeUnknown},
	}
	for _, c := range cases {
		got, ok := polytransit.ClassifyPublishOutcome(tr.classifySend(ctx, "t", c.err))
		if !ok || got != c.want {
			t.Errorf("%s: %q (ok %v), want %q", c.name, got, ok, c.want)
		}
	}
	var missing *polytransit.ResourceMissingError
	if err := tr.classifySend(ctx, "t", &azservicebus.Error{Code: azservicebus.CodeNotFound}); !errors.As(err, &missing) || missing.Resource != "t" {
		t.Errorf("a missing topic is %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := tr.classifySend(cancelled, "t", context.Canceled); !errors.Is(err, context.Canceled) {
		t.Errorf("the caller's cancellation became %v", err)
	}
}

func TestAPublishBeforeStartIsNotSentAndABadTopicIsRejected(t *testing.T) {
	tr, _ := New("app", Options{ConnectionString: "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=v;"})
	id, _ := polytransit.NewContractIdentity("a.b", "1.0")
	err := tr.Publish(context.Background(), polytransit.OutboundMessage{Contract: id, Body: []byte("{}"), Headers: map[string]string{}})
	if o, _ := polytransit.ClassifyPublishOutcome(err); o != polytransit.OutcomeNotSent {
		t.Errorf("before start: %v (%q)", err, o)
	}
	if tr.Stats().PublishFailed["not-sent"] != 1 {
		t.Errorf("stats %+v", tr.Stats())
	}
	long, _ := polytransit.NewContractIdentity(strings.Repeat("a", 300), "1.0")
	err = tr.Publish(context.Background(), polytransit.OutboundMessage{Contract: long, Body: []byte("{}"), Headers: map[string]string{}})
	if o, _ := polytransit.ClassifyPublishOutcome(err); o != polytransit.OutcomeRejected {
		t.Errorf("a name that can never be a topic: %v (%q)", err, o)
	}
}

func TestAnUnreachableNamespaceIsATransientStartupFailureAndAnUnknownPublish(t *testing.T) {
	cs := "Endpoint=sb://127.0.0.1:1;SharedAccessKeyName=k;SharedAccessKey=v;UseDevelopmentEmulator=true;"
	o := Options{ConnectionString: cs, DisableManagementAPI: true, OperationTimeout: 3 * time.Second}
	tr, _ := New("app", o)
	m, err := polytransit.New(polytransit.Config{ApplicationName: "app", Transport: tr})
	must(t, err)
	must(t, m.Consumes("a.b:1.0", func(context.Context, *polytransit.Message) error { return nil }, polytransit.Unvalidated()))
	err = m.Start(context.Background())
	var se *polytransit.StartupError
	if !errors.As(err, &se) || !se.Transient {
		t.Fatalf("start: %v (transient %v)", err, se != nil && se.Transient)
	}
	if tr.IsReady() {
		t.Error("ready after a failed start")
	}
	ptr, _ := New("app", o)
	p, err := polytransit.New(polytransit.Config{ApplicationName: "app", Transport: ptr})
	must(t, err)
	must(t, p.Publishes("a.b:1.0", polytransit.Unvalidated()))
	must(t, p.Start(context.Background())) // the SDK connects on first use: a publisher starts, and its first publish says what happened
	defer p.Stop(context.Background())
	_, err = p.Publish(context.Background(), "a.b", map[string]string{"text": "x"})
	if !errors.Is(err, polytransit.ErrPublishOutcomeUnknown) {
		t.Fatalf("publish: %v", err)
	}
	if ptr.IsReady() {
		t.Error("ready right after a connection problem")
	}
}

// ---- against the emulator ---------------------------------------------------------------------------------------------------

func TestEveryApplicationGetsOneCopyWithTheEnvelopeIntact(t *testing.T) {
	needEmulator(t)
	topic := nextTopic(t)
	apps := []string{"azapp1", "azapp2", "azapp3"}
	received := map[string]*got{}
	var ms []*polytransit.Messaging
	for _, app := range apps {
		g := &got{}
		received[app] = g
		m, _ := bus(t, app, topic, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, nil)
		ms = append(ms, m)
	}
	producer, _ := bus(t, "azproducer", topic, nil, true, nil)
	start(t, append(ms, producer)...)
	id, err := producer.Publish(context.Background(), topic, map[string]string{"text": "hello"}, polytransit.WithCorrelationID("corr-1"))
	must(t, err)
	for _, app := range apps {
		until(t, app+" to get its copy", 30*time.Second, func() bool { return received[app].len() >= 1 })
	}
	time.Sleep(2 * time.Second) // nobody gets a second copy
	for _, app := range apps {
		if n := received[app].len(); n != 1 {
			t.Fatalf("%s got %d copies", app, n)
		}
		msg := received[app].all()[0]
		if msg.MessageID != id || msg.CorrelationID != "corr-1" || msg.Source != "azproducer" || msg.Contract.String() != topic+":1.0" || string(msg.Payload) != `{"text":"hello"}` {
			t.Errorf("%s: %+v", app, msg)
		}
		if _, leaked := msg.Headers[TargetApplicationProperty]; leaked {
			t.Errorf("%s: the routing property reached the handler", app)
		}
	}
}

func TestTheWorkersOfOneApplicationShareTheWork(t *testing.T) {
	needEmulator(t)
	topic := nextTopic(t)
	var mu sync.Mutex
	var seen []string
	workersUsed := map[int]bool{}
	var ms []*polytransit.Messaging
	for n := 1; n <= 3; n++ {
		m, _ := bus(t, "azapp1", topic, func(_ context.Context, msg *polytransit.Message) error {
			time.Sleep(50 * time.Millisecond)
			mu.Lock()
			seen = append(seen, string(msg.Payload))
			workersUsed[n] = true
			mu.Unlock()
			return nil
		}, false, nil)
		ms = append(ms, m)
	}
	producer, _ := bus(t, "azproducer", topic, nil, true, nil)
	start(t, append(ms, producer)...)
	for i := 0; i < 30; i++ {
		_, err := producer.Publish(context.Background(), topic, map[string]int{"n": i})
		must(t, err)
	}
	until(t, "30 deliveries", 60*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(seen) >= 30 })
	time.Sleep(2 * time.Second)
	mu.Lock()
	defer mu.Unlock()
	sort.Strings(seen)
	for i := 1; i < len(seen); i++ {
		if seen[i] == seen[i-1] {
			t.Fatalf("%s was delivered twice", seen[i])
		}
	}
	if len(seen) != 30 {
		t.Fatalf("%d deliveries, want 30", len(seen))
	}
	if len(workersUsed) < 2 {
		t.Errorf("only %d worker(s) took part", len(workersUsed))
	}
}

func TestWritesAndReadsTheWireFormatOfTheDotNetAdapter(t *testing.T) {
	needEmulator(t)
	topic := nextTopic(t)
	g := &got{}
	consumer, _ := bus(t, "azapp1", topic, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, nil)
	producer, _ := bus(t, "azproducer", topic, nil, true, nil)
	start(t, consumer, producer)
	client, err := azservicebus.NewClientFromConnectionString(emulatorCS, nil)
	must(t, err)
	defer client.Close(context.Background())

	id, err := producer.Publish(context.Background(), topic, map[string]string{"text": "from go"}, polytransit.WithCorrelationID("c-9"))
	must(t, err)
	until(t, "the Go consumer", 30*time.Second, func() bool { return g.len() == 1 })
	// What a raw receiver of another SDK sees on a second subscription: the broker id, content type, correlation id and every header as an application property.
	r, err := client.NewReceiverForSubscription(topic, "azapp2", nil)
	must(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	raws, err := r.ReceiveMessages(ctx, 1, nil)
	must(t, err)
	raw := raws[0]
	must(t, r.CompleteMessage(context.Background(), raw, nil))
	_ = r.Close(context.Background())
	props := map[string]string{}
	for k, v := range raw.ApplicationProperties {
		props[k] = fmt.Sprint(v)
	}
	if raw.MessageID != id || props["x-message-id"] != id {
		t.Errorf("broker id %q, x-message-id %q, want %q", raw.MessageID, props["x-message-id"], id)
	}
	if raw.ContentType == nil || *raw.ContentType != "application/json" || raw.CorrelationID == nil || *raw.CorrelationID != "c-9" {
		t.Errorf("content type %v, correlation %v", raw.ContentType, raw.CorrelationID)
	}
	if props["x-message-type"] != topic || props["x-contract-version"] != "1.0" || props["x-source"] != "azproducer" || props["x-correlation-id"] != "c-9" {
		t.Errorf("properties %v", props)
	}
	var env struct{ Payload map[string]string }
	must(t, json.Unmarshal(raw.Body, &env))
	if env.Payload["text"] != "from go" {
		t.Errorf("body %s", raw.Body)
	}

	// A message written the way the .NET transport writes one (broker id = x-message-id, every header an application property) is consumed unchanged.
	netID := "6f1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a10"
	envelope, _ := json.Marshal(map[string]any{"messageId": netID, "messageType": topic, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z",
		"source": "dotnet-app", "correlationId": "net-corr", "payload": map[string]string{"text": "from dotnet"}})
	s, err := client.NewSender(topic, nil)
	must(t, err)
	ct, corr := "application/json", "net-corr"
	must(t, s.SendMessage(context.Background(), &azservicebus.Message{Body: envelope, ContentType: &ct, MessageID: &netID, CorrelationID: &corr, ApplicationProperties: map[string]any{
		"x-message-id": netID, "x-message-type": topic, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dotnet-app", "x-correlation-id": "net-corr"}}, nil))
	_ = s.Close(context.Background())
	until(t, "the .NET-style message", 30*time.Second, func() bool { return g.len() == 2 })
	m := g.all()[1]
	if m.MessageID != netID || string(m.Payload) != `{"text":"from dotnet"}` || m.Source != "dotnet-app" || m.CorrelationID != "net-corr" {
		t.Errorf("%+v", m)
	}
}

func TestTheInboxRunsAHandlerOnceForADuplicateDelivery(t *testing.T) {
	needEmulator(t)
	topic := nextTopic(t)
	g := &got{}
	consumer, tr := bus(t, "azapp1", topic, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false,
		func(c *polytransit.Config, _ *Options) { c.Inbox = polytransit.NewInMemoryInboxStore() })
	start(t, consumer)
	client, err := azservicebus.NewClientFromConnectionString(emulatorCS, nil)
	must(t, err)
	defer client.Close(context.Background())
	s, err := client.NewSender(topic, nil)
	must(t, err)
	defer s.Close(context.Background())
	// The same message id twice, as a publisher that retried after an unknown outcome produces (the broker has no duplicate detection on these topics).
	id := "6f1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a12"
	envelope, _ := json.Marshal(map[string]any{"messageId": id, "messageType": topic, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "dup", "payload": map[string]string{"text": "once"}})
	headers := map[string]any{"x-message-id": id, "x-message-type": topic, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dup"}
	for range 2 {
		brokerID := fmt.Sprintf("dup-%d", time.Now().UnixNano())
		must(t, s.SendMessage(context.Background(), &azservicebus.Message{Body: envelope, MessageID: &brokerID, ApplicationProperties: headers}, nil))
	}
	until(t, "both copies to be settled", 30*time.Second, func() bool { return tr.Stats().Settled["ack"] >= 2 })
	if g.len() != 1 {
		t.Errorf("the handler ran %d times for one message id", g.len())
	}
}

func TestADeliveryThatIsNotAnEnvelopeIsDeadLetteredAsInvalid(t *testing.T) {
	needEmulator(t)
	topic := nextTopic(t)
	g := &got{}
	consumer, _ := bus(t, "azapp1", topic, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, nil)
	start(t, consumer)
	client, err := azservicebus.NewClientFromConnectionString(emulatorCS, nil)
	must(t, err)
	defer client.Close(context.Background())
	s, err := client.NewSender(topic, nil)
	must(t, err)
	defer s.Close(context.Background())
	must(t, s.SendMessage(context.Background(), &azservicebus.Message{Body: []byte("not json at all"), ApplicationProperties: map[string]any{"x-message-id": "6f1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a11"}}, nil))
	parked := deadLetters(t, topic, "azapp1", 20*time.Second)
	if g.len() != 0 {
		t.Fatal("the handler ran for a message that is not an envelope")
	}
	if len(parked) != 1 || parked[0].DeadLetterReason == nil || *parked[0].DeadLetterReason != "invalid" {
		t.Fatalf("dead letters %+v", parked)
	}
	if v := fmt.Sprint(parked[0].ApplicationProperties["x-invalid-consumer"]); v != "azapp1" { // the diagnostics are properties, as in .NET
		t.Errorf("x-invalid-consumer = %q", v)
	}
}

func TestAMissingSubscriptionFailsStartupNamingItAndCreatesNothing(t *testing.T) {
	needEmulator(t)
	topic := nextTopic(t)
	consumer, tr := bus(t, "no-such-app", topic, func(context.Context, *polytransit.Message) error { return nil }, false, nil)
	err := consumer.Start(context.Background())
	var missing *polytransit.ResourceMissingError
	if !errors.As(err, &missing) {
		t.Fatalf("start: %v", err)
	}
	if missing.Resource != topic+"/no-such-app" || !strings.Contains(missing.Message, "'no-such-app'") || !strings.Contains(missing.Message, TargetRuleName) {
		t.Errorf("%+v", missing)
	}
	if tr.IsReady() {
		t.Error("ready after a failed start")
	}
}

func TestAMissingTopicIsNotSentAndNeverCreated(t *testing.T) {
	needEmulator(t)
	topic := "conf.nosuchtopic"
	producer, _ := bus(t, "azproducer", topic, nil, true, nil)
	start(t, producer)
	_, err := producer.Publish(context.Background(), topic, map[string]string{"text": "x"})
	var missing *polytransit.ResourceMissingError
	if !errors.As(err, &missing) {
		t.Fatalf("publish: %v", err)
	}
	if o, _ := polytransit.ClassifyPublishOutcome(err); o != polytransit.OutcomeNotSent || !strings.Contains(missing.Message, topic) {
		t.Errorf("%q %v", o, missing)
	}
}

func TestAFailingHandlerIsRetriedWithTheAttemptCountedThenSucceeds(t *testing.T) {
	needEmulator(t)
	topic := nextTopic(t)
	var mu sync.Mutex
	var counts, ids []string
	consumer, tr := bus(t, "azapp1", topic, func(_ context.Context, msg *polytransit.Message) error {
		mu.Lock()
		defer mu.Unlock()
		counts = append(counts, msg.Headers["x-retry-count"])
		ids = append(ids, msg.MessageID)
		if len(counts) < 3 {
			return errors.New("boom")
		}
		return nil
	}, false, nil)
	producer, _ := bus(t, "azproducer", topic, nil, true, nil)
	start(t, consumer, producer)
	id, err := producer.Publish(context.Background(), topic, map[string]string{"text": "retry me"})
	must(t, err)
	until(t, "three attempts", 30*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(counts) >= 3 })
	until(t, "the success to be settled", 10*time.Second, func() bool { return tr.Stats().Settled["ack"] >= 1 })
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(counts, ",") != ",1,2" && strings.Join(counts, ",") != "0,1,2" {
		t.Errorf("attempt headers %v", counts)
	}
	for _, got := range ids {
		if got != id {
			t.Errorf("a retry changed the message id: %s != %s", got, id)
		}
	}
	if s := tr.Stats(); s.Settled["retry"] != 2 {
		t.Errorf("stats %+v", s)
	}
}

func TestAMessageThatKeepsFailingIsDeadLetteredWithTheFaultReasonForThatApplicationOnly(t *testing.T) {
	needEmulator(t)
	topic := nextTopic(t)
	var attempts atomic.Int32
	failing, _ := bus(t, "azapp1", topic, func(context.Context, *polytransit.Message) error { attempts.Add(1); return errors.New("always") }, false, nil)
	other := &got{}
	healthy, _ := bus(t, "azapp2", topic, func(_ context.Context, msg *polytransit.Message) error { other.add(msg); return nil }, false, nil)
	producer, _ := bus(t, "azproducer", topic, nil, true, nil)
	start(t, failing, healthy, producer)
	_, err := producer.Publish(context.Background(), topic, map[string]string{"text": "poison"})
	must(t, err)
	parked := deadLetters(t, topic, "azapp1", 30*time.Second)
	if len(parked) != 1 || parked[0].DeadLetterReason == nil || *parked[0].DeadLetterReason != "fault" {
		t.Fatalf("dead letters %+v", parked)
	}
	if v := fmt.Sprint(parked[0].ApplicationProperties["x-error-consumer"]); v != "azapp1" {
		t.Errorf("x-error-consumer = %q", v)
	}
	if attempts.Load() != 3 {
		t.Errorf("%d attempts, want 3", attempts.Load())
	}
	until(t, "the healthy application", 10*time.Second, func() bool { return other.len() == 1 })
	time.Sleep(time.Second)
	if other.len() != 1 {
		t.Errorf("the other application got %d copies: a retry copy leaked across subscriptions", other.len())
	}
	if n := len(deadLetters(t, topic, "azapp2", 3*time.Second)); n != 0 {
		t.Errorf("the healthy application has %d dead letters", n)
	}
}

func TestAGracefulStopLetsARunningHandlerFinishAndSettle(t *testing.T) {
	needEmulator(t)
	topic := nextTopic(t)
	started := make(chan struct{})
	var runs atomic.Int32
	consumer, tr := bus(t, "azapp1", topic, func(_ context.Context, msg *polytransit.Message) error {
		if runs.Add(1) == 1 {
			close(started)
			time.Sleep(2 * time.Second)
		}
		return nil
	}, false, nil)
	producer, _ := bus(t, "azproducer", topic, nil, true, nil)
	start(t, consumer, producer)
	_, err := producer.Publish(context.Background(), topic, map[string]string{"text": "slow"})
	must(t, err)
	<-started
	must(t, consumer.Stop(context.Background())) // bounded by the 5 second shutdown timeout: the handler finishes
	if tr.Stats().Settled["ack"] != 1 {
		t.Errorf("the finished handler was not settled: %+v", tr.Stats())
	}
	time.Sleep(2 * time.Second)
	if runs.Load() != 1 {
		t.Errorf("the handler ran %d times: the message was delivered again", runs.Load())
	}
}

func TestAStopThatInterruptsAHandlerGivesTheMessageBack(t *testing.T) {
	needEmulator(t)
	topic := nextTopic(t)
	release := make(chan struct{})
	var runs atomic.Int32
	slow, _ := bus(t, "azapp1", topic, func(ctx context.Context, msg *polytransit.Message) error {
		runs.Add(1)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return errors.New("interrupted")
	}, false, func(c *polytransit.Config, _ *Options) { c.ShutdownTimeout = time.Second })
	producer, _ := bus(t, "azproducer", topic, nil, true, nil)
	start(t, slow, producer)
	_, err := producer.Publish(context.Background(), topic, map[string]string{"text": "stuck"})
	must(t, err)
	until(t, "the handler to start", 30*time.Second, func() bool { return runs.Load() == 1 })
	must(t, slow.Stop(context.Background()))
	close(release)
	rescued := &got{}
	worker, _ := bus(t, "azapp1", topic, func(_ context.Context, msg *polytransit.Message) error { rescued.add(msg); return nil }, false, nil)
	start(t, worker)
	until(t, "another worker to get the message", 60*time.Second, func() bool { return rescued.len() == 1 })
}

// ---- a real namespace -------------------------------------------------------------------------------------------------------

func TestRealNamespaceCreateIfMissingRoundTrip(t *testing.T) {
	if realCS == "" {
		t.Skip("POLYTRANSIT_ASB_REAL_CONNECTION_STRING is not set (a disposable Standard-tier namespace with Manage rights)")
	}
	topic := fmt.Sprintf("polytransit.live.go%d", time.Now().UnixNano()%1_000_000_000)
	adm, err := admin.NewClientFromConnectionString(realCS, nil)
	must(t, err)
	defer adm.DeleteTopic(context.Background(), topic, nil)
	g := &got{}
	opts := Options{ConnectionString: realCS, ProvisioningMode: polytransit.CreateIfMissing}
	tr, err := New("goapp", opts)
	must(t, err)
	m, err := polytransit.New(polytransit.Config{ApplicationName: "goapp", Transport: tr})
	must(t, err)
	must(t, m.Publishes(topic+":1.0", polytransit.Unvalidated()))
	must(t, m.Consumes(topic+":1.0", func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, polytransit.Unvalidated()))
	start(t, m)
	id, err := m.Publish(context.Background(), topic, map[string]string{"text": "live"})
	must(t, err)
	until(t, "the live delivery", 60*time.Second, func() bool { return g.len() == 1 })
	if g.all()[0].MessageID != id {
		t.Errorf("message id %s != %s", g.all()[0].MessageID, id)
	}
	// A second start finds what exists and alters nothing.
	tr2, _ := New("goapp", opts)
	m2, _ := polytransit.New(polytransit.Config{ApplicationName: "goapp", Transport: tr2})
	must(t, m2.Publishes(topic+":1.0", polytransit.Unvalidated()))
	must(t, m2.Start(context.Background()))
	must(t, m2.Stop(context.Background()))
}
