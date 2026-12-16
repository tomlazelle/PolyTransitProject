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
	return deadLettersOf(t, emulatorCS, topic, app, wait)
}

func deadLettersOf(t *testing.T, connectionString, topic, app string, wait time.Duration) []*azservicebus.ReceivedMessage {
	t.Helper()
	client, err := azservicebus.NewClientFromConnectionString(connectionString, nil)
	must(t, err)
	defer client.Close(context.Background())
	dl := &azservicebus.ReceiverOptions{SubQueue: azservicebus.SubQueueDeadLetter, ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete}
	var r *azservicebus.Receiver
	if app == "" { // a command queue: topic is the queue
		r, err = client.NewReceiverForQueue(topic, dl)
	} else {
		r, err = client.NewReceiverForSubscription(topic, app, dl)
	}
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
	for _, want := range []polytransit.Capabilities{polytransit.CapEvents, polytransit.CapConsuming, polytransit.CapCommands, polytransit.CapEventRouteProvisioning, polytransit.CapPreprovisionedResources, polytransit.CapCreatesResources} {
		if !c.Has(want) {
			t.Errorf("missing %s", want)
		}
	}
	for _, not := range []polytransit.Capabilities{polytransit.CapRequestReply, polytransit.CapDelayedDelivery, polytransit.CapNotifications} {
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

func TestRequestReplyFailsExplicitlyAndCommandsAreSupported(t *testing.T) {
	tr, _ := New("app", Options{ConnectionString: "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=v;"})
	m, err := polytransit.New(polytransit.Config{ApplicationName: "app", Transport: tr})
	must(t, err)
	if err := m.Requests("a.ask:1.0", "a.answer:1.0", polytransit.Unvalidated()); !errors.Is(err, polytransit.ErrUnsupportedCapability) {
		t.Errorf("requests: %v", err)
	}
	must(t, m.Sends("a.cmd:1.0", polytransit.Unvalidated()))
	must(t, m.Handles("a.cmd:1.0", func(context.Context, *polytransit.Message) error { return nil }, polytransit.Unvalidated()))
	if !tr.Capabilities().Has(polytransit.CapCommands) || tr.Capabilities().Has(polytransit.CapRequestReply) || tr.Capabilities().Has(polytransit.CapDelayedDelivery) {
		t.Errorf("capabilities %s", tr.Capabilities())
	}
	id, _ := polytransit.NewContractIdentity("a.cmd", "1.0")
	if tr.ConsumerName(id, true) != "app.a.cmd._command" {
		t.Errorf("command consumer name %q", tr.ConsumerName(id, true))
	}
}

func TestNamesTheCommandQueueLikeTheDotNetAdapter(t *testing.T) {
	q, err := CommandQueueFor("billing", "orders.cancel-order")
	if err != nil || q != "billing/orders.cancel-order._command" {
		t.Fatalf("%q, %v", q, err)
	}
	if _, err := CommandQueueFor("billing", strings.Repeat("a", 260)); err == nil {
		t.Error("a queue name over 260 characters was accepted")
	}
	if _, err := CommandQueueFor("bad endpoint", "a.b"); err == nil {
		t.Error("a queue name with a space was accepted")
	}
	tr, _ := New("app", Options{ConnectionString: "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=v;"})
	long := polytransit.ContractIdentity{Name: strings.Repeat("a", 300), Version: "1.0"}
	err = tr.Publish(context.Background(), polytransit.OutboundMessage{Contract: long, Endpoint: "billing", Body: []byte("{}"), Headers: map[string]string{}})
	if !errors.Is(err, polytransit.ErrPublishRejected) {
		t.Errorf("a command whose queue can never exist: %v (it must be rejected, not a missing endpoint)", err)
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
		got, ok := polytransit.ClassifyPublishOutcome(tr.classifySend(ctx, "t", "", c.err))
		if !ok || got != c.want {
			t.Errorf("%s: %q (ok %v), want %q", c.name, got, ok, c.want)
		}
	}
	var missing *polytransit.ResourceMissingError
	if err := tr.classifySend(ctx, "t", "", &azservicebus.Error{Code: azservicebus.CodeNotFound}); !errors.As(err, &missing) || missing.Resource != "t" {
		t.Errorf("a missing topic is %v", err)
	}
	var enf *polytransit.EndpointNotFoundError
	if err := tr.classifySend(ctx, "billing/a.b._command", "billing", &azservicebus.Error{Code: azservicebus.CodeNotFound}); !errors.As(err, &enf) || enf.Endpoint != "billing" {
		t.Errorf("a missing command queue is %v", err)
	} else if o, _ := polytransit.ClassifyPublishOutcome(err); o != polytransit.OutcomeUnroutable {
		t.Errorf("a missing command queue is %q", o)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := tr.classifySend(cancelled, "t", "", context.Canceled); !errors.Is(err, context.Canceled) {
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
	long := polytransit.ContractIdentity{Name: strings.Repeat("a", 300), Version: "1.0"}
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

// ---- commands against the emulator ------------------------------------------------------------------------------------------

var cmdSeq atomic.Int32

// nextCommand hands out the emulator's pre-created command queues azapp1/conf.cmd0 .. conf.cmd7 (contract conf.cmdN, endpoint azapp1).
func nextCommand(t *testing.T) string {
	n := int(cmdSeq.Add(1)) - 1
	if n >= 8 {
		t.Fatal("the emulator configuration has 8 command queues; add more to conformance/servicebus/emulator-config.json")
	}
	return fmt.Sprintf("conf.cmd%d", n)
}

// cmdBus builds a Messaging for one application that sends contract (when send) and handles it (when handler is set).
func cmdBus(t *testing.T, app, contract string, handler polytransit.Handler, send bool, tune func(*polytransit.Config, *Options)) (*polytransit.Messaging, *Transport) {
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
	if send {
		must(t, m.Sends(contract+":1.0", polytransit.Unvalidated()))
	}
	if handler != nil {
		must(t, m.Handles(contract+":1.0", handler, polytransit.Unvalidated()))
	}
	return m, tr
}

func TestACommandGoesToOneWorkerOfTheEndpointAndIsAcceptedBeforeItIsHandled(t *testing.T) {
	needEmulator(t)
	contract := nextCommand(t)
	var mu sync.Mutex
	var seen []string
	workers := map[int]bool{}
	var firstHandled atomic.Bool
	var ms []*polytransit.Messaging
	for n := 1; n <= 3; n++ {
		m, _ := cmdBus(t, "azapp1", contract, func(_ context.Context, msg *polytransit.Message) error {
			time.Sleep(50 * time.Millisecond)
			firstHandled.Store(true)
			mu.Lock()
			seen = append(seen, msg.MessageID+"|"+msg.CorrelationID+"|"+msg.Source+"|"+msg.Contract.String())
			workers[n] = true
			mu.Unlock()
			return nil
		}, false, nil)
		ms = append(ms, m)
	}
	sender, _ := cmdBus(t, "azsender", contract, nil, true, nil)
	start(t, append(ms, sender)...)
	var ids []string
	for i := 0; i < 20; i++ {
		id, err := sender.Send(context.Background(), contract, "azapp1", map[string]int{"n": i}, polytransit.WithCorrelationID("cmd-corr"))
		must(t, err)
		if i == 0 && firstHandled.Load() {
			t.Error("the command was handled before Send returned: accepted and handled are not distinguished")
		}
		ids = append(ids, id)
	}
	until(t, "20 deliveries", 60*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(seen) >= 20 })
	time.Sleep(2 * time.Second) // nobody gets a second copy: one worker, never fanned out
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 20 {
		t.Fatalf("%d deliveries, want 20", len(seen))
	}
	want := map[string]bool{}
	for _, id := range ids {
		want[id+"|cmd-corr|azsender|"+contract+":1.0"] = true
	}
	for _, s := range seen {
		if !want[s] {
			t.Errorf("unexpected delivery %q", s)
		}
		delete(want, s)
	}
	t.Logf("%d of 3 workers took part", len(workers)) // the spread is the broker's; every command exactly once is the guarantee
}

func TestACommandToAMissingEndpointIsUnroutableCreatesNothingAndIsNeverAnEvent(t *testing.T) {
	needEmulator(t)
	topic := nextTopic(t) // an event topic of this name exists, with subscribers
	subscribers := &got{}
	subscriber, _ := bus(t, "azapp1", topic, func(_ context.Context, msg *polytransit.Message) error { subscribers.add(msg); return nil }, false, nil)
	sender, tr := cmdBus(t, "azsender", topic, nil, true, nil)
	start(t, subscriber, sender)
	for i := 0; i < 2; i++ { // twice: the first attempt must not have created the queue
		_, err := sender.Send(context.Background(), topic, "azapp3", map[string]string{"text": "x"})
		var enf *polytransit.EndpointNotFoundError
		if !errors.As(err, &enf) || enf.Endpoint != "azapp3" || !strings.Contains(enf.Message, "azapp3/"+topic+"._command") {
			t.Fatalf("send %d: %v", i, err)
		}
		if o, _ := polytransit.ClassifyPublishOutcome(err); o != polytransit.OutcomeUnroutable || !errors.Is(err, polytransit.ErrEndpointNotFound) {
			t.Errorf("send %d: %q", i, o)
		}
	}
	if tr.Stats().PublishFailed["unroutable"] != 2 {
		t.Errorf("stats %+v", tr.Stats())
	}
	time.Sleep(2 * time.Second)
	if subscribers.len() != 0 {
		t.Errorf("an event subscriber got %d copies of a command", subscribers.len())
	}
	// A handler for a queue nobody provisioned fails its startup, naming the queue.
	handler, _ := cmdBus(t, "no-queue-app", topic, func(context.Context, *polytransit.Message) error { return nil }, false, nil)
	err := handler.Start(context.Background())
	var missing *polytransit.ResourceMissingError
	if !errors.As(err, &missing) || missing.Resource != "no-queue-app/"+topic+"._command" {
		t.Errorf("handler start: %v", err)
	}
}

func TestWritesAndReadsACommandLikeTheDotNetAdapter(t *testing.T) {
	needEmulator(t)
	contract := nextCommand(t)
	g := &got{}
	handler, _ := cmdBus(t, "azapp1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, nil)
	sender, _ := cmdBus(t, "azsender", contract, nil, true, nil)
	start(t, handler, sender)
	client, err := azservicebus.NewClientFromConnectionString(emulatorCS, nil)
	must(t, err)
	defer client.Close(context.Background())
	queue := "azapp1/" + contract + "._command"

	// A command written the way the .NET transport writes one (broker id = x-message-id, every header a property) is handled unchanged.
	netID := "6f1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a20"
	envelope, _ := json.Marshal(map[string]any{"messageId": netID, "messageType": contract, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z",
		"source": "dotnet-app", "correlationId": "net-corr", "payload": map[string]string{"text": "from dotnet"}})
	s, err := client.NewSender(queue, nil)
	must(t, err)
	ct, corr := "application/json", "net-corr"
	must(t, s.SendMessage(context.Background(), &azservicebus.Message{Body: envelope, ContentType: &ct, MessageID: &netID, CorrelationID: &corr, ApplicationProperties: map[string]any{
		"x-message-id": netID, "x-message-type": contract, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dotnet-app", "x-correlation-id": "net-corr"}}, nil))
	_ = s.Close(context.Background())
	until(t, "the .NET-style command", 30*time.Second, func() bool { return g.len() == 1 })
	m := g.all()[0]
	if m.MessageID != netID || string(m.Payload) != `{"text":"from dotnet"}` || m.Source != "dotnet-app" || m.CorrelationID != "net-corr" {
		t.Errorf("%+v", m)
	}

	// What a raw receiver of another SDK sees of a command the Go sender wrote: stop the handler first so the message stays on the queue.
	must(t, handler.Stop(context.Background()))
	id, err := sender.Send(context.Background(), contract, "azapp1", map[string]string{"text": "from go"}, polytransit.WithCorrelationID("c-7"))
	must(t, err)
	r, err := client.NewReceiverForQueue(queue, nil)
	must(t, err)
	defer r.Close(context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	raws, err := r.ReceiveMessages(ctx, 1, nil)
	must(t, err)
	raw := raws[0]
	must(t, r.CompleteMessage(context.Background(), raw, nil))
	props := map[string]string{}
	for k, v := range raw.ApplicationProperties {
		props[k] = fmt.Sprint(v)
	}
	if raw.MessageID != id || props["x-message-id"] != id || props["x-message-type"] != contract || props["x-source"] != "azsender" || props["x-correlation-id"] != "c-7" {
		t.Errorf("broker id %q, properties %v", raw.MessageID, props)
	}
	if _, targeted := props[TargetApplicationProperty]; targeted {
		t.Error("a command carries the event routing property")
	}
	if raw.ContentType == nil || *raw.ContentType != "application/json" || raw.CorrelationID == nil || *raw.CorrelationID != "c-7" {
		t.Errorf("content type %v, correlation %v", raw.ContentType, raw.CorrelationID)
	}
}

func TestTheInboxRunsACommandHandlerOnceForADuplicateDelivery(t *testing.T) {
	needEmulator(t)
	contract := nextCommand(t)
	g := &got{}
	handler, tr := cmdBus(t, "azapp1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false,
		func(c *polytransit.Config, _ *Options) { c.Inbox = polytransit.NewInMemoryInboxStore() })
	start(t, handler)
	client, err := azservicebus.NewClientFromConnectionString(emulatorCS, nil)
	must(t, err)
	defer client.Close(context.Background())
	s, err := client.NewSender("azapp1/"+contract+"._command", nil)
	must(t, err)
	defer s.Close(context.Background())
	id := "6f1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a21"
	envelope, _ := json.Marshal(map[string]any{"messageId": id, "messageType": contract, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "dup", "payload": map[string]string{"text": "once"}})
	headers := map[string]any{"x-message-id": id, "x-message-type": contract, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dup"}
	for range 2 { // a sender that retried after an unknown outcome
		brokerID := fmt.Sprintf("dup-%d", time.Now().UnixNano())
		must(t, s.SendMessage(context.Background(), &azservicebus.Message{Body: envelope, MessageID: &brokerID, ApplicationProperties: headers}, nil))
	}
	until(t, "both copies to be settled", 30*time.Second, func() bool { return tr.Stats().Settled["ack"] >= 2 })
	if g.len() != 1 {
		t.Errorf("the handler ran %d times for one command id", g.len())
	}
}

func TestAFailingCommandIsRetriedOnItsQueueThenDeadLetteredWithTheFaultReason(t *testing.T) {
	needEmulator(t)
	contract := nextCommand(t)
	var attempts atomic.Int32
	var mu sync.Mutex
	var counts []string
	handler, _ := cmdBus(t, "azapp1", contract, func(_ context.Context, msg *polytransit.Message) error {
		attempts.Add(1)
		mu.Lock()
		counts = append(counts, msg.Headers["x-retry-count"])
		mu.Unlock()
		return errors.New("always")
	}, false, nil)
	sender, _ := cmdBus(t, "azsender", contract, nil, true, nil)
	start(t, handler, sender)
	_, err := sender.Send(context.Background(), contract, "azapp1", map[string]string{"text": "poison"})
	must(t, err)
	parked := deadLetters(t, "azapp1/"+contract+"._command", "", 30*time.Second)
	if len(parked) != 1 || parked[0].DeadLetterReason == nil || *parked[0].DeadLetterReason != "fault" {
		t.Fatalf("dead letters %+v", parked)
	}
	if v := fmt.Sprint(parked[0].ApplicationProperties["x-error-consumer"]); v != "azapp1" {
		t.Errorf("x-error-consumer = %q", v)
	}
	if _, targeted := parked[0].ApplicationProperties[TargetApplicationProperty]; targeted {
		t.Error("a retry copy of a command carried the event routing property")
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts.Load() != 3 || strings.Join(counts, ",") != ",1,2" && strings.Join(counts, ",") != "0,1,2" {
		t.Errorf("%d attempts, headers %v", attempts.Load(), counts)
	}
}

// ---- a real namespace -------------------------------------------------------------------------------------------------------

// The real-namespace tests name every entity "smoke." (topics and contracts) and "smoke-" (applications, hence command queues "smoke-<n>/smoke.<c>._command"),
// which is what the workflow's sweep removes if a run dies. The cleanup is registered before anything starts and deletes the topic (with its subscriptions) and
// the command queue even when the test fails.
type realRig struct {
	t   *testing.T
	adm *admin.Client
}

func newRealRig(t *testing.T) *realRig {
	t.Helper()
	if realCS == "" {
		t.Skip("POLYTRANSIT_ASB_REAL_CONNECTION_STRING is not set (a disposable Standard-tier namespace with Manage rights)")
	}
	adm, err := admin.NewClientFromConnectionString(realCS, nil)
	must(t, err)
	return &realRig{t: t, adm: adm}
}

// contract returns a fresh contract name and registers its topic for deletion.
func (r *realRig) contract() string {
	c := fmt.Sprintf("smoke.go%d", time.Now().UnixNano()%1_000_000_000_000)
	r.t.Cleanup(func() { _, _ = r.adm.DeleteTopic(context.Background(), c, nil) })
	return c
}

// app returns an application name and registers the command queue it receives contract on for deletion.
func (r *realRig) app(name, contract string) string {
	app := "smoke-" + name
	r.t.Cleanup(func() { _, _ = r.adm.DeleteQueue(context.Background(), app+"/"+contract+"._command", nil) })
	return app
}

func (r *realRig) bus(app, contract string, handler polytransit.Handler, publish, handles, send bool, maxAttempts int) *polytransit.Messaging {
	r.t.Helper()
	return r.busWith(app, contract, handler, publish, handles, send, maxAttempts, nil)
}

// busWith is bus with a hook to adjust the messaging configuration (an inbox, for example).
func (r *realRig) busWith(app, contract string, handler polytransit.Handler, publish, handles, send bool, maxAttempts int, tune func(*polytransit.Config)) *polytransit.Messaging {
	r.t.Helper()
	tr, err := New(app, Options{ConnectionString: realCS, ProvisioningMode: polytransit.CreateIfMissing})
	must(r.t, err)
	cfg := polytransit.Config{ApplicationName: app, Transport: tr, MaxConsumerAttempts: maxAttempts, Retry: &polytransit.RetryConfig{BackoffFactor: 1}}
	if tune != nil {
		tune(&cfg)
	}
	m, err := polytransit.New(cfg)
	must(r.t, err)
	switch {
	case handler != nil && handles:
		must(r.t, m.Handles(contract+":1.0", handler, polytransit.Unvalidated()))
	case handler != nil:
		must(r.t, m.Consumes(contract+":1.0", handler, polytransit.Unvalidated()))
	}
	if publish {
		must(r.t, m.Publishes(contract+":1.0", polytransit.Unvalidated()))
	}
	if send {
		must(r.t, m.Sends(contract+":1.0", polytransit.Unvalidated()))
	}
	return m
}

// Create-if-missing creates the topic and subscription, and an event published by one application reaches another.
func TestRealNamespaceCreateIfMissingRoundTrip(t *testing.T) {
	r := newRealRig(t)
	contract := r.contract()
	g := &got{}
	consumer := r.bus(r.app("go-c", contract), contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, false, false, 0)
	producer := r.bus(r.app("go-p", contract), contract, nil, true, false, false, 0)
	start(t, consumer, producer)
	id, err := producer.Publish(context.Background(), contract, map[string]string{"text": "live"})
	must(t, err)
	until(t, "the live delivery", 90*time.Second, func() bool { return g.len() == 1 })
	if g.all()[0].MessageID != id {
		t.Errorf("message id %s != %s", g.all()[0].MessageID, id)
	}
}

// A command to an endpoint that has not started is EndpointNotFound and creates no queue; once the endpoint starts the same send succeeds.
func TestRealNamespaceCommandToAnEndpointBeforeAndAfterItStarts(t *testing.T) {
	r := newRealRig(t)
	contract := r.contract()
	rcv := r.app("go-rcv", contract)
	cmd := &got{}
	sender := r.bus(r.app("go-snd", contract), contract, nil, false, false, true, 0)
	receiver := r.bus(rcv, contract, func(_ context.Context, msg *polytransit.Message) error { cmd.add(msg); return nil }, false, true, false, 0)
	start(t, sender)
	_, err := sender.Send(context.Background(), contract, rcv, map[string]string{"text": "too early"})
	var enf *polytransit.EndpointNotFoundError
	if !errors.As(err, &enf) || !errors.Is(err, polytransit.ErrEndpointNotFound) || enf.Endpoint != rcv {
		t.Fatalf("send before the endpoint started: %v", err)
	}
	if res, err := r.adm.GetQueue(context.Background(), rcv+"/"+contract+"._command", nil); err == nil && res != nil {
		t.Fatal("a sender created the command queue")
	}
	start(t, receiver)
	t0 := time.Now()
	var id string
	for { // a real namespace needs a moment before a just-created queue is found by a sender
		id, err = sender.Send(context.Background(), contract, rcv, map[string]string{"text": "live command"})
		if err == nil || !errors.Is(err, polytransit.ErrEndpointNotFound) || time.Since(t0) > 60*time.Second {
			break
		}
		time.Sleep(time.Second)
	}
	must(t, err)
	t.Logf("command accepted %.1fs after the receiver started", time.Since(t0).Seconds())
	until(t, "the live command", 90*time.Second, func() bool { return cmd.len() >= 1 })
	if cmd.all()[0].MessageID != id {
		t.Errorf("command id %s != %s", cmd.all()[0].MessageID, id)
	}
}

// A command handler that always fails is dead-lettered with the fault reason and the original message id (one attempt, so the test is fast).
func TestRealNamespaceAFailingCommandIsDeadLetteredWithItsMessageID(t *testing.T) {
	r := newRealRig(t)
	contract := r.contract()
	rcv := r.app("go-rcv", contract)
	sender := r.bus(r.app("go-snd", contract), contract, nil, false, false, true, 0)
	receiver := r.bus(rcv, contract, func(context.Context, *polytransit.Message) error { return errors.New("always") }, false, true, false, 1)
	start(t, receiver, sender)
	id, err := sender.Send(context.Background(), contract, rcv, map[string]string{"text": "poison"})
	must(t, err)
	parked := deadLettersOf(t, realCS, rcv+"/"+contract+"._command", "", 90*time.Second)
	if len(parked) != 1 || parked[0].DeadLetterReason == nil || *parked[0].DeadLetterReason != "fault" {
		t.Fatalf("dead letters %+v", parked)
	}
	if parked[0].MessageID != id {
		t.Errorf("dead-lettered id %q, sent %q", parked[0].MessageID, id)
	}
}

func TestRetryCopyCarriesOnlyAnExplicitTTL(t *testing.T) {
	now := time.Now()
	zero, minute := time.Duration(0), time.Minute
	enq := now.Add(-time.Second)
	exp := now.Add(time.Minute)
	if got := copyTTL(&azservicebus.ReceivedMessage{}, now); got != nil {
		t.Errorf("no expiry: %v", got)
	}
	if got := copyTTL(&azservicebus.ReceivedMessage{TimeToLive: &zero, ExpiresAt: &enq}, now); got != nil { // what a real namespace reports for a message sent without a TTL
		t.Errorf("zero TTL with ExpiresAt == enqueue time: %v", got)
	}
	got := copyTTL(&azservicebus.ReceivedMessage{TimeToLive: &minute, ExpiresAt: &exp}, now)
	if got == nil || *got != time.Minute {
		t.Errorf("explicit TTL: %v", got)
	}
}
