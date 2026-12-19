// PT-946: the AWS SNS/SQS event transport (docs/aws-sns-sqs-go.md).
// The first group needs no AWS. The rest run against LocalStack 4.4 (POLYTRANSIT_AWS_ENDPOINT_URL, e.g. http://localhost:4566; docs/live-cloud.md): every test
// uses contracts with random names, so runs never see each other's topics and queues. LocalStack does not enforce IAM, so the "denied" paths are unit-tested
// from error codes. The real-account test runs only with POLYTRANSIT_AWS_REAL=1 (a disposable account, credentials and AWS_REGION from the usual AWS chain; docs/live-cloud.md).
package awssnssqs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

var (
	endpoint = os.Getenv("POLYTRANSIT_AWS_ENDPOINT_URL")
	realAWS  = os.Getenv("POLYTRANSIT_AWS_REAL") == "1"
)

func needLocalStack(t *testing.T) {
	t.Helper()
	if endpoint == "" {
		t.Skip("POLYTRANSIT_AWS_ENDPOINT_URL is not set (LocalStack)")
	}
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

// contractName is a fresh contract name per test, so topics and queues never collide between tests or runs.
func contractName() string {
	const letters = "abcdefghijklmnopqrstuvwxyz"
	b := make([]byte, 10)
	for i := range b {
		b[i] = letters[rand.Intn(len(letters))]
	}
	return "conf.aw" + string(b)
}

func localOptions() Options {
	return Options{Region: "us-east-1", ServiceURL: endpoint, Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		ProvisioningMode: polytransit.CreateIfMissing, WaitTime: time.Second, OperationTimeout: 10 * time.Second}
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

// bus builds a Messaging for one application: it consumes contract with handler (when set) and publishes it (when publish).
func bus(t *testing.T, app, contract string, handler polytransit.Handler, publish bool, tune func(*polytransit.Config, *Options)) (*polytransit.Messaging, *Transport) {
	t.Helper()
	o := localOptions()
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
		must(t, m.Publishes(contract+":1.0", polytransit.Unvalidated()))
	}
	if handler != nil {
		must(t, m.Consumes(contract+":1.0", handler, polytransit.Unvalidated()))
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

// raw AWS clients for the tests that look at the wire.
func rawClients(t *testing.T) (*sns.Client, *sqs.Client) {
	t.Helper()
	o := localOptions()
	cfg, err := config.LoadDefaultConfig(context.Background(), config.WithRegion(o.Region), config.WithCredentialsProvider(o.Credentials))
	must(t, err)
	return sns.NewFromConfig(cfg, func(x *sns.Options) { x.BaseEndpoint = aws.String(endpoint) }), sqs.NewFromConfig(cfg, func(x *sqs.Options) { x.BaseEndpoint = aws.String(endpoint) })
}

// takeParked takes everything off a parking queue.
func takeParked(t *testing.T, queue string, wait time.Duration) []sqstypes.Message {
	t.Helper()
	return takeParkedN(t, queue, 1, wait)
}

// takeParkedN polls until n messages are on a parking queue (SQS may return fewer than are there) or wait passes.
func takeParkedN(t *testing.T, queue string, n int, wait time.Duration) []sqstypes.Message {
	t.Helper()
	_, q := rawClients(t)
	u, err := q.GetQueueUrl(context.Background(), &sqs.GetQueueUrlInput{QueueName: aws.String(ParkingQueueFor(queue))})
	must(t, err)
	var out []sqstypes.Message
	deadline := time.Now().Add(wait)
	for time.Now().Before(deadline) && len(out) < n {
		r, err := q.ReceiveMessage(context.Background(), &sqs.ReceiveMessageInput{QueueUrl: u.QueueUrl, MaxNumberOfMessages: 10, WaitTimeSeconds: 2, MessageAttributeNames: []string{"All"}})
		must(t, err)
		out = append(out, r.Messages...)
	}
	return out
}

// ---- no AWS needed ----------------------------------------------------------------------------------------------------------

func TestNamesResourcesLikeTheDotNetAdapter(t *testing.T) {
	topic, err := TopicFor("pt-", "orders.order-submitted")
	if err != nil || topic != "pt-orders_porder-submitted" {
		t.Fatalf("topic %q, %v", topic, err)
	}
	q, err := QueueFor("pt-", "billing_app", "orders.order-submitted")
	if err != nil || q != "pt-billing_uapp__orders_porder-submitted" {
		t.Fatalf("queue %q, %v", q, err)
	}
	if ParkingQueueFor(q) != q+"__dlq" {
		t.Error("parking queue name")
	}
	if Escape("a/b.c_d") != "a_sb_pc_ud" {
		t.Errorf("escape %q", Escape("a/b.c_d"))
	}
	if Escape("a.b") == Escape("a_pb") {
		t.Error("two different names collide after escaping")
	}
	if _, err := TopicFor("pt-", strings.Repeat("a", MaxTopicLength)); err == nil {
		t.Error("a topic name over 256 characters was accepted")
	}
	if _, err := QueueFor("pt-", "app", strings.Repeat("a", 80)); err == nil {
		t.Error("a queue name that leaves no room for the parking suffix was accepted")
	}
	if _, err := TopicFor("pt-", "has space"); err == nil {
		t.Error("a name with a space was accepted")
	}
}

func TestOptionsAreValidatedBeforeAnythingConnects(t *testing.T) {
	for name, tc := range map[string]struct {
		app string
		o   Options
	}{
		"blank application": {" ", Options{}},
		"account":           {"app", Options{AccountID: "123"}},
		"prefix":            {"app", Options{NamePrefix: "a__b"}},
		"prefix char":       {"app", Options{NamePrefix: "a.b"}},
		"concurrent calls":  {"app", Options{MaxConcurrentCalls: -1}},
		"wait":              {"app", Options{WaitTime: 21 * time.Second}},
		"visibility":        {"app", Options{VisibilityTimeout: 13 * time.Hour}},
		"receive count":     {"app", Options{MaxReceiveCount: -1}},
		"retention":         {"app", Options{MessageRetention: 15 * 24 * time.Hour}},
		"timeout":           {"app", Options{OperationTimeout: -time.Second}},
	} {
		if _, err := New(tc.app, tc.o); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := New("app", Options{}); err != nil {
		t.Errorf("default options were refused: %v", err)
	}
	if _, err := New("app", Options{NoPrefix: true, AccountID: "123456789012"}); err != nil {
		t.Errorf("no prefix was refused: %v", err)
	}
}

func TestCreatesNothingByDefaultAndDeclaresWhatItSupports(t *testing.T) {
	tr, err := New("app", Options{})
	must(t, err)
	if tr.o.ProvisioningMode != polytransit.VerifyExisting {
		t.Error("the default provisioning mode creates resources")
	}
	caps := tr.Capabilities()
	for _, c := range []polytransit.Capabilities{polytransit.CapEvents, polytransit.CapConsuming, polytransit.CapCommands, polytransit.CapRequestReply, polytransit.CapEventRouteProvisioning, polytransit.CapCreatesResources, polytransit.CapPreprovisionedResources} {
		if caps&c == 0 {
			t.Errorf("capability %v missing", c)
		}
	}
	for _, c := range []polytransit.Capabilities{polytransit.CapNotifications, polytransit.CapDelayedDelivery} {
		if caps&c != 0 {
			t.Errorf("capability %v is claimed", c)
		}
	}
	if tr.Provider() != "aws-sns-sqs" || tr.IsReady() {
		t.Error("provider or readiness before start")
	}
	if tr.ConsumerName(polytransit.ContractIdentity{Name: "orders.x", Version: "1.0"}, false) != "app.orders.x" {
		t.Error("consumer name")
	}
}

func TestRequestsAreAcceptedAndANameThatCannotOwnAReplyQueueIsRefused(t *testing.T) {
	tr, err := New("app", Options{})
	must(t, err)
	m, _ := polytransit.New(polytransit.Config{ApplicationName: "app", Transport: tr})
	must(t, m.Requests("orders.x:1.0", "orders.y:1.0", polytransit.Unvalidated()))
	long, _ := New(strings.Repeat("a", 70), Options{})
	if long.ValidateReplyOwner(strings.Repeat("a", 70)) == nil {
		t.Error("an application whose reply queue name is over the SQS limit was accepted")
	}
}

type apiErr struct{ code string }

func (e apiErr) Error() string                 { return e.code }
func (e apiErr) ErrorCode() string             { return e.code }
func (e apiErr) ErrorMessage() string          { return e.code }
func (e apiErr) ErrorFault() smithy.ErrorFault { return smithy.FaultUnknown }

func TestClassifiesFailuresAsTheNeutralOutcomes(t *testing.T) {
	tr, err := New("app", Options{})
	must(t, err)
	cases := []struct {
		err  error
		want polytransit.PublishOutcome
	}{
		{apiErr{"NotFound"}, polytransit.OutcomeNotSent},
		{apiErr{"AuthorizationError"}, polytransit.OutcomeRejected},
		{apiErr{"InvalidParameter"}, polytransit.OutcomeRejected},
		{apiErr{"Throttled"}, polytransit.OutcomeNotSent},
		{apiErr{"ExpiredToken"}, polytransit.OutcomeNotSent},
		{errors.New("connection reset by peer"), polytransit.OutcomeUnknown},
		{context.DeadlineExceeded, polytransit.OutcomeUnknown},
	}
	for _, tc := range cases {
		got, ok := polytransit.ClassifyPublishOutcome(tr.translate("pt-x", tc.err, "SNS", "topic"))
		if !ok || got != tc.want {
			t.Errorf("%v: %v (%v), want %v", tc.err, got, ok, tc.want)
		}
	}
	if !errors.Is(tr.translate("pt-x", apiErr{"NotFound"}, "SNS", "topic"), polytransit.ErrResourceMissing) {
		t.Error("a missing topic is not a ResourceMissingError")
	}
}

func TestAPublishBeforeStartIsNotSentAndABadTopicIsRejected(t *testing.T) {
	tr, err := New("app", Options{})
	must(t, err)
	err = tr.Publish(context.Background(), polytransit.OutboundMessage{Contract: polytransit.ContractIdentity{Name: "orders.x", Version: "1.0"}, Headers: map[string]string{}})
	if o, ok := polytransit.ClassifyPublishOutcome(err); !ok || o != polytransit.OutcomeNotSent {
		t.Errorf("before start: %v %v", o, err)
	}
	tr.started, tr.sns = true, sns.New(sns.Options{})
	err = tr.Publish(context.Background(), polytransit.OutboundMessage{Contract: polytransit.ContractIdentity{Name: "has space", Version: "1.0"}, Headers: map[string]string{}})
	if o, ok := polytransit.ClassifyPublishOutcome(err); !ok || o != polytransit.OutcomeRejected {
		t.Errorf("bad name: %v %v", o, err)
	}
}

func TestAnUnreachableAWSIsATransientStartupFailure(t *testing.T) {
	o := localOptions()
	o.ServiceURL = "http://127.0.0.1:1"
	o.MaxRetries = -1
	o.OperationTimeout = 2 * time.Second
	tr, err := New("app", o)
	must(t, err)
	tr.DeclarePublisher(polytransit.ContractIdentity{Name: "conf.unreachable", Version: "1.0"})
	err = tr.Start(context.Background())
	var se *polytransit.StartupError
	if !errors.As(err, &se) || !se.Transient {
		t.Fatalf("startup error %v", err)
	}
	if tr.IsReady() {
		t.Error("ready after a failed start")
	}
}

func TestAConnectionFailureIsAnUnknownPublishAndAProblemOnOneSideIsNotHiddenByTheOther(t *testing.T) {
	tr, err := New("app", Options{})
	must(t, err)
	tr.started, tr.sns = true, sns.New(sns.Options{})
	err = tr.translate("pt-x", &net.OpError{Op: "dial", Err: errors.New("connection refused")}, "SNS", "topic")
	if o, ok := polytransit.ClassifyPublishOutcome(err); !ok || o != polytransit.OutcomeUnknown {
		t.Errorf("outcome %v %v", o, err)
	}
	if tr.IsReady() {
		t.Error("ready right after an unknown publish")
	}
	tr.recvProblem.Store(0) // a receive that succeeds does not clear a publishing problem
	if tr.IsReady() {
		t.Error("a receive success hid a publishing problem")
	}
	tr.sendProblem.Store(0)
	tr.pollerFailed.Store(true)
	if tr.IsReady() {
		t.Error("ready with a dead poller")
	}
}

// ---- LocalStack -------------------------------------------------------------------------------------------------------------

func TestEveryApplicationGetsOneCopyWithTheEnvelopeIntact(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	apps := []string{"awapp1", "awapp2", "awapp3"}
	received := map[string]*got{}
	var ms []*polytransit.Messaging
	for _, app := range apps {
		g := &got{}
		received[app] = g
		m, _ := bus(t, app, contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, nil)
		ms = append(ms, m)
	}
	producer, _ := bus(t, "awproducer", contract, nil, true, nil)
	start(t, append(ms, producer)...)
	id, err := producer.Publish(context.Background(), contract, map[string]string{"text": "hello"}, polytransit.WithCorrelationID("corr-1"))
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
		if msg.MessageID != id || msg.CorrelationID != "corr-1" || msg.Source != "awproducer" || msg.Contract.String() != contract+":1.0" || string(msg.Payload) != `{"text":"hello"}` {
			t.Errorf("%s: %+v", app, msg)
		}
	}
}

func TestTheWorkersOfOneApplicationShareTheWork(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	var mu sync.Mutex
	var seen []string
	workersUsed := map[int]bool{}
	var ms []*polytransit.Messaging
	for n := 1; n <= 3; n++ {
		m, _ := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error {
			time.Sleep(50 * time.Millisecond)
			mu.Lock()
			seen = append(seen, string(msg.Payload))
			workersUsed[n] = true
			mu.Unlock()
			return nil
		}, false, nil)
		ms = append(ms, m)
	}
	producer, _ := bus(t, "awproducer", contract, nil, true, nil)
	start(t, append(ms, producer)...)
	for i := 0; i < 30; i++ {
		_, err := producer.Publish(context.Background(), contract, map[string]int{"n": i})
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

func TestVerifyExistingUsesWhatCreateIfMissingMade(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	g := &got{}
	creator, _ := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, true, nil)
	must(t, creator.Start(context.Background()))
	must(t, creator.Stop(context.Background()))
	// A second start with VerifyExisting finds everything and creates nothing.
	verifier, tr := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, true,
		func(_ *polytransit.Config, o *Options) { o.ProvisioningMode = polytransit.VerifyExisting })
	start(t, verifier)
	_, err := verifier.Publish(context.Background(), contract, map[string]string{"text": "verified"})
	must(t, err)
	until(t, "the delivery", 30*time.Second, func() bool { return g.len() == 1 })
	if !tr.IsReady() || tr.Stats().Published != 1 {
		t.Errorf("ready %v, stats %+v", tr.IsReady(), tr.Stats())
	}
}

func TestWritesAndReadsTheWireFormatOfTheDotNetAdapter(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	g := &got{}
	consumer, _ := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, nil)
	producer, _ := bus(t, "awproducer", contract, nil, true, nil)
	start(t, consumer, producer)
	snsc, sqsc := rawClients(t)
	queue, _ := QueueFor("pt-", "awapp1", contract)
	topic, _ := TopicFor("pt-", contract)

	// Publishing: a raw receive on a second queue subscribed to the topic shows what the adapter put on the wire.
	spy := "pt-spy" + queue[len("pt-"):]
	if len(spy) > 75 {
		spy = spy[:75]
	}
	tc, err := snsc.CreateTopic(context.Background(), &sns.CreateTopicInput{Name: aws.String(topic)})
	must(t, err)
	su, err := sqsc.CreateQueue(context.Background(), &sqs.CreateQueueInput{QueueName: aws.String(spy)})
	must(t, err)
	attrs, err := sqsc.GetQueueAttributes(context.Background(), &sqs.GetQueueAttributesInput{QueueUrl: su.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{"QueueArn"}})
	must(t, err)
	_, err = snsc.Subscribe(context.Background(), &sns.SubscribeInput{TopicArn: tc.TopicArn, Protocol: aws.String("sqs"), Endpoint: aws.String(attrs.Attributes["QueueArn"]), Attributes: map[string]string{"RawMessageDelivery": "true"}})
	must(t, err)
	id, err := producer.Publish(context.Background(), contract, map[string]string{"text": "wire"}, polytransit.WithCorrelationID("corr-w"))
	must(t, err)
	var wire sqstypes.Message
	until(t, "the spy queue to get the message", 30*time.Second, func() bool {
		r, err := sqsc.ReceiveMessage(context.Background(), &sqs.ReceiveMessageInput{QueueUrl: su.QueueUrl, WaitTimeSeconds: 1, MessageAttributeNames: []string{"All"}})
		if err == nil && len(r.Messages) > 0 {
			wire = r.Messages[0]
			return true
		}
		return false
	})
	var env map[string]any
	must(t, json.Unmarshal([]byte(aws.ToString(wire.Body)), &env))
	if env["messageId"] != id || env["messageType"] != contract || env["contractVersion"] != "1.0" {
		t.Errorf("envelope %v", env)
	}
	attr, ok := wire.MessageAttributes[HeadersAttribute]
	if !ok {
		t.Fatalf("no %s attribute: %+v", HeadersAttribute, wire.MessageAttributes)
	}
	var headers map[string]string
	must(t, json.Unmarshal([]byte(aws.ToString(attr.StringValue)), &headers))
	if headers["x-message-id"] != id || headers["x-correlation-id"] != "corr-w" || headers["x-message-type"] != contract {
		t.Errorf("headers %v", headers)
	}

	// Consuming: a message written the way the .NET adapter writes it (raw envelope, headers in one attribute) reaches the handler.
	id2 := "6f1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a12"
	env2, _ := json.Marshal(map[string]any{"messageId": id2, "messageType": contract, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "dotnet", "correlationId": "corr-n", "payload": map[string]string{"text": "from .NET"}})
	h2, _ := json.Marshal(map[string]string{"x-message-id": id2, "x-message-type": contract, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dotnet", "x-correlation-id": "corr-n"})
	_, err = snsc.Publish(context.Background(), &sns.PublishInput{TopicArn: tc.TopicArn, Message: aws.String(string(env2)),
		MessageAttributes: map[string]snstypes.MessageAttributeValue{HeadersAttribute: stringAttr(string(h2))}})
	must(t, err)
	until(t, "the handler to get both", 30*time.Second, func() bool { return g.len() == 2 })
	var found bool
	for _, m := range g.all() {
		if m.MessageID == id2 && m.CorrelationID == "corr-n" && m.Source == "dotnet" && string(m.Payload) == `{"text":"from .NET"}` {
			found = true
		}
	}
	if !found {
		t.Errorf("the .NET message was not read: %+v", g.all())
	}
}

func TestTheInboxRunsAHandlerOnceForADuplicateDelivery(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	g := &got{}
	consumer, tr := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false,
		func(c *polytransit.Config, _ *Options) { c.Inbox = polytransit.NewInMemoryInboxStore() })
	start(t, consumer)
	snsc, _ := rawClients(t)
	topic, _ := TopicFor("pt-", contract)
	tc, err := snsc.CreateTopic(context.Background(), &sns.CreateTopicInput{Name: aws.String(topic)})
	must(t, err)
	id := "6f1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a13"
	envelope, _ := json.Marshal(map[string]any{"messageId": id, "messageType": contract, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "dup", "payload": map[string]string{"text": "once"}})
	h, _ := json.Marshal(map[string]string{"x-message-id": id, "x-message-type": contract, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dup"})
	for range 2 { // as a publisher that retried after an unknown outcome produces
		_, err = snsc.Publish(context.Background(), &sns.PublishInput{TopicArn: tc.TopicArn, Message: aws.String(string(envelope)), MessageAttributes: map[string]snstypes.MessageAttributeValue{HeadersAttribute: stringAttr(string(h))}})
		must(t, err)
	}
	until(t, "both copies to be settled", 30*time.Second, func() bool { return tr.Stats().Settled["ack"] >= 2 })
	if g.len() != 1 {
		t.Errorf("the handler ran %d times for one message id", g.len())
	}
}

func TestADeliveryThatIsNotAnEnvelopeIsParkedAsInvalid(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	g := &got{}
	consumer, _ := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, nil)
	start(t, consumer)
	snsc, _ := rawClients(t)
	topic, _ := TopicFor("pt-", contract)
	tc, err := snsc.CreateTopic(context.Background(), &sns.CreateTopicInput{Name: aws.String(topic)})
	must(t, err)
	h, _ := json.Marshal(map[string]string{"x-message-id": "6f1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a11"})
	_, err = snsc.Publish(context.Background(), &sns.PublishInput{TopicArn: tc.TopicArn, Message: aws.String("not json at all"), MessageAttributes: map[string]snstypes.MessageAttributeValue{HeadersAttribute: stringAttr(string(h))}})
	must(t, err)
	queue, _ := QueueFor("pt-", "awapp1", contract)
	parked := takeParked(t, queue, 30*time.Second)
	if g.len() != 0 {
		t.Fatal("the handler ran for a message that is not an envelope")
	}
	if len(parked) != 1 || aws.ToString(parked[0].MessageAttributes[ParkedReasonAttribute].StringValue) != "invalid" {
		t.Fatalf("parked %+v", parked)
	}
	var ph map[string]string
	must(t, json.Unmarshal([]byte(aws.ToString(parked[0].MessageAttributes[HeadersAttribute].StringValue)), &ph))
	if ph["x-invalid-consumer"] != "awapp1" {
		t.Errorf("headers %v", ph)
	}
}

func TestAMessageWithoutPolyTransitHeadersIsParkedAsUnrecognized(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	g := &got{}
	consumer, tr := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, nil)
	start(t, consumer)
	_, sqsc := rawClients(t)
	queue, _ := QueueFor("pt-", "awapp1", contract)
	u, err := sqsc.GetQueueUrl(context.Background(), &sqs.GetQueueUrlInput{QueueName: aws.String(queue)})
	must(t, err)
	_, err = sqsc.SendMessage(context.Background(), &sqs.SendMessageInput{QueueUrl: u.QueueUrl, MessageBody: aws.String("hello")})
	must(t, err)
	parked := takeParked(t, queue, 30*time.Second)
	if len(parked) != 1 || aws.ToString(parked[0].MessageAttributes[ParkedReasonAttribute].StringValue) != "unrecognized" || g.len() != 0 {
		t.Fatalf("parked %+v handled %d", parked, g.len())
	}
	if tr.Stats().Unrecognized != 1 {
		t.Errorf("stats %+v", tr.Stats())
	}
}

func TestAMissingQueueFailsStartupNamingItAndCreatesNothing(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	consumer, _ := bus(t, "awapp1", contract, func(context.Context, *polytransit.Message) error { return nil }, false,
		func(_ *polytransit.Config, o *Options) { o.ProvisioningMode = polytransit.VerifyExisting })
	err := consumer.Start(context.Background())
	var missing *polytransit.ResourceMissingError
	queue, _ := QueueFor("pt-", "awapp1", contract)
	if !errors.As(err, &missing) || !strings.Contains(err.Error(), queue) {
		t.Fatalf("startup error %v", err)
	}
	_, sqsc := rawClients(t)
	if _, err := sqsc.GetQueueUrl(context.Background(), &sqs.GetQueueUrlInput{QueueName: aws.String(queue)}); err == nil {
		t.Error("VerifyExisting created the queue")
	}
}

func TestAQueueWithoutASubscriptionFailsStartupNamingIt(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	snsc, sqsc := rawClients(t)
	topic, _ := TopicFor("pt-", contract)
	queue, _ := QueueFor("pt-", "awapp1", contract)
	_, err := snsc.CreateTopic(context.Background(), &sns.CreateTopicInput{Name: aws.String(topic)})
	must(t, err)
	for _, q := range []string{queue, ParkingQueueFor(queue)} {
		_, err = sqsc.CreateQueue(context.Background(), &sqs.CreateQueueInput{QueueName: aws.String(q)})
		must(t, err)
	}
	consumer, _ := bus(t, "awapp1", contract, func(context.Context, *polytransit.Message) error { return nil }, false,
		func(_ *polytransit.Config, o *Options) { o.ProvisioningMode = polytransit.VerifyExisting })
	err = consumer.Start(context.Background())
	var missing *polytransit.ResourceMissingError
	if !errors.As(err, &missing) || !strings.Contains(err.Error(), "not subscribed") {
		t.Fatalf("startup error %v", err)
	}
}

func TestAMissingTopicIsNotSentAndNeverCreated(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	producer, _ := bus(t, "awproducer", contract, nil, true, func(_ *polytransit.Config, o *Options) {
		o.ProvisioningMode = polytransit.VerifyExisting
		o.SkipTopicCheck = true // startup passes; the first publish finds the topic missing
	})
	start(t, producer)
	_, err := producer.Publish(context.Background(), contract, map[string]string{"text": "x"})
	var missing *polytransit.ResourceMissingError
	if o, ok := polytransit.ClassifyPublishOutcome(err); !ok || o != polytransit.OutcomeNotSent || !errors.As(err, &missing) {
		t.Fatalf("publish error %v", err)
	}
	snsc, _ := rawClients(t)
	topic, _ := TopicFor("pt-", contract)
	list, err := snsc.ListTopics(context.Background(), &sns.ListTopicsInput{})
	must(t, err)
	for _, tp := range list.Topics {
		if strings.HasSuffix(aws.ToString(tp.TopicArn), ":"+topic) {
			t.Error("a publisher created the topic")
		}
	}
	// With the check on, startup itself fails naming the topic.
	checked, _ := bus(t, "awproducer", contract, nil, true, func(_ *polytransit.Config, o *Options) { o.ProvisioningMode = polytransit.VerifyExisting })
	if err := checked.Start(context.Background()); !errors.As(err, &missing) || !strings.Contains(err.Error(), topic) {
		t.Errorf("startup error %v", err)
	}
}

func TestAFailingHandlerIsRetriedWithTheAttemptCountedThenSucceeds(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	var mu sync.Mutex
	var counts, ids []string
	consumer, tr := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error {
		mu.Lock()
		defer mu.Unlock()
		counts = append(counts, msg.Headers["x-retry-count"])
		ids = append(ids, msg.MessageID)
		if len(counts) < 3 {
			return errors.New("boom")
		}
		return nil
	}, false, nil)
	producer, _ := bus(t, "awproducer", contract, nil, true, nil)
	start(t, consumer, producer)
	id, err := producer.Publish(context.Background(), contract, map[string]string{"text": "retry me"})
	must(t, err)
	until(t, "three attempts", 60*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(counts) >= 3 })
	until(t, "the success to be settled", 10*time.Second, func() bool { return tr.Stats().Settled["ack"] >= 1 })
	mu.Lock()
	defer mu.Unlock()
	if j := strings.Join(counts, ","); j != ",1,2" && j != "0,1,2" {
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

func TestAMessageThatKeepsFailingIsParkedWithTheFaultReasonForThatApplicationOnly(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	var runs atomic.Int32
	failing, _ := bus(t, "awapp1", contract, func(context.Context, *polytransit.Message) error { runs.Add(1); return errors.New("always") }, false, nil)
	other := &got{}
	healthy, _ := bus(t, "awapp2", contract, func(_ context.Context, msg *polytransit.Message) error { other.add(msg); return nil }, false, nil)
	producer, _ := bus(t, "awproducer", contract, nil, true, nil)
	start(t, failing, healthy, producer)
	_, err := producer.Publish(context.Background(), contract, map[string]string{"text": "doomed"})
	must(t, err)
	queue, _ := QueueFor("pt-", "awapp1", contract)
	parked := takeParked(t, queue, 60*time.Second)
	if len(parked) != 1 || aws.ToString(parked[0].MessageAttributes[ParkedReasonAttribute].StringValue) != "fault" {
		t.Fatalf("parked %+v", parked)
	}
	if d := aws.ToString(parked[0].MessageAttributes[ParkedDetailAttribute].StringValue); d == "" {
		t.Error("no detail")
	}
	if runs.Load() != 3 || other.len() != 1 {
		t.Errorf("runs %d, other %d", runs.Load(), other.len())
	}
}

func TestAGracefulStopLetsARunningHandlerFinishAndSettle(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	started := make(chan struct{})
	var runs atomic.Int32
	consumer, tr := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error {
		if runs.Add(1) == 1 {
			close(started)
			time.Sleep(2 * time.Second)
		}
		return nil
	}, false, nil)
	producer, _ := bus(t, "awproducer", contract, nil, true, nil)
	start(t, consumer, producer)
	_, err := producer.Publish(context.Background(), contract, map[string]string{"text": "slow"})
	must(t, err)
	<-started
	must(t, consumer.Stop(context.Background()))
	if tr.Stats().Settled["ack"] != 1 {
		t.Errorf("the finished handler was not settled: %+v", tr.Stats())
	}
	time.Sleep(2 * time.Second)
	if runs.Load() != 1 {
		t.Errorf("the handler ran %d times: the message was delivered again", runs.Load())
	}
}

func TestAStopThatInterruptsAHandlerGivesTheMessageBack(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	release := make(chan struct{})
	var runs atomic.Int32
	slow, _ := bus(t, "awapp1", contract, func(ctx context.Context, msg *polytransit.Message) error {
		runs.Add(1)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return errors.New("interrupted")
	}, false, func(c *polytransit.Config, _ *Options) { c.ShutdownTimeout = time.Second })
	producer, _ := bus(t, "awproducer", contract, nil, true, nil)
	start(t, slow, producer)
	_, err := producer.Publish(context.Background(), contract, map[string]string{"text": "stuck"})
	must(t, err)
	until(t, "the handler to start", 30*time.Second, func() bool { return runs.Load() == 1 })
	must(t, slow.Stop(context.Background()))
	close(release)
	rescued := &got{}
	worker, _ := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error { rescued.add(msg); return nil }, false, nil)
	start(t, worker)
	until(t, "another worker to get the message", 60*time.Second, func() bool { return rescued.len() == 1 })
}

func TestARunningHandlerKeepsItsMessageBeyondTheVisibilityTimeout(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	var runs atomic.Int32
	consumer, tr := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error {
		runs.Add(1)
		time.Sleep(4 * time.Second) // longer than the 2 second visibility timeout
		return nil
	}, false, func(_ *polytransit.Config, o *Options) { o.VisibilityTimeout = 2 * time.Second })
	producer, _ := bus(t, "awproducer", contract, nil, true, nil)
	start(t, consumer, producer)
	_, err := producer.Publish(context.Background(), contract, map[string]string{"text": "long"})
	must(t, err)
	until(t, "the handler to finish", 30*time.Second, func() bool { return tr.Stats().Settled["ack"] == 1 })
	time.Sleep(3 * time.Second)
	if runs.Load() != 1 || tr.Stats().VisibilityExtended == 0 {
		t.Errorf("runs %d, stats %+v", runs.Load(), tr.Stats())
	}
}

// The real-account tests share one rig. Every name carries the "ptsmoke-" prefix (the IAM policy and the workflow's sweep cover only ptsmoke-*), and the cleanup,
// registered before anything starts, deletes every topic, queue, parking queue and command queue by name even when the test fails.
const realPrefix = "ptsmoke-"

type realRig struct {
	t      *testing.T
	queues []string
	topics []string
}

func newRealRig(t *testing.T) *realRig {
	t.Helper()
	if !realAWS {
		t.Skip("POLYTRANSIT_AWS_REAL is not 1 (a disposable AWS account, docs/live-cloud.md)")
	}
	r := &realRig{t: t}
	t.Cleanup(r.sweep)
	return r
}

// bus builds an application on the default AWS credential chain, and records which resources it can create so the cleanup deletes them.
func (r *realRig) bus(app, contract string, handler polytransit.Handler, publish, handles, send bool, maxAttempts int) *polytransit.Messaging {
	r.t.Helper()
	return r.busWith(app, contract, handler, publish, handles, send, maxAttempts, nil)
}

// busWith is bus with a hook to adjust the messaging configuration (an inbox, for example).
func (r *realRig) busWith(app, contract string, handler polytransit.Handler, publish, handles, send bool, maxAttempts int, tune func(*polytransit.Config)) *polytransit.Messaging {
	r.t.Helper()
	tr, err := New(app, Options{Region: os.Getenv("AWS_REGION"), NamePrefix: realPrefix, ProvisioningMode: polytransit.CreateIfMissing})
	must(r.t, err)
	cfg := polytransit.Config{ApplicationName: app, Transport: tr, MaxConsumerAttempts: maxAttempts, Retry: &polytransit.RetryConfig{BackoffFactor: 1}}
	if tune != nil {
		tune(&cfg)
	}
	m, err := polytransit.New(cfg)
	must(r.t, err)
	topic, err := TopicFor(realPrefix, contract)
	must(r.t, err)
	r.topics = append(r.topics, topic)
	var queue string
	if handler != nil && !handles {
		must(r.t, m.Consumes(contract+":1.0", handler, polytransit.Unvalidated()))
		queue, err = QueueFor(realPrefix, app, contract)
	}
	if handler != nil && handles {
		must(r.t, m.Handles(contract+":1.0", handler, polytransit.Unvalidated()))
		queue, err = CommandQueueFor(realPrefix, app, contract)
	}
	must(r.t, err)
	if queue != "" {
		r.queues = append(r.queues, queue, ParkingQueueFor(queue))
	}
	if publish {
		must(r.t, m.Publishes(contract+":1.0", polytransit.Unvalidated()))
	}
	if send {
		must(r.t, m.Sends(contract+":1.0", polytransit.Unvalidated()))
	}
	return m
}

func (r *realRig) clients() (*sns.Client, *sqs.Client) {
	cfg, err := config.LoadDefaultConfig(context.Background(), config.WithRegion(os.Getenv("AWS_REGION")))
	must(r.t, err)
	return sns.NewFromConfig(cfg), sqs.NewFromConfig(cfg)
}

// sweep deletes what the test may have created; not-found is fine, anything else is logged (the workflow's sweep is the backstop).
func (r *realRig) sweep() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	snsc, sqsc := r.clients()
	for _, q := range r.queues {
		u, err := sqsc.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(q)})
		if err != nil {
			continue // never created
		}
		if _, err := sqsc.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: u.QueueUrl}); err != nil {
			r.t.Logf("cleanup: deleting queue %s: %v", q, err)
		}
	}
	for _, name := range r.topics {
		// CreateTopic is idempotent and returns the ARN of an existing topic; deleting it also removes its subscriptions.
		c, err := snsc.CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String(name)})
		if err != nil {
			r.t.Logf("cleanup: resolving topic %s: %v", name, err)
			continue
		}
		if _, err := snsc.DeleteTopic(ctx, &sns.DeleteTopicInput{TopicArn: c.TopicArn}); err != nil {
			r.t.Logf("cleanup: deleting topic %s: %v", name, err)
		}
	}
}

// parked waits for one message on the parking queue of queue.
func (r *realRig) parked(queue string, wait time.Duration) []sqstypes.Message {
	_, sqsc := r.clients()
	u, err := sqsc.GetQueueUrl(context.Background(), &sqs.GetQueueUrlInput{QueueName: aws.String(ParkingQueueFor(queue))})
	must(r.t, err)
	var out []sqstypes.Message
	for deadline := time.Now().Add(wait); time.Now().Before(deadline) && len(out) < 1; {
		res, err := sqsc.ReceiveMessage(context.Background(), &sqs.ReceiveMessageInput{QueueUrl: u.QueueUrl, MaxNumberOfMessages: 10, WaitTimeSeconds: 2, MessageAttributeNames: []string{"All"}})
		must(r.t, err)
		out = append(out, res.Messages...)
	}
	return out
}

// Create-if-missing creates the topic, the queue and the subscription, and an event published by one application reaches another.
func TestRealAWSCreateIfMissingRoundTrip(t *testing.T) {
	r := newRealRig(t)
	contract := contractName()
	g := &got{}
	consumer := r.bus("awreal1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, false, false, 0)
	producer := r.bus("awrealp", contract, nil, true, false, false, 0)
	start(t, consumer, producer)
	id, err := producer.Publish(context.Background(), contract, map[string]string{"text": fmt.Sprint("real ", time.Now().UTC().Format(time.RFC3339))})
	must(t, err)
	until(t, "the delivery", 90*time.Second, func() bool { return g.len() == 1 })
	if g.all()[0].MessageID != id {
		t.Errorf("delivered id %q, published %q", g.all()[0].MessageID, id)
	}
}

// A command to an endpoint that has not started is EndpointNotFound and creates nothing; once the endpoint starts the same send succeeds.
func TestRealAWSCommandToAnEndpointBeforeAndAfterItStarts(t *testing.T) {
	r := newRealRig(t)
	contract := contractName()
	cmd := &got{}
	sender := r.bus("awrealsnd", contract, nil, false, false, true, 0)
	receiver := r.bus("awrealrcv", contract, func(_ context.Context, msg *polytransit.Message) error { cmd.add(msg); return nil }, false, true, false, 0)
	start(t, sender)
	_, err := sender.Send(context.Background(), contract, "awrealrcv", map[string]string{"text": "too early"})
	var enf *polytransit.EndpointNotFoundError
	if !errors.As(err, &enf) || !errors.Is(err, polytransit.ErrEndpointNotFound) || enf.Endpoint != "awrealrcv" {
		t.Fatalf("send before the endpoint started: %v", err)
	}
	queue, _ := CommandQueueFor(realPrefix, "awrealrcv", contract)
	_, sqsc := r.clients()
	if _, err := sqsc.GetQueueUrl(context.Background(), &sqs.GetQueueUrlInput{QueueName: aws.String(queue)}); err == nil {
		t.Fatal("a sender created the command queue")
	}
	start(t, receiver)
	t0 := time.Now()
	var id string
	for { // a just-created SQS queue is not visible to every request at once
		id, err = sender.Send(context.Background(), contract, "awrealrcv", map[string]string{"text": "real command"})
		if err == nil || !errors.Is(err, polytransit.ErrEndpointNotFound) || time.Since(t0) > 60*time.Second {
			break
		}
		time.Sleep(time.Second)
	}
	must(t, err)
	t.Logf("command accepted %.1fs after the receiver started", time.Since(t0).Seconds())
	until(t, "the command", 90*time.Second, func() bool { return cmd.len() >= 1 })
	if cmd.all()[0].MessageID != id {
		t.Errorf("delivered id %q, sent %q", cmd.all()[0].MessageID, id)
	}
}

// A command handler that always fails ends in the command queue's parking queue with the fault reason and the original message id.
func TestRealAWSAFailingCommandIsParkedWithItsMessageID(t *testing.T) {
	r := newRealRig(t)
	contract := contractName()
	sender := r.bus("awrealsnd", contract, nil, false, false, true, 0)
	receiver := r.bus("awrealrcv", contract, func(context.Context, *polytransit.Message) error { return errors.New("always") }, false, true, false, 1)
	start(t, receiver, sender)
	id, err := sender.Send(context.Background(), contract, "awrealrcv", map[string]string{"text": "poison"})
	must(t, err)
	queue, _ := CommandQueueFor(realPrefix, "awrealrcv", contract)
	parked := r.parked(queue, 90*time.Second)
	if len(parked) != 1 || aws.ToString(parked[0].MessageAttributes[ParkedReasonAttribute].StringValue) != "fault" {
		t.Fatalf("parked %+v", parked)
	}
	var h map[string]string
	must(t, json.Unmarshal([]byte(aws.ToString(parked[0].MessageAttributes[HeadersAttribute].StringValue)), &h))
	if h["x-message-id"] != id {
		t.Errorf("parked id %q, sent %q", h["x-message-id"], id)
	}
}
