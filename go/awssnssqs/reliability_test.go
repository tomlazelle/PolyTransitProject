// PT-948: fault and recovery over AWS SNS/SQS (docs/aws-sns-sqs-go.md#reliability-how-settlement-maps-to-sqs).
// Against LocalStack 4.4 (see transport_test.go): every disposition mapped to its SQS operation, retry and defer identity, visibility extension and expiry, SQS's own redrive,
// replay identity, the transport's counters, a paused LocalStack, and the transactional outbox dispatching through the adapter (the outbox tests also need PostgreSQL,
// POLYTRANSIT_POSTGRES_URL; the paused tests also need POLYTRANSIT_AWS_PAUSE_CMD / POLYTRANSIT_AWS_UNPAUSE_CMD, for example `docker pause localstack`, and must run from a
// test binary on the host: `go test -c` then run it, because the pause command cannot run inside a container).
package awssnssqs

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

var (
	postgresURL = os.Getenv("POLYTRANSIT_POSTGRES_URL")
	pauseCmd    = os.Getenv("POLYTRANSIT_AWS_PAUSE_CMD")
	unpauseCmd  = os.Getenv("POLYTRANSIT_AWS_UNPAUSE_CMD")
)

func needPostgres(t *testing.T) {
	t.Helper()
	needLocalStack(t)
	if postgresURL == "" {
		t.Skip("POLYTRANSIT_POSTGRES_URL is not set")
	}
}

func needPause(t *testing.T) {
	t.Helper()
	needLocalStack(t)
	if pauseCmd == "" || unpauseCmd == "" {
		t.Skip("POLYTRANSIT_AWS_PAUSE_CMD / POLYTRANSIT_AWS_UNPAUSE_CMD are not set")
	}
}

func shell(t *testing.T, command string) {
	t.Helper()
	if out, err := exec.Command("sh", "-c", command).CombinedOutput(); err != nil {
		t.Fatalf("%s: %v: %s", command, err, out)
	}
}

// script is a transport-level handler: decide(message, n) returns what the pipeline would, so each disposition is driven directly.
type script struct {
	mu     sync.Mutex
	seen   []polytransit.InboundMessage
	decide func(m polytransit.InboundMessage, n int) polytransit.InboundResult
}

func (s *script) Handle(_ context.Context, m polytransit.InboundMessage) polytransit.InboundResult {
	s.mu.Lock()
	s.seen = append(s.seen, m)
	n := len(s.seen)
	s.mu.Unlock()
	return s.decide(m, n)
}

func (s *script) count() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.seen) }
func (s *script) all() []polytransit.InboundMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]polytransit.InboundMessage(nil), s.seen...)
}

func ack() polytransit.InboundResult {
	return polytransit.InboundResult{Disposition: polytransit.DispositionAck}
}

// message is a prepared event the way every SDK writes one.
func message(contract, text string) polytransit.OutboundMessage {
	id := uuid.NewString()
	envelope, _ := json.Marshal(map[string]any{"messageId": id, "messageType": contract, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "awproducer", "payload": map[string]string{"text": text}})
	return polytransit.OutboundMessage{
		Contract: polytransit.ContractIdentity{Name: contract, Version: "1.0"}, Body: envelope,
		Headers: map[string]string{"x-message-id": id, "x-message-type": contract, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "awproducer"},
	}
}

func textOf(m polytransit.InboundMessage) string {
	var e struct{ Payload struct{ Text string } }
	_ = json.Unmarshal(m.Body, &e)
	return e.Payload.Text
}

// transports starts a consuming transport for app on contract with handler, and a producer. The visibility timeout is 5 seconds.
func transports(t *testing.T, contract, app string, handler polytransit.InboundHandler, tune func(*Options)) (consumer, producer *Transport, stop func()) {
	t.Helper()
	co := localOptions()
	co.VisibilityTimeout = 5 * time.Second
	if tune != nil {
		tune(&co)
	}
	consumer, err := New(app, co)
	must(t, err)
	po := localOptions()
	po.MaxRetries = -1
	producer, err = New("awproducer", po)
	must(t, err)
	id := polytransit.ContractIdentity{Name: contract, Version: "1.0"}
	producer.DeclarePublisher(id)
	retry, err := polytransit.NewRetrySchedule(5, 0, 0, 1, false)
	must(t, err)
	consumer.Consume([]polytransit.ConsumerEndpoint{{Contract: id, Handler: handler}}, polytransit.ConsumeSettings{Retry: retry, ShutdownTimeout: 5 * time.Second})
	ctx := context.Background()
	must(t, consumer.Start(ctx))
	must(t, producer.Start(ctx))
	var once sync.Once
	stop = func() { once.Do(func() { _ = producer.Stop(ctx); _ = consumer.Stop(ctx) }) }
	t.Cleanup(stop)
	return consumer, producer, stop
}

func attr(m sqstypes.Message, name string) string {
	return aws.ToString(m.MessageAttributes[name].StringValue)
}

func parkedHeaders(t *testing.T, m sqstypes.Message) map[string]string {
	t.Helper()
	var h map[string]string
	must(t, json.Unmarshal([]byte(attr(m, HeadersAttribute)), &h))
	return h
}

// ---- the dispositions -------------------------------------------------------------------------------------------------------

func TestEveryDispositionMapsToItsSQSOperationWithNoSilentLoss(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	handler := &script{decide: func(m polytransit.InboundMessage, _ int) polytransit.InboundResult {
		count := polytransit.RetryCount(m.Headers)
		switch textOf(m) {
		case "ack":
			return ack()
		case "retry-once":
			if count == 0 {
				return polytransit.InboundResult{Disposition: polytransit.DispositionRetry, Reason: "try again"}
			}
			return ack()
		case "defer-once":
			if m.Headers["x-retry-reason"] == "" {
				return polytransit.InboundResult{Disposition: polytransit.DispositionDefer, Reason: "busy"}
			}
			return ack()
		case "fault":
			return polytransit.InboundResult{Disposition: polytransit.DispositionFault, Reason: "gave up"}
		case "invalid":
			return polytransit.InboundResult{Disposition: polytransit.DispositionInvalid, Reason: "bad shape", Errors: []polytransit.ValidationError{{Path: "$.text", Message: "must be shorter"}}}
		}
		return polytransit.InboundResult{Disposition: polytransit.DispositionDiscard, Reason: "drop it"}
	}}
	consumer, producer, stop := transports(t, contract, "awapp1", handler, nil)
	sent := map[string]polytransit.OutboundMessage{}
	for _, kind := range []string{"ack", "retry-once", "defer-once", "fault", "invalid", "discard"} {
		sent[kind] = message(contract, kind)
		must(t, producer.Publish(context.Background(), sent[kind]))
	}
	until(t, "8 deliveries", 60*time.Second, func() bool { return handler.count() >= 8 }) // 6 first deliveries + the retry copy + the defer copy
	time.Sleep(3 * time.Second)                                                           // nothing else arrives: no redelivery of settled messages
	settled := consumer.Stats().Settled
	stop()

	byID := map[string][]polytransit.InboundMessage{}
	for _, m := range handler.all() {
		byID[m.Headers["x-message-id"]] = append(byID[m.Headers["x-message-id"]], m)
	}
	of := func(kind string) []polytransit.InboundMessage { return byID[sent[kind].MessageID()] }
	for _, kind := range []string{"ack", "fault", "invalid", "discard"} {
		if len(of(kind)) != 1 {
			t.Errorf("%s was delivered %d times: settled messages must not come back", kind, len(of(kind)))
		}
	}
	retry := of("retry-once")
	if len(retry) != 2 || polytransit.RetryCount(retry[0].Headers) != 0 || polytransit.RetryCount(retry[1].Headers) != 1 { // the attempt is counted; the canonical id is stable
		t.Fatalf("retry-once: %+v", retry)
	}
	if retry[1].Headers["x-retry-reason"] != "try again" || !strings.HasSuffix(retry[1].Headers["x-retry-timestamp"], "Z") {
		t.Errorf("retry headers %v", retry[1].Headers)
	}
	deferred := of("defer-once")
	if len(deferred) != 2 || polytransit.RetryCount(deferred[1].Headers) != 0 || deferred[1].Headers["x-retry-reason"] != "busy" { // a deferral spends no attempt
		t.Errorf("defer-once: %+v", deferred)
	}
	want := map[string]int64{"ack": 3, "retry": 1, "defer": 1, "fault": 1, "invalid": 1, "discard": 1}
	for k, v := range want {
		if settled[k] != v {
			t.Errorf("settled[%s] = %d, want %d (all: %v)", k, settled[k], v, settled)
		}
	}

	queue, _ := QueueFor("pt-", "awapp1", contract)
	parked := takeParkedN(t, queue, 2, 15*time.Second)
	reasons := []string{}
	for _, m := range parked {
		reason := attr(m, ParkedReasonAttribute)
		reasons = append(reasons, reason)
		h := parkedHeaders(t, m)
		kind := "fault"
		parts := []string{"gave up"}
		if reason == "invalid" {
			kind, parts = "invalid", []string{"bad shape"}
			if h["x-invalid-consumer"] != "awapp1" || !strings.Contains(h["x-invalid-errors"], "must be shorter") || h["x-invalid-timestamp"] == "" {
				t.Errorf("invalid headers %v", h)
			}
		} else if h["x-error-consumer"] != "awapp1" || h["x-error-timestamp"] == "" {
			t.Errorf("fault headers %v", h)
		}
		if h["x-message-id"] != sent[kind].MessageID() { // identity survives parking
			t.Errorf("%s: parked under %v", kind, h["x-message-id"])
		}
		for _, p := range parts {
			if !strings.Contains(attr(m, ParkedDetailAttribute), p) {
				t.Errorf("%s detail %q lacks %q", kind, attr(m, ParkedDetailAttribute), p)
			}
		}
	}
	sort.Strings(reasons)
	if strings.Join(reasons, ",") != "fault,invalid" { // Discard is dropped, not parked
		t.Errorf("parked %v", reasons)
	}
}

// ---- visibility -------------------------------------------------------------------------------------------------------------

func TestALongHandlersVisibilityIsExtendedSoItIsNotRedelivered(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	handler := &script{decide: func(polytransit.InboundMessage, int) polytransit.InboundResult {
		time.Sleep(13 * time.Second) // 2.6 times the 5 second visibility timeout
		return ack()
	}}
	consumer, producer, stop := transports(t, contract, "awapp1", handler, func(o *Options) { o.MaxConcurrentCalls = 2 })
	must(t, producer.Publish(context.Background(), message(contract, "slow")))
	until(t, "the ack", 40*time.Second, func() bool { return consumer.Stats().Settled["ack"] == 1 })
	time.Sleep(2 * time.Second)
	stop()
	s := consumer.Stats()
	if handler.count() != 1 || s.VisibilityExtended < 2 || s.Abandoned != 0 {
		t.Errorf("deliveries %d, stats %+v", handler.count(), s)
	}
}

func TestAHandlerThatOutlivesItsVisibilityIsRedeliveredUnderTheSameID(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	handler := &script{decide: func(_ polytransit.InboundMessage, n int) polytransit.InboundResult {
		if n == 1 {
			time.Sleep(9 * time.Second)
		}
		return ack()
	}}
	_, producer, stop := transports(t, contract, "awapp1", handler, func(o *Options) { o.MaxConcurrentCalls = 2; o.MaxVisibilityExtension = -1 }) // extension off
	sent := message(contract, "slow")
	must(t, producer.Publish(context.Background(), sent))
	until(t, "a redelivery", 40*time.Second, func() bool { return handler.count() >= 2 })
	stop()
	for _, m := range handler.all() {
		if m.Headers["x-message-id"] != sent.MessageID() { // the same id arrives again: handlers tolerate duplicates (the inbox suppresses them)
			t.Errorf("redelivered under %s", m.Headers["x-message-id"])
		}
	}
}

func TestAMessageThatCannotBeSettledIsParkedAtTheRedriveLimitNotLost(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	// A disposition the transport cannot settle: the delivery is abandoned, not settled, so only SQS's own receive counting ends it.
	handler := &script{decide: func(polytransit.InboundMessage, int) polytransit.InboundResult {
		return polytransit.InboundResult{Disposition: "broken"}
	}}
	consumer, producer, stop := transports(t, contract, "awapp1", handler, func(o *Options) { o.MaxReceiveCount = 3 })
	sent := message(contract, "poison")
	must(t, producer.Publish(context.Background(), sent))
	until(t, "3 abandons", 60*time.Second, func() bool { return consumer.Stats().Abandoned >= 3 }) // a released message is redelivered at once and the poller pauses a second; after three receives SQS redrives it
	time.Sleep(3 * time.Second)
	stop()
	s := consumer.Stats()
	if handler.count() != 3 || s.Abandoned != 3 || len(s.Settled) != 0 {
		t.Errorf("deliveries %d, stats %+v", handler.count(), s)
	}
	queue, _ := QueueFor("pt-", "awapp1", contract)
	parked := takeParked(t, queue, 15*time.Second)
	if len(parked) != 1 || parkedHeaders(t, parked[0])["x-message-id"] != sent.MessageID() { // identity survives the redrive; SQS adds no reason attribute
		t.Fatalf("parked %+v", parked)
	}
	if attr(parked[0], ParkedReasonAttribute) != "" {
		t.Errorf("a redriven message carries a reason: %q", attr(parked[0], ParkedReasonAttribute))
	}
}

// ---- counters ---------------------------------------------------------------------------------------------------------------

func TestCountsPublishesAndTheirFailures(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	producer, ptr := bus(t, "awproducer", contract, nil, true, nil)
	missingName := contractName()
	missing, mtr := bus(t, "awproducer2", missingName, nil, true, func(_ *polytransit.Config, o *Options) {
		o.ProvisioningMode = polytransit.VerifyExisting
		o.SkipTopicCheck = true
	})
	start(t, producer, missing)
	_, err := producer.Publish(context.Background(), contract, map[string]string{"text": "x"})
	must(t, err)
	_, err = producer.Publish(context.Background(), contract, map[string]string{"text": "y"})
	must(t, err)
	if _, err := missing.Publish(context.Background(), missingName, map[string]string{"text": "x"}); err == nil {
		t.Fatal("a publish to a missing topic succeeded")
	}
	if s := mtr.Stats(); s.Published != 0 || len(s.PublishFailed) != 1 || s.PublishFailed["not-sent"] != 1 {
		t.Errorf("missing: %+v", s)
	}
	if s := ptr.Stats(); s.Published != 2 || len(s.PublishFailed) != 0 {
		t.Errorf("producer: %+v", s)
	}
}

// ---- replay ------------------------------------------------------------------------------------------------------------------

func TestReplayingAParkedMessageKeepsIdentityAndGivesItAFullSetOfAttempts(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	var healthy atomic.Bool // false while the handler is "buggy"
	var mu sync.Mutex
	var handled, ids []string
	consumer, ctr := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error {
		if !healthy.Load() {
			return errors.New("bug")
		}
		mu.Lock()
		defer mu.Unlock()
		handled = append(handled, msg.Headers["x-retry-count"]+"/"+msg.Headers["x-replay-count"])
		ids = append(ids, msg.MessageID)
		return nil
	}, false, func(c *polytransit.Config, _ *Options) { c.MaxConsumerAttempts = 2 })
	_ = consumer
	other, otr := bus(t, "awapp2", contract, func(context.Context, *polytransit.Message) error { return nil }, false, nil)
	producer, _ := bus(t, "awproducer", contract, nil, true, nil)
	start(t, consumer, other, producer)
	originalID, err := producer.Publish(context.Background(), contract, map[string]string{"text": "replay me"})
	must(t, err)
	until(t, "the fault", 30*time.Second, func() bool { return ctr.Stats().Settled["fault"] == 1 })
	healthy.Store(true)

	// The documented recipe (docs/aws-sns-sqs-go.md): the parked body and x-message-id, no retry or failure state, back onto the failing application's own queue.
	queue, _ := QueueFor("pt-", "awapp1", contract)
	parked := takeParked(t, queue, 15*time.Second)
	if len(parked) != 1 {
		t.Fatalf("parked %+v", parked)
	}
	keep := map[string]string{}
	for k, v := range parkedHeaders(t, parked[0]) {
		if !strings.HasPrefix(k, "x-retry-") && !strings.HasPrefix(k, "x-error-") && !strings.HasPrefix(k, "x-invalid-") {
			keep[k] = v
		}
	}
	keep["x-replay-count"] = "1"
	h, _ := json.Marshal(keep)
	_, sqsc := rawClients(t)
	u, err := sqsc.GetQueueUrl(context.Background(), &sqs.GetQueueUrlInput{QueueName: aws.String(queue)})
	must(t, err)
	_, err = sqsc.SendMessage(context.Background(), &sqs.SendMessageInput{QueueUrl: u.QueueUrl, MessageBody: parked[0].Body,
		MessageAttributes: map[string]sqstypes.MessageAttributeValue{HeadersAttribute: sqsStringAttr(string(h))}})
	must(t, err)
	until(t, "the replayed message", 30*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(handled) == 1 })
	time.Sleep(2 * time.Second)
	mu.Lock()
	defer mu.Unlock()
	if len(handled) != 1 || (handled[0] != "/1" && handled[0] != "0/1") || ids[0] != originalID { // the canonical id, a full set of attempts (retry count 0), the audit count
		t.Errorf("handled %v ids %v, want one delivery of %s with attempts reset and replay count 1", handled, ids, originalID)
	}
	if s := otr.Stats(); s.Settled["ack"] != 1 { // the replay went to the failing application's queue only
		t.Errorf("the other application settled %v", s.Settled)
	}
}

// ---- a paused LocalStack ----------------------------------------------------------------------------------------------------

func TestAPausedAWSMakesAPublishUnknownAndTheTransportRecovers(t *testing.T) {
	needPause(t)
	contract := contractName()
	g := &got{}
	consumer, _ := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, nil)
	producer, ptr := bus(t, "awproducer", contract, nil, true, func(_ *polytransit.Config, o *Options) { o.OperationTimeout = 3 * time.Second; o.MaxRetries = -1 })
	start(t, consumer, producer)
	_, err := producer.Publish(context.Background(), contract, map[string]string{"text": "warm-up"})
	must(t, err)
	until(t, "the warm-up", 30*time.Second, func() bool { return g.len() == 1 })
	shell(t, pauseCmd)
	t.Cleanup(func() { _ = exec.Command("sh", "-c", unpauseCmd).Run() }) // never leave LocalStack paused if the test dies
	_, perr := producer.Publish(context.Background(), contract, map[string]string{"text": "paused"})
	ready := ptr.IsReady() // before unpausing: the not-ready window is ten seconds
	shell(t, unpauseCmd)
	if !errors.Is(perr, polytransit.ErrPublishOutcomeUnknown) {
		t.Fatalf("a publish to a paused AWS: %v", perr)
	}
	if ready {
		t.Error("ready right after a send AWS never answered")
	}
	if ptr.Stats().PublishFailed["unknown"] != 1 {
		t.Errorf("stats %+v", ptr.Stats())
	}
	deadline := time.Now().Add(90 * time.Second) // the SDK reconnects; the same publish then succeeds
	for {
		if _, err := producer.Publish(context.Background(), contract, map[string]string{"text": "after"}); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the transport never recovered")
		}
		time.Sleep(time.Second)
	}
	until(t, "the delivery after recovery", 60*time.Second, func() bool { // the consumer's poller recovered too
		for _, m := range g.all() {
			if string(m.Payload) == `{"text":"after"}` {
				return true
			}
		}
		return false
	})
}

// ---- the PostgreSQL outbox dispatching through the adapter -------------------------------------------------------------------

type outboxRig struct {
	db         *sql.DB
	store      *polytransit.PostgresOutboxStore
	dispatcher *polytransit.OutboxDispatcher
	transport  *Transport
	id         string
	scope      string
}

// newOutboxRig enqueues one prepared event in its own scope and builds a dispatcher over a started AWS transport.
func newOutboxRig(t *testing.T, contract string, tune func(*Options)) *outboxRig {
	t.Helper()
	o := localOptions()
	o.OperationTimeout = 5 * time.Second
	o.MaxRetries = -1
	if tune != nil {
		tune(&o)
	}
	return newOutboxRigWith(t, contract, o)
}

// newOutboxRigWith is newOutboxRig over the given transport options (the real-account tests pass their own).
func newOutboxRigWith(t *testing.T, contract string, o Options) *outboxRig {
	t.Helper()
	db, err := sql.Open("pgx", postgresURL)
	must(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	setup, err := polytransit.NewPostgresOutboxStore("setup", db)
	must(t, err)
	must(t, setup.CreateSchema(ctx))
	scope := "aw-" + uuid.NewString()[:10]
	store, err := polytransit.NewPostgresOutboxStore(scope, db)
	must(t, err)
	t.Cleanup(func() { _, _ = db.Exec("DELETE FROM polytransit_outbox WHERE owner = $1", scope) }) // leave the shared table as found
	tr, err := New("awoutbox", o)
	must(t, err)
	must(t, tr.Start(ctx))
	t.Cleanup(func() { _ = tr.Stop(ctx) })
	m, err := polytransit.New(polytransit.Config{ApplicationName: "awoutbox", Transport: polytransit.NewInMemoryTransport("awoutbox")})
	must(t, err)
	writer, err := polytransit.NewOutboxWriter(scope, m)
	must(t, err)
	msg := message(contract, "from the outbox")
	tx, err := db.BeginTx(ctx, nil)
	must(t, err)
	_, err = writer.Enqueue(ctx, polytransit.SQLTx(tx), msg) // a message prepared and validated by the caller: the writer's own checks are the core's
	must(t, err)
	must(t, tx.Commit())
	t.Cleanup(func() { _, _ = db.Exec("DELETE FROM polytransit_outbox WHERE owner = $1", scope) })
	d, err := polytransit.NewOutboxDispatcher(store, tr, polytransit.OutboxOptions{RetryInitialDelay: -1, RetryMaxDelay: time.Millisecond, PollInterval: 50 * time.Millisecond, Lease: 30 * time.Second}, nil)
	must(t, err)
	return &outboxRig{db: db, store: store, dispatcher: d, transport: tr, id: msg.MessageID(), scope: scope}
}

func TestAnOutboxRowIsDeliveredThroughSNSUnderTheStoredMessageID(t *testing.T) {
	needPostgres(t)
	contract := contractName()
	g := &got{}
	consumer, _ := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, nil)
	start(t, consumer)
	rig := newOutboxRig(t, contract, nil)
	res, err := rig.dispatcher.RunOnce(context.Background())
	must(t, err)
	if res.Sent != 1 {
		t.Fatalf("%+v", res)
	}
	until(t, "the delivery", 30*time.Second, func() bool { return g.len() == 1 })
	if g.all()[0].MessageID != rig.id {
		t.Errorf("delivered under %s, stored as %s", g.all()[0].MessageID, rig.id)
	}
	if c, err := rig.store.Counts(context.Background()); err != nil || c != (polytransit.OutboxCounts{Sent: 1}) {
		t.Errorf("counts %+v, %v", c, err)
	}
}

func TestAnUnknownOutcomeLeavesTheRowPendingAndTheRetryReusesTheMessageID(t *testing.T) {
	needPostgres(t)
	needPause(t)
	contract := contractName()
	g := &got{}
	consumer, _ := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, nil)
	start(t, consumer)
	rig := newOutboxRig(t, contract, func(o *Options) { o.OperationTimeout = 3 * time.Second })
	ctx := context.Background()
	must(t, rig.transport.EnsureEventRoute(ctx, polytransit.ContractIdentity{Name: contract, Version: "1.0"})) // the dispatcher ensures the route first: known, the pause then hits the send itself
	must(t, rig.transport.Publish(ctx, message(contract, "warm-up")))
	shell(t, pauseCmd)
	t.Cleanup(func() { _ = exec.Command("sh", "-c", unpauseCmd).Run() })
	res, err := rig.dispatcher.RunOnce(ctx) // AWS never answers: the outcome is unknown
	shell(t, unpauseCmd)
	must(t, err)
	if res.Sent != 0 || res.Retried != 1 {
		t.Fatalf("%+v", res)
	}
	if rig.transport.Stats().PublishFailed["unknown"] != 1 {
		t.Errorf("stats %+v", rig.transport.Stats())
	}
	if c, _ := rig.store.Counts(ctx); c.Pending != 1 {
		t.Errorf("counts %+v", c)
	}
	deadline := time.Now().Add(90 * time.Second)
	for {
		c, _ := rig.store.Counts(ctx)
		if c.Sent > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the dispatcher never recovered")
		}
		_, _ = rig.db.ExecContext(ctx, "UPDATE polytransit_outbox SET next_attempt_at = now() WHERE owner = $1", rig.scope) // the same row goes out again under the same id
		_, _ = rig.dispatcher.RunOnce(ctx)
		time.Sleep(time.Second)
	}
	until(t, "the row's delivery", 30*time.Second, func() bool {
		for _, m := range g.all() {
			if m.MessageID == rig.id {
				return true
			}
		}
		return false
	})
	for _, m := range g.all() {
		if m.MessageID != rig.id && string(m.Payload) != `{"text":"warm-up"}` {
			t.Errorf("an unexpected message %s", m.MessageID) // possibly twice (the first send may have landed), always the one id
		}
	}
}

func TestARowIsPublishedAgainUnderTheSameIDWhenADispatcherDiesAfterSNSAcceptedIt(t *testing.T) {
	needPostgres(t)
	contract := contractName()
	g := &got{}
	consumer, ctr := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false,
		func(c *polytransit.Config, _ *Options) { c.Inbox = polytransit.NewInMemoryInboxStore() })
	start(t, consumer)
	rig := newOutboxRig(t, contract, nil)
	ctx := context.Background()
	records, _, err := rig.store.Claim(ctx, 10, time.Second, 10) // a dispatcher claims the row ...
	must(t, err)
	if len(records) != 1 {
		t.Fatalf("claimed %d", len(records))
	}
	msg, err := records[0].Message()
	must(t, err)
	must(t, rig.transport.Publish(ctx, msg)) // ... SNS accepts it ...
	time.Sleep(1500 * time.Millisecond)      // ... and the dispatcher dies before recording "sent": the lease expires
	res, err := rig.dispatcher.RunOnce(ctx)  // another dispatcher publishes the row again
	must(t, err)
	if res.Sent != 1 {
		t.Fatalf("%+v", res)
	}
	until(t, "both copies to be settled", 30*time.Second, func() bool { return ctr.Stats().Settled["ack"] >= 2 })
	if g.len() != 1 || g.all()[0].MessageID != rig.id { // twice on the wire with one id, once for the handler (the inbox); never lost
		t.Errorf("handler ran %d times", g.len())
	}
	if c, _ := rig.store.Counts(ctx); c != (polytransit.OutboxCounts{Sent: 1}) {
		t.Errorf("counts %+v", c)
	}
}

func TestARowForAMissingTopicIsChargedAgainstItsAttemptsAndEndsAsPoison(t *testing.T) {
	needPostgres(t)
	missing := contractName()                                                                             // nobody created its topic
	rig := newOutboxRig(t, missing, func(o *Options) { o.ProvisioningMode = polytransit.VerifyExisting }) // CreateIfMissing would make the dispatcher create the topic
	ctx := context.Background()
	d, err := polytransit.NewOutboxDispatcher(rig.store, rig.transport, polytransit.OutboxOptions{MaxAttempts: 2, RetryInitialDelay: -1, RetryMaxDelay: time.Millisecond, Lease: 30 * time.Second}, nil)
	must(t, err)
	topic, _ := TopicFor("pt-", missing)
	for round := 0; round < 4; round++ { // a missing resource is configuration, not an outage: each attempt counts
		_, _ = rig.db.ExecContext(ctx, "UPDATE polytransit_outbox SET next_attempt_at = now() WHERE owner = $1", rig.scope)
		_, err := d.RunOnce(ctx)
		must(t, err)
		if c, _ := rig.store.Counts(ctx); c.Failed == 1 {
			failed, err := rig.store.ListFailed(ctx, 10)
			must(t, err)
			if len(failed) != 1 || !strings.Contains(failed[0].LastError, topic) {
				t.Errorf("failed rows %+v", failed)
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	c, _ := rig.store.Counts(ctx)
	t.Fatalf("the row never became poison: %+v", c)
}
