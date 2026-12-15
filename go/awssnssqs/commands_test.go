// PT-947: point-to-point commands over direct SQS queues (docs/aws-sns-sqs-go.md#commands-point-to-point). Same LocalStack setup as transport_test.go.
package awssnssqs

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

// cmdBus builds a Messaging for one application that sends contract (when send) and handles it (when handler is set).
func cmdBus(t *testing.T, app, contract string, handler polytransit.Handler, send bool, tune func(*polytransit.Config, *Options)) (*polytransit.Messaging, *Transport) {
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
	if send {
		must(t, m.Sends(contract+":1.0", polytransit.Unvalidated()))
	}
	if handler != nil {
		must(t, m.Handles(contract+":1.0", handler, polytransit.Unvalidated()))
	}
	return m, tr
}

func TestNamesTheCommandQueueLikeTheDotNetAdapter(t *testing.T) {
	q, err := CommandQueueFor("pt-", "billing", "orders.charge-card")
	if err != nil || q != "pt-billing__orders_pcharge-card__cmd" {
		t.Fatalf("queue %q, %v", q, err)
	}
	if _, err := CommandQueueFor("pt-", "billing", strings.Repeat("a", 80)); err == nil {
		t.Error("a command queue name over the limit was accepted")
	}
	if _, err := New("app", Options{CommandQueueOwnerAccountID: "1"}); err == nil {
		t.Error("a malformed owner account was accepted")
	}
	tr, _ := New("app", Options{})
	if tr.ConsumerName(polytransit.ContractIdentity{Name: "x.y", Version: "1.0"}, true) != "app.x.y._command" {
		t.Error("command consumer name")
	}
}

func TestACommandGoesToOneWorkerOfTheEndpointAndIsAcceptedBeforeItIsHandled(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	var mu sync.Mutex
	var seen []string
	var firstHandled atomic.Bool
	var ms []*polytransit.Messaging
	for n := 1; n <= 3; n++ {
		m, _ := cmdBus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error {
			time.Sleep(50 * time.Millisecond)
			firstHandled.Store(true)
			mu.Lock()
			seen = append(seen, msg.MessageID+"|"+msg.CorrelationID+"|"+msg.Source+"|"+msg.Contract.String())
			mu.Unlock()
			return nil
		}, false, nil)
		ms = append(ms, m)
	}
	sender, tr := cmdBus(t, "awsender", contract, nil, true, nil)
	start(t, append(ms, sender)...)
	var ids []string
	for i := 0; i < 20; i++ {
		id, err := sender.Send(context.Background(), contract, "awapp1", map[string]int{"n": i}, polytransit.WithCorrelationID("cmd-corr"))
		must(t, err)
		if i == 0 && firstHandled.Load() {
			t.Error("the command was handled before Send returned: accepted and handled are not distinguished")
		}
		ids = append(ids, id)
	}
	distinct := func() map[string]bool { // SQS Standard is at-least-once: count distinct commands
		m := map[string]bool{}
		for _, s := range seen {
			m[s] = true
		}
		return m
	}
	until(t, "20 commands", 60*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(distinct()) >= 20 })
	time.Sleep(2 * time.Second) // nothing else arrives: one worker, never fanned out
	mu.Lock()
	defer mu.Unlock()
	if len(distinct()) != 20 {
		t.Fatalf("%d distinct commands, want 20", len(distinct()))
	}
	want := map[string]bool{}
	for _, id := range ids {
		want[id+"|cmd-corr|awsender|"+contract+":1.0"] = true
	}
	for _, s := range seen {
		if !want[s] {
			t.Errorf("unexpected delivery %q", s)
		}
		delete(want, s)
	}
	if tr.Stats().Published != 20 {
		t.Errorf("stats %+v", tr.Stats())
	}
}

func TestACommandToAMissingEndpointIsUnroutableCreatesNothingAndIsNeverAnEvent(t *testing.T) {
	needLocalStack(t)
	contract := contractName() // an event topic of this name exists, with a subscriber
	subscribers := &got{}
	subscriber, _ := bus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error { subscribers.add(msg); return nil }, false, nil)
	sender, tr := cmdBus(t, "awsender", contract, nil, true, func(_ *polytransit.Config, o *Options) { o.ProvisioningMode = polytransit.VerifyExisting })
	start(t, subscriber, sender)
	for i := 0; i < 2; i++ { // twice: the first attempt must not have created the queue
		_, err := sender.Send(context.Background(), contract, "awapp3", map[string]string{"text": "x"})
		var enf *polytransit.EndpointNotFoundError
		queue, _ := CommandQueueFor("pt-", "awapp3", contract)
		if !errors.As(err, &enf) || enf.Endpoint != "awapp3" || !strings.Contains(enf.Message, queue) {
			t.Fatalf("send %d: %v", i, err)
		}
		if o, _ := polytransit.ClassifyPublishOutcome(err); o != polytransit.OutcomeUnroutable || !errors.Is(err, polytransit.ErrEndpointNotFound) {
			t.Errorf("send %d: %q", i, o)
		}
	}
	if tr.Stats().PublishFailed["unroutable"] != 2 {
		t.Errorf("stats %+v", tr.Stats())
	}
	_, sqsc := rawClients(t)
	queue, _ := CommandQueueFor("pt-", "awapp3", contract)
	if _, err := sqsc.GetQueueUrl(context.Background(), &sqs.GetQueueUrlInput{QueueName: aws.String(queue)}); err == nil {
		t.Error("a sender created the command queue")
	}
	time.Sleep(2 * time.Second)
	if subscribers.len() != 0 {
		t.Errorf("an event subscriber got %d copies of a command", subscribers.len())
	}
	// A VerifyExisting handler for a queue nobody provisioned fails its startup, naming the queue.
	handler, _ := cmdBus(t, "no-queue-app", contract, func(context.Context, *polytransit.Message) error { return nil }, false,
		func(_ *polytransit.Config, o *Options) { o.ProvisioningMode = polytransit.VerifyExisting })
	err := handler.Start(context.Background())
	var missing *polytransit.ResourceMissingError
	want, _ := CommandQueueFor("pt-", "no-queue-app", contract)
	if !errors.As(err, &missing) || missing.Resource != want {
		t.Errorf("handler start: %v", err)
	}
}

func TestACommandQueueIsCreatedWithoutATopicOrSubscription(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	handler, _ := cmdBus(t, "awapp1", contract, func(context.Context, *polytransit.Message) error { return nil }, false, nil)
	start(t, handler)
	snsc, sqsc := rawClients(t)
	queue, _ := CommandQueueFor("pt-", "awapp1", contract)
	for _, q := range []string{queue, ParkingQueueFor(queue)} {
		if _, err := sqsc.GetQueueUrl(context.Background(), &sqs.GetQueueUrlInput{QueueName: aws.String(q)}); err != nil {
			t.Errorf("queue %s: %v", q, err)
		}
	}
	topic, _ := TopicFor("pt-", contract)
	list, err := snsc.ListTopics(context.Background(), &sns.ListTopicsInput{})
	must(t, err)
	for _, tp := range list.Topics {
		if strings.HasSuffix(aws.ToString(tp.TopicArn), ":"+topic) {
			t.Error("a command handler created an SNS topic")
		}
	}
	// VerifyExisting finds the queue the same way.
	again, _ := cmdBus(t, "awapp1", contract, func(context.Context, *polytransit.Message) error { return nil }, false,
		func(_ *polytransit.Config, o *Options) { o.ProvisioningMode = polytransit.VerifyExisting })
	must(t, again.Start(context.Background()))
	must(t, again.Stop(context.Background()))
}

func TestWritesAndReadsACommandLikeTheDotNetAdapter(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	g := &got{}
	// A short visibility timeout: a long poll cancelled by Stop can still be answered by SQS, which hides that message for the timeout.
	handler, _ := cmdBus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false,
		func(_ *polytransit.Config, o *Options) { o.VisibilityTimeout = 3 * time.Second })
	sender, _ := cmdBus(t, "awsender", contract, nil, true, nil)
	start(t, handler, sender)
	_, sqsc := rawClients(t)
	queue, _ := CommandQueueFor("pt-", "awapp1", contract)
	u, err := sqsc.GetQueueUrl(context.Background(), &sqs.GetQueueUrlInput{QueueName: aws.String(queue)})
	must(t, err)

	// A command written the way the .NET transport writes one (raw envelope, headers in one attribute) is handled unchanged.
	netID := "6f1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a20"
	envelope, _ := json.Marshal(map[string]any{"messageId": netID, "messageType": contract, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z",
		"source": "dotnet-app", "correlationId": "net-corr", "payload": map[string]string{"text": "from dotnet"}})
	h, _ := json.Marshal(map[string]string{"x-message-id": netID, "x-message-type": contract, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dotnet-app", "x-correlation-id": "net-corr"})
	_, err = sqsc.SendMessage(context.Background(), &sqs.SendMessageInput{QueueUrl: u.QueueUrl, MessageBody: aws.String(string(envelope)),
		MessageAttributes: map[string]sqstypes.MessageAttributeValue{HeadersAttribute: sqsStringAttr(string(h))}})
	must(t, err)
	until(t, "the .NET-style command", 30*time.Second, func() bool { return g.len() == 1 })
	m := g.all()[0]
	if m.MessageID != netID || string(m.Payload) != `{"text":"from dotnet"}` || m.Source != "dotnet-app" || m.CorrelationID != "net-corr" {
		t.Errorf("%+v", m)
	}

	// What a raw receiver of another SDK sees of a command the Go sender wrote: stop the handler first so the message stays on the queue.
	must(t, handler.Stop(context.Background()))
	id, err := sender.Send(context.Background(), contract, "awapp1", map[string]string{"text": "from go"}, polytransit.WithCorrelationID("c-7"))
	must(t, err)
	var raw sqstypes.Message
	until(t, "the raw command", 30*time.Second, func() bool {
		r, err := sqsc.ReceiveMessage(context.Background(), &sqs.ReceiveMessageInput{QueueUrl: u.QueueUrl, WaitTimeSeconds: 1, MessageAttributeNames: []string{"All"}})
		if err == nil && len(r.Messages) > 0 {
			raw = r.Messages[0]
			return true
		}
		return false
	})
	var env map[string]any
	must(t, json.Unmarshal([]byte(aws.ToString(raw.Body)), &env))
	var headers map[string]string
	must(t, json.Unmarshal([]byte(aws.ToString(raw.MessageAttributes[HeadersAttribute].StringValue)), &headers))
	if env["messageId"] != id || headers["x-message-id"] != id || headers["x-message-type"] != contract || headers["x-source"] != "awsender" || headers["x-correlation-id"] != "c-7" {
		t.Errorf("envelope %v headers %v", env, headers)
	}
	if _, targeted := headers["x-target-application"]; targeted {
		t.Error("a command carries the event routing header")
	}
}

func TestTheInboxRunsACommandHandlerOnceForADuplicateDelivery(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	g := &got{}
	handler, tr := cmdBus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false,
		func(c *polytransit.Config, _ *Options) { c.Inbox = polytransit.NewInMemoryInboxStore() })
	start(t, handler)
	_, sqsc := rawClients(t)
	queue, _ := CommandQueueFor("pt-", "awapp1", contract)
	u, err := sqsc.GetQueueUrl(context.Background(), &sqs.GetQueueUrlInput{QueueName: aws.String(queue)})
	must(t, err)
	id := "6f1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a21"
	envelope, _ := json.Marshal(map[string]any{"messageId": id, "messageType": contract, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "dup", "payload": map[string]string{"text": "once"}})
	h, _ := json.Marshal(map[string]string{"x-message-id": id, "x-message-type": contract, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dup"})
	for range 2 { // a sender that retried after an unknown outcome
		_, err = sqsc.SendMessage(context.Background(), &sqs.SendMessageInput{QueueUrl: u.QueueUrl, MessageBody: aws.String(string(envelope)),
			MessageAttributes: map[string]sqstypes.MessageAttributeValue{HeadersAttribute: sqsStringAttr(string(h))}})
		must(t, err)
	}
	until(t, "both copies to be settled", 30*time.Second, func() bool { return tr.Stats().Settled["ack"] >= 2 })
	if g.len() != 1 {
		t.Errorf("the handler ran %d times for one command id", g.len())
	}
}

func TestAFailingCommandIsRetriedOnItsQueueThenParkedWithTheFaultReason(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	var attempts atomic.Int32
	var mu sync.Mutex
	var counts []string
	handler, _ := cmdBus(t, "awapp1", contract, func(_ context.Context, msg *polytransit.Message) error {
		attempts.Add(1)
		mu.Lock()
		counts = append(counts, msg.Headers["x-retry-count"])
		mu.Unlock()
		return errors.New("always")
	}, false, nil)
	sender, _ := cmdBus(t, "awsender", contract, nil, true, nil)
	start(t, handler, sender)
	_, err := sender.Send(context.Background(), contract, "awapp1", map[string]string{"text": "poison"})
	must(t, err)
	queue, _ := CommandQueueFor("pt-", "awapp1", contract)
	parked := takeParked(t, queue, 60*time.Second)
	if len(parked) != 1 || aws.ToString(parked[0].MessageAttributes[ParkedReasonAttribute].StringValue) != "fault" {
		t.Fatalf("parked %+v", parked)
	}
	var ph map[string]string
	must(t, json.Unmarshal([]byte(aws.ToString(parked[0].MessageAttributes[HeadersAttribute].StringValue)), &ph))
	if ph["x-error-consumer"] != "awapp1" {
		t.Errorf("headers %v", ph)
	}
	mu.Lock()
	defer mu.Unlock()
	if j := strings.Join(counts, ","); attempts.Load() != 3 || (j != ",1,2" && j != "0,1,2") {
		t.Errorf("%d attempts, headers %v", attempts.Load(), counts)
	}
}

func TestACommandSendBeforeStartIsNotSentAndABadEndpointIsUnroutable(t *testing.T) {
	tr, err := New("app", Options{})
	must(t, err)
	msg := polytransit.OutboundMessage{Contract: polytransit.ContractIdentity{Name: "orders.x", Version: "1.0"}, Endpoint: "billing", Headers: map[string]string{}}
	if o, ok := polytransit.ClassifyPublishOutcome(tr.Publish(context.Background(), msg)); !ok || o != polytransit.OutcomeNotSent {
		t.Errorf("before start: %v", o)
	}
	msg.Endpoint = "has space"
	if o, _ := polytransit.ClassifyPublishOutcome(tr.Publish(context.Background(), msg)); o != polytransit.OutcomeUnroutable {
		t.Errorf("bad endpoint: %v", o)
	}
}
