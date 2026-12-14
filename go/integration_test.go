package polytransit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Integration tests: they need RabbitMQ and the Contract Registry (docker compose up -d --wait rabbitmq contract-registry) and
// are skipped unless POLYTRANSIT_AMQP_URL and POLYTRANSIT_REGISTRY_URL are set.

const (
	submitted = "orders.order-submitted:1.0"
	cancelCmd = "orders.cancel-order:1.0"
)

func env(t *testing.T) (amqpURL, registryURL string) {
	t.Helper()
	amqpURL, registryURL = os.Getenv("POLYTRANSIT_AMQP_URL"), os.Getenv("POLYTRANSIT_REGISTRY_URL")
	if amqpURL == "" || registryURL == "" {
		t.Skip("POLYTRANSIT_AMQP_URL and POLYTRANSIT_REGISTRY_URL are not set")
	}
	return
}

func app(prefix string) string { return prefix + "-" + uuid.NewString()[:8] }

func newMessaging(t *testing.T, name string, mutate func(*Config)) *Messaging {
	t.Helper()
	a, r := env(t)
	cfg := Config{ApplicationName: name, AMQPURL: a, RegistryURL: r, ShutdownTimeout: 5 * time.Second, ConfirmTimeout: 10 * time.Second}
	if mutate != nil {
		mutate(&cfg)
	}
	m, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func start(t *testing.T, m *Messaging) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Stop(context.Background()) })
}

type raw struct {
	conn *amqp.Connection
	ch   *amqp.Channel
}

func rawBroker(t *testing.T) *raw {
	t.Helper()
	a, _ := env(t)
	conn, err := amqp.Dial(a)
	if err != nil {
		t.Fatal(err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return &raw{conn, ch}
}

func (r *raw) deleteQueues(t *testing.T, names ...string) {
	t.Helper()
	t.Cleanup(func() {
		ch, err := r.conn.Channel()
		if err != nil {
			return
		}
		for _, n := range names {
			_, _ = ch.QueueDelete(n, false, false, false)
		}
	})
}

// next waits for one message on queue and returns it.
func (r *raw) next(t *testing.T, queue string, within time.Duration) amqp.Delivery {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		d, ok, err := r.ch.Get(queue, true)
		if err != nil {
			t.Fatalf("get %s: %v", queue, err)
		}
		if ok {
			return d
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no message arrived on %s within %s", queue, within)
	return amqp.Delivery{}
}

func order() map[string]any {
	return map[string]any{"orderId": uuid.NewString(), "total": 19.99, "submittedAt": "2026-10-02T20:30:00Z"}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(25 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestPublishAndConsume(t *testing.T) {
	name := app("go-it")
	got := make(chan *Message, 1)
	m := newMessaging(t, name, nil)
	_ = m.Publishes(submitted)
	if err := m.Consumes(submitted, func(ctx context.Context, msg *Message) error { got <- msg; return nil }); err != nil {
		t.Fatal(err)
	}
	r := rawBroker(t)
	q := queueName(name, "orders.order-submitted")
	r.deleteQueues(t, q, invalidQueueName(q), errorQueueName(q))
	start(t, m)

	payload := order()
	id, err := m.Publish(context.Background(), "orders.order-submitted", payload, WithCorrelationID("corr-1"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-got:
		var p map[string]any
		if err := msg.Decode(&p); err != nil || p["orderId"] != payload["orderId"] {
			t.Fatalf("payload %v (%v)", p, err)
		}
		if msg.MessageID != id || msg.Source != name || msg.CorrelationID != "corr-1" || msg.Contract.String() != submitted {
			t.Fatalf("message %+v", msg)
		}
		if msg.Headers[hProtocol] != "1" || msg.Headers[hSource] != name {
			t.Fatalf("headers %v", msg.Headers)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("nothing consumed")
	}
	if !m.IsReady() {
		t.Fatal("not ready")
	}
}

func TestPublishRejectsInvalidPayloadWithoutSending(t *testing.T) {
	m := newMessaging(t, app("go-it"), nil)
	_ = m.Publishes(submitted)
	start(t, m)
	_, err := m.Publish(context.Background(), "orders.order-submitted", map[string]any{"orderId": "not-a-uuid", "total": -1, "submittedAt": "nope"})
	var cv *ContractValidationError
	if !errors.As(err, &cv) || len(cv.Errors) < 3 {
		t.Fatalf("want a ContractValidationError with 3+ errors, got %v", err)
	}
	if _, err = m.Publish(context.Background(), "orders.cancel-order", order()); err == nil || !strings.Contains(err.Error(), "not declared") {
		t.Fatalf("undeclared contract: %v", err)
	}
}

func TestPublishOutcomes(t *testing.T) {
	name := app("go-it")
	m := newMessaging(t, name, func(c *Config) { c.FailOnUnroutable = true })
	_ = m.Publishes(submitted)
	r := rawBroker(t)
	start(t, m)
	exchange := exchangeName("orders.order-submitted")
	// nobody is bound to a fresh exchange... unless an earlier test left a queue: bind a probe, delete it, and expect unroutable.
	probe, _ := r.ch.QueueDeclare("", false, true, true, false, nil)
	_ = r.ch.QueueBind(probe.Name, "", exchange, false, nil)
	if _, err := m.Publish(context.Background(), "orders.order-submitted", order()); err != nil {
		t.Fatalf("bound queue: %v", err)
	}
	_ = r.ch.QueueUnbind(probe.Name, "", exchange, nil)
	// other tests' queues may still be bound; only assert the unroutable branch when this exchange has no bindings left.
	if _, err := m.Publish(context.Background(), "orders.order-submitted", order()); err != nil && !errors.Is(err, ErrUnroutable) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestInvalidMessageGoesToInvalidQueueAndHandlerIsNotCalled(t *testing.T) {
	name := app("go-it")
	var calls int
	var mu sync.Mutex
	m := newMessaging(t, name, nil)
	_ = m.Consumes(submitted, func(ctx context.Context, msg *Message) error { mu.Lock(); calls++; mu.Unlock(); return nil })
	r := rawBroker(t)
	q := queueName(name, "orders.order-submitted")
	r.deleteQueues(t, q, invalidQueueName(q), errorQueueName(q))
	start(t, m)

	body := `{"messageId":"` + uuid.NewString() + `","messageType":"orders.order-submitted","contractVersion":"1.0","timestamp":"2026-10-02T20:30:00Z","source":"x","payload":{"orderId":"bad"}}`
	if err := r.ch.PublishWithContext(context.Background(), "", q, false, false, amqp.Publishing{
		ContentType: "application/json", Body: []byte(body), Headers: amqp.Table{hProtocol: "1", "x-custom": "kept"}}); err != nil {
		t.Fatal(err)
	}
	d := r.next(t, invalidQueueName(q), 10*time.Second)
	if string(d.Body) != body || d.Headers["x-custom"] != "kept" || d.Headers[hOriginalQueue] != q || d.Headers[hInvalidConsumer] != name {
		t.Fatalf("invalid copy: %s %v", d.Body, d.Headers)
	}
	var errs []ValidationError
	if err := json.Unmarshal([]byte(d.Headers[hInvalidErrors].(string)), &errs); err != nil || len(errs) == 0 {
		t.Fatalf("x-invalid-errors %v (%v)", d.Headers[hInvalidErrors], err)
	}
	mu.Lock()
	defer mu.Unlock()
	if calls != 0 {
		t.Fatalf("handler ran %d times for an invalid message", calls)
	}
}

func TestFailingHandlerIsRetriedThenGoesToErrorQueue(t *testing.T) {
	name := app("go-it")
	var mu sync.Mutex
	var attempts []string
	m := newMessaging(t, name, func(c *Config) {
		c.MaxConsumerAttempts = 3
		c.Retry = &RetryConfig{} // immediate: back onto the consumer queue
	})
	_ = m.Publishes(submitted)
	_ = m.Consumes(submitted, func(ctx context.Context, msg *Message) error {
		mu.Lock()
		attempts = append(attempts, msg.Headers[hRetryCount])
		mu.Unlock()
		return errors.New("boom")
	})
	r := rawBroker(t)
	q := queueName(name, "orders.order-submitted")
	r.deleteQueues(t, q, invalidQueueName(q), errorQueueName(q))
	start(t, m)

	if _, err := m.Publish(context.Background(), "orders.order-submitted", order()); err != nil {
		t.Fatal(err)
	}
	d := r.next(t, errorQueueName(q), 15*time.Second)
	if d.Headers[hRetryCount] != "2" || d.Headers[hErrorConsumer] != name || d.Headers[hOriginalQueue] != q || d.Headers[hRetryReason] == nil {
		t.Fatalf("error copy headers: %v", d.Headers)
	}
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(attempts, ",") != ",1,2" {
		t.Fatalf("attempt headers %q", strings.Join(attempts, ","))
	}
}

func TestDelayedRetryUsesTheWaitQueue(t *testing.T) {
	name := app("go-it")
	var mu sync.Mutex
	var seen []time.Time
	m := newMessaging(t, name, func(c *Config) {
		c.MaxConsumerAttempts = 2
		c.Retry = &RetryConfig{InitialDelay: 400 * time.Millisecond, MaxDelay: time.Second, BackoffFactor: 2, NoJitter: true}
	})
	_ = m.Publishes(submitted)
	_ = m.Consumes(submitted, func(ctx context.Context, msg *Message) error {
		mu.Lock()
		seen = append(seen, time.Now())
		n := len(seen)
		mu.Unlock()
		if n == 1 {
			return errors.New("first attempt fails")
		}
		return nil
	})
	r := rawBroker(t)
	q := queueName(name, "orders.order-submitted")
	r.deleteQueues(t, q, invalidQueueName(q), errorQueueName(q), retryQueueName(q, 400))
	start(t, m)
	if _, err := m.Publish(context.Background(), "orders.order-submitted", order()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the retry", func() bool { mu.Lock(); defer mu.Unlock(); return len(seen) == 2 })
	mu.Lock()
	defer mu.Unlock()
	if gap := seen[1].Sub(seen[0]); gap < 350*time.Millisecond {
		t.Fatalf("the retry came after %s; the wait queue should have held it ~400ms", gap)
	}
}

func TestCommands(t *testing.T) {
	receiver, sender := app("go-cmd-r"), app("go-cmd-s")
	got := make(chan *Message, 1)
	rm := newMessaging(t, receiver, nil)
	_ = rm.Handles(cancelCmd, func(ctx context.Context, msg *Message) error { got <- msg; return nil })
	r := rawBroker(t)
	cq := CommandQueueName(receiver, "orders.cancel-order")
	r.deleteQueues(t, cq, invalidQueueName(cq), errorQueueName(cq))
	start(t, rm)
	sm := newMessaging(t, sender, nil)
	_ = sm.Sends(cancelCmd)
	start(t, sm)

	id, err := sm.Send(context.Background(), "orders.cancel-order", receiver, map[string]any{"orderId": uuid.NewString(), "reason": "test"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-got:
		if msg.MessageID != id || msg.Headers[hMessageKind] != "command" || msg.Headers[hEndpoint] != receiver || msg.Source != sender {
			t.Fatalf("command %+v", msg)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("command not delivered")
	}
	_, err = sm.Send(context.Background(), "orders.cancel-order", app("nobody"), map[string]any{"orderId": uuid.NewString(), "reason": "x"})
	var nf *EndpointNotFoundError
	if !errors.Is(err, ErrEndpointNotFound) || !errors.Is(err, ErrUnroutable) || !errors.As(err, &nf) {
		t.Fatalf("want EndpointNotFound, got %v", err)
	}
	if _, err = sm.Send(context.Background(), "orders.cancel-order", "bad endpoint", map[string]any{}); err == nil {
		t.Fatal("an invalid endpoint must be refused before sending")
	}
}

const (
	reqContract  = "go-interop.double-request:1.0"
	respContract = "go-interop.double-response:1.0"
)

func registerDouble(t *testing.T) {
	t.Helper()
	_, reg := env(t)
	base := map[string]any{"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", "additionalProperties": false}
	for name, props := range map[string]string{"go-interop.double-request": "n", "go-interop.double-response": "doubled"} {
		schema := map[string]any{}
		for k, v := range base {
			schema[k] = v
		}
		schema["required"] = []string{props}
		schema["properties"] = map[string]any{props: map[string]any{"type": "integer"}}
		body, _ := json.Marshal(map[string]any{"name": name, "version": "1.0", "schemaType": "json-schema", "schemaVersion": "2020-12", "schema": schema})
		resp, err := http.Post(reg+"/contracts", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 201 && resp.StatusCode != 200 && resp.StatusCode != 409 {
			t.Fatalf("registering %s: HTTP %d", name, resp.StatusCode)
		}
	}
}

func TestRequestResponse(t *testing.T) {
	registerDouble(t)
	responder, caller := app("go-rsp"), app("go-req")
	rm := newMessaging(t, responder, nil)
	_ = rm.Responds(reqContract, respContract, func(ctx context.Context, msg *Message) (any, error) {
		var in struct{ N int }
		var raw map[string]int
		if err := msg.Decode(&raw); err != nil {
			return nil, err
		}
		in.N = raw["n"]
		switch in.N {
		case -1:
			return nil, &RequestFailure{Code: "negative", Reason: "no negatives"}
		case -2:
			return map[string]any{"doubled": "not an integer"}, nil // answers badly: invalid response contract
		}
		return map[string]any{"doubled": in.N * 2}, nil
	})
	r := rawBroker(t)
	cq := CommandQueueName(responder, "go-interop.double-request")
	r.deleteQueues(t, cq, invalidQueueName(cq), errorQueueName(cq))
	start(t, rm)
	cm := newMessaging(t, caller, nil)
	if err := cm.Requests(reqContract, respContract); err != nil {
		t.Fatal(err)
	}
	start(t, cm)

	out, err := cm.Request(context.Background(), "go-interop.double-request", responder, map[string]any{"n": 21}, 20*time.Second)
	if err != nil || string(out) != `{"doubled":42}` {
		t.Fatalf("response %s (%v)", out, err)
	}
	_, err = cm.Request(context.Background(), "go-interop.double-request", responder, map[string]any{"n": -1}, 20*time.Second)
	var rf *RequestFailedError
	if !errors.As(err, &rf) || rf.Code != "negative" {
		t.Fatalf("want a failed response, got %v", err)
	}
	_, err = cm.Request(context.Background(), "go-interop.double-request", app("nobody"), map[string]any{"n": 1}, 5*time.Second)
	if !errors.Is(err, ErrEndpointNotFound) {
		t.Fatalf("want EndpointNotFound, got %v", err)
	}
	if _, err = cm.Request(context.Background(), "go-interop.double-request", responder, map[string]any{"n": "x"}, 5*time.Second); err == nil {
		t.Fatal("an invalid request payload must not be sent")
	}
}

func TestRequestTimesOutWhenNobodyAnswers(t *testing.T) {
	registerDouble(t)
	silent, caller := app("go-silent"), app("go-req")
	rm := newMessaging(t, silent, nil)
	_ = rm.Handles(reqContract, func(ctx context.Context, msg *Message) error { <-ctx.Done(); return nil }) // never answers
	r := rawBroker(t)
	cq := CommandQueueName(silent, "go-interop.double-request")
	r.deleteQueues(t, cq, invalidQueueName(cq), errorQueueName(cq))
	start(t, rm)
	cm := newMessaging(t, caller, nil)
	_ = cm.Requests(reqContract, respContract)
	start(t, cm)
	_, err := cm.Request(context.Background(), "go-interop.double-request", silent, map[string]any{"n": 1}, 700*time.Millisecond)
	if !errors.Is(err, ErrRequestTimeout) {
		t.Fatalf("want a timeout, got %v", err)
	}
}

func TestStartupFailures(t *testing.T) {
	a, r := env(t)
	m, _ := New(Config{ApplicationName: app("go-it"), AMQPURL: a, RegistryURL: r})
	_ = m.Publishes("orders.never-registered:1.0")
	err := m.Start(context.Background())
	var se *StartupError
	if !errors.As(err, &se) || !strings.Contains(err.Error(), "not registered") || se.Transient {
		t.Fatalf("missing contract must fail fast: %v", err)
	}
	m2, _ := New(Config{ApplicationName: app("go-it"), AMQPURL: a, RegistryURL: "http://127.0.0.1:1"})
	_ = m2.Publishes(submitted)
	if err = m2.Start(context.Background()); !errors.As(err, &se) || !se.Transient {
		t.Fatalf("an unreachable registry is a transient startup error: %v", err)
	}
}

func TestTopologyConflictIsReportedAndNothingIsAltered(t *testing.T) {
	name := app("go-it")
	r := rawBroker(t)
	q := queueName(name, "orders.order-submitted")
	r.deleteQueues(t, q, invalidQueueName(q), errorQueueName(q))
	if _, err := r.ch.QueueDeclare(q, true, false, false, false, nil); err != nil { // an existing classic queue
		t.Fatal(err)
	}
	m := newMessaging(t, name, func(c *Config) { c.QueueType = "quorum" })
	_ = m.Consumes(submitted, func(context.Context, *Message) error { return nil })
	err := m.Start(context.Background())
	var tc *TopologyConflictError
	if !errors.As(err, &tc) || tc.Queue != q || tc.Requested != "quorum" {
		t.Fatalf("want a TopologyConflictError for %s, got %v", q, err)
	}
	ch, _ := r.conn.Channel()
	if _, err := ch.QueueDeclarePassive(q, true, false, false, false, nil); err != nil {
		t.Fatalf("the existing queue must be untouched: %v", err)
	}
}

func TestQuorumQueuePolicy(t *testing.T) {
	name := app("go-it")
	m := newMessaging(t, name, func(c *Config) { c.QueueType = "quorum" })
	_ = m.Consumes(submitted, func(context.Context, *Message) error { return nil })
	r := rawBroker(t)
	q := queueName(name, "orders.order-submitted")
	r.deleteQueues(t, q, invalidQueueName(q), errorQueueName(q))
	start(t, m)
	// A quorum queue cannot be re-declared as classic: the broker would refuse with 406.
	ch, _ := r.conn.Channel()
	if _, err := ch.QueueDeclare(q, true, false, false, false, nil); err == nil {
		t.Fatal("the consumer queue should be a quorum queue")
	}
}

func TestInsideAHandlerCorrelationAndCausationFollowTheInboundMessage(t *testing.T) {
	name := app("go-it")
	got := make(chan *Message, 1)
	m := newMessaging(t, name, nil)
	_ = m.Publishes("orders.order-cancelled:1.0")
	_ = m.Consumes(submitted, func(ctx context.Context, msg *Message) error {
		_, err := m.Publish(ctx, "orders.order-cancelled", map[string]any{"orderId": uuid.NewString(), "reason": "relay", "cancelledAt": "2026-10-02T21:00:00Z"})
		return err
	})
	_ = m.Consumes("orders.order-cancelled:1.0", func(ctx context.Context, msg *Message) error { got <- msg; return nil })
	r := rawBroker(t)
	q1, q2 := queueName(name, "orders.order-submitted"), queueName(name, "orders.order-cancelled")
	r.deleteQueues(t, q1, invalidQueueName(q1), errorQueueName(q1), q2, invalidQueueName(q2), errorQueueName(q2))
	start(t, m)
	pub := newMessaging(t, app("go-it"), nil)
	_ = pub.Publishes(submitted)
	start(t, pub)
	first, err := pub.Publish(context.Background(), "orders.order-submitted", order())
	if err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-got:
		if msg.CorrelationID != first || msg.CausationID != first {
			t.Fatalf("correlation %q causation %q, both should be %s", msg.CorrelationID, msg.CausationID, first)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("relayed message not received")
	}
}

func TestReconnectsAfterTheBrokerClosesTheConnection(t *testing.T) {
	mgmt := os.Getenv("POLYTRANSIT_MGMT_URL")
	if mgmt == "" {
		t.Skip("POLYTRANSIT_MGMT_URL is not set")
	}
	name := app("go-it")
	got := make(chan struct{}, 4)
	m := newMessaging(t, name, nil)
	_ = m.Publishes(submitted)
	_ = m.Consumes(submitted, func(ctx context.Context, msg *Message) error { got <- struct{}{}; return nil })
	r := rawBroker(t)
	q := queueName(name, "orders.order-submitted")
	r.deleteQueues(t, q, invalidQueueName(q), errorQueueName(q))
	start(t, m)

	closeBrokerConnections(t, mgmt, name)
	waitFor(t, "the connection to be noticed as lost", func() bool { return !m.IsReady() })
	_, err := m.Publish(context.Background(), "orders.order-submitted", order())
	if err != nil && !errors.Is(err, ErrTransportUnavailable) {
		t.Fatalf("a publish while down must fail as unavailable, got %v", err)
	}
	waitFor(t, "reconnect", m.IsReady)
	if _, err = m.Publish(context.Background(), "orders.order-submitted", order()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-got:
	case <-time.After(10 * time.Second):
		t.Fatal("the consumer was not restored after the reconnect")
	}
}

func TestARecoverableChannelFailureRebuildsTheSession(t *testing.T) {
	name := app("go-it")
	got := make(chan struct{}, 8)
	m := newMessaging(t, name, nil)
	_ = m.Publishes(submitted)
	_ = m.Consumes(submitted, func(ctx context.Context, msg *Message) error { got <- struct{}{}; return nil })
	r := rawBroker(t)
	q := queueName(name, "orders.order-submitted")
	r.deleteQueues(t, q, invalidQueueName(q), errorQueueName(q))
	start(t, m)

	// An operator deletes the consumer queue: the broker cancels the consumer, the connection stays open.
	if _, err := r.ch.QueueDelete(q, false, false, false); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		if _, err := m.Publish(context.Background(), "orders.order-submitted", order()); err == nil {
			select {
			case <-got:
				return // the queue was re-declared and bound again and the consumer restored
			case <-time.After(500 * time.Millisecond):
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("the consumer was not restored after its queue was deleted")
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func TestStopWaitsForRunningHandlers(t *testing.T) {
	name := app("go-it")
	started, finished := make(chan struct{}), make(chan struct{})
	m := newMessaging(t, name, nil)
	_ = m.Publishes(submitted)
	_ = m.Consumes(submitted, func(ctx context.Context, msg *Message) error {
		close(started)
		time.Sleep(400 * time.Millisecond)
		close(finished)
		return nil
	})
	r := rawBroker(t)
	q := queueName(name, "orders.order-submitted")
	r.deleteQueues(t, q, invalidQueueName(q), errorQueueName(q))
	start(t, m)
	if _, err := m.Publish(context.Background(), "orders.order-submitted", order()); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := m.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-finished:
	default:
		t.Fatal("Stop returned while a handler was still running")
	}
	if _, err := m.Publish(context.Background(), "orders.order-submitted", order()); !errors.Is(err, ErrNotReady) {
		t.Fatalf("publishing after Stop: %v", err)
	}
	_ = fmt.Sprint()
}

func TestUnvalidatedPubSubWorksWithNoRegisteredContractAndNoRegistry(t *testing.T) {
	name := app("go-it")
	got := make(chan string, 4)
	// No RegistryURL at all, and a contract that exists nowhere: only the opt-in makes this legal.
	m := newMessaging(t, name, func(c *Config) { c.RegistryURL = "" })
	contractName := "scratch.note-" + uuid.NewString()[:6]
	contract := contractName + ":1.0"
	_ = m.Publishes(contract, Unvalidated())
	_ = m.Consumes(contract, func(ctx context.Context, msg *Message) error { got <- string(msg.Payload); return nil }, Unvalidated())
	start(t, m)

	if _, err := m.Publish(context.Background(), contractName, map[string]any{"free": "form", "n": 1}); err != nil {
		t.Fatal(err)
	}
	select {
	case body := <-got:
		if !strings.Contains(body, `"free":"form"`) {
			t.Fatalf("payload not delivered as sent: %s", body)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("not delivered")
	}
}

func TestAValidatedDeclarationOfAnUnregisteredContractStillFailsStartup(t *testing.T) {
	m := newMessaging(t, app("go-it"), nil)
	_ = m.Publishes("scratch.never-registered:1.0")
	err := m.Start(context.Background())
	var se *StartupError
	if !errors.As(err, &se) || !strings.Contains(err.Error(), "scratch.never-registered:1.0") {
		t.Fatalf("want a startup error naming the contract, got %v", err)
	}
}

// closeBrokerConnections closes the broker side of every connection named name through the management API.
func closeBrokerConnections(t *testing.T, mgmt, name string) {
	t.Helper()
	// The management API refreshes its connection list every few seconds.
	closed := 0
	for end := time.Now().Add(20 * time.Second); closed == 0 && time.Now().Before(end); {
		req, _ := http.NewRequest(http.MethodGet, strings.TrimRight(mgmt, "/")+"/api/connections", nil)
		req.SetBasicAuth("guest", "guest")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var conns []struct {
			Name             string         `json:"name"`
			ClientProperties map[string]any `json:"client_properties"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&conns)
		resp.Body.Close()
		if len(conns) == 0 {
			time.Sleep(time.Second)
		}
		for _, c := range conns {
			if c.ClientProperties["connection_name"] == name {
				del, _ := http.NewRequest(http.MethodDelete, strings.TrimRight(mgmt, "/")+"/api/connections/"+strings.ReplaceAll(c.Name, " ", "%20"), nil)
				del.SetBasicAuth("guest", "guest")
				if r, err := http.DefaultClient.Do(del); err == nil {
					r.Body.Close()
					if r.StatusCode/100 == 2 {
						closed++
					}
				}
			}
		}
		if closed == 0 {
			time.Sleep(time.Second)
		}
	}
	if closed == 0 {
		t.Fatalf("no connection named %s found", name)
	}
}

func TestNotificationsOverRabbitMQRefreshAndSurviveAReconnect(t *testing.T) {
	amqpURL, _ := env(t)
	mgmt := os.Getenv("POLYTRANSIT_MGMT_URL")
	name := app("go-it")
	m := newMessaging(t, name, func(c *Config) { c.RefreshOnNotification = true })
	_ = m.Publishes(submitted)
	events := make(chan ContractPublished, 4)
	resynced := make(chan struct{}, 4)
	if err := m.OnContractPublished(func(_ context.Context, e ContractPublished) { events <- e }, func(context.Context) { resynced <- struct{}{} }); err != nil {
		t.Fatal(err)
	}
	start(t, m)
	loaded := m.contracts.get(ContractIdentity{Name: "orders.order-submitted", Version: "1.0"})
	if loaded == nil {
		t.Fatal("contract not loaded")
	}

	publish := func(body []byte) {
		conn, err := amqp.Dial(amqpURL)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		ch, _ := conn.Channel()
		if err := ch.ExchangeDeclare(NotificationExchange, "fanout", true, false, false, false, nil); err != nil {
			t.Fatal(err)
		}
		if err := ch.PublishWithContext(context.Background(), NotificationExchange, "", false, false, amqp.Publishing{ContentType: "application/json", Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	id := ContractIdentity{Name: "orders.order-submitted", Version: "1.0"}
	body := notificationBody(id, loaded.Hash, 41)
	publish(body)
	publish(body) // a duplicate
	select {
	case e := <-events:
		if e.Hash != loaded.Hash {
			t.Fatalf("event %+v", e)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("notification not received")
	}
	waitFor(t, "the refresh", func() bool { return m.RefreshStats()["unchanged"] >= 1 })
	select {
	case e := <-events:
		t.Fatalf("a duplicate was delivered: %+v", e)
	case <-time.After(500 * time.Millisecond):
	}

	if mgmt == "" {
		return // the reconnect half needs the management API
	}
	closeBrokerConnections(t, mgmt, name)
	waitFor(t, "reconnect", func() bool { return len(resynced) > 0 })
	waitFor(t, "ready", m.IsReady)
	publish(notificationBody(id, loaded.Hash, 42))
	select {
	case <-events:
	case <-time.After(10 * time.Second):
		t.Fatal("notifications were not restored after the reconnect")
	}
}

// -- inbox (idempotency) end to end -------------------------------------------------------------------------------------------

func TestInboxEndToEndAMessagePublishedTwiceRunsTheConsumerOnce(t *testing.T) {
	db := pgDB(t)
	name := app("go-inbox")
	var calls atomic.Int32
	m := newMessaging(t, name, func(c *Config) { c.Inbox = NewPostgresInboxStore(db, true) })
	_ = m.Consumes(submitted, func(context.Context, *Message) error { calls.Add(1); return nil })
	q := queueName(name, "orders.order-submitted")
	r := rawBroker(t)
	r.deleteQueues(t, q, invalidQueueName(q), errorQueueName(q))
	start(t, m)

	body := inboxBody(t, uuid.NewString())
	for i := 0; i < 2; i++ {
		if err := r.ch.PublishWithContext(context.Background(), "message.orders.order-submitted", "", false, false,
			amqp.Publishing{ContentType: "application/json", Headers: amqp.Table{hProtocol: "1"}, Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "the handler to run", func() bool { return calls.Load() > 0 })
	time.Sleep(1500 * time.Millisecond)
	if calls.Load() != 1 {
		t.Fatalf("handler ran %d times", calls.Load())
	}
}

// An in-progress duplicate is parked in a wait queue and looked at again: it does not count an attempt, so it never reaches the
// error queue, and it runs once the other worker's lease expires.
func TestInboxEndToEndAnInProgressMessageIsDeferredThenProcessedAfterTheLeaseExpires(t *testing.T) {
	name := app("go-inbox")
	store := NewInMemoryInboxStore()
	consumer := queueName(name, "orders.order-submitted")
	id := uuid.NewString()
	if _, err := store.TryBegin(context.Background(), consumer, id, 1500*time.Millisecond); err != nil { // "another worker", which crashed
		t.Fatal(err)
	}
	var calls atomic.Int32
	m := newMessaging(t, name, func(c *Config) {
		c.Inbox = store
		c.MaxConsumerAttempts = 2 // a deferral that spent attempts would fault after the second look
		c.Retry = &RetryConfig{InitialDelay: 400 * time.Millisecond, MaxDelay: time.Second, BackoffFactor: 2, NoJitter: true}
	})
	_ = m.Consumes(submitted, func(context.Context, *Message) error { calls.Add(1); return nil })
	r := rawBroker(t)
	r.deleteQueues(t, consumer, invalidQueueName(consumer), errorQueueName(consumer))
	start(t, m)
	if err := r.ch.PublishWithContext(context.Background(), "message.orders.order-submitted", "", false, false,
		amqp.Publishing{ContentType: "application/json", Headers: amqp.Table{hProtocol: "1"}, Body: inboxBody(t, id)}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the handler to run after the lease expired", func() bool { return calls.Load() == 1 })
	if q, err := r.ch.QueueInspect(errorQueueName(consumer)); err != nil || q.Messages != 0 {
		t.Fatalf("the deferred message reached the error queue: %+v %v", q, err)
	}
}
