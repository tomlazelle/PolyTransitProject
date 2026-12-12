package polytransit

// End to end against a running stack: the scheduling gateway (any backend), PostgreSQL, RabbitMQ and the Contract Registry.
//
//	POLYTRANSIT_GATEWAY_BACKEND=postgres docker compose --profile gateway up -d --build --wait      # from the repository root
//	POLYTRANSIT_SCHEDULING_GATEWAY_URL=http://localhost:5052 POLYTRANSIT_AMQP_URL=amqp://guest:guest@localhost/ \
//	  POLYTRANSIT_REGISTRY_URL=http://localhost:5050 go test -run TestSchedulingLive -v .
//
// POLYTRANSIT_SCHEDULING_PROVIDER names the backend the gateway runs (default native). Set POLYTRANSIT_SCHEDULING_COMPOSE=1 as well (and have `docker` on the
// PATH) to run the restart and broker-outage tests, which stop and start the compose services. Without the variables these tests are skipped.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

const liveCancelled = "orders.order-cancelled:1.0"

func liveEnv(t *testing.T) (gateway, amqpURL, registry, provider string) {
	t.Helper()
	gateway, amqpURL, registry = os.Getenv("POLYTRANSIT_SCHEDULING_GATEWAY_URL"), os.Getenv("POLYTRANSIT_AMQP_URL"), os.Getenv("POLYTRANSIT_REGISTRY_URL")
	if gateway == "" || amqpURL == "" || registry == "" {
		t.Skip("POLYTRANSIT_SCHEDULING_GATEWAY_URL, POLYTRANSIT_AMQP_URL and POLYTRANSIT_REGISTRY_URL are not set")
	}
	provider = os.Getenv("POLYTRANSIT_SCHEDULING_PROVIDER")
	if provider == "" {
		provider = "native"
	}
	return
}

func liveCompose(t *testing.T) func(args ...string) {
	t.Helper()
	if os.Getenv("POLYTRANSIT_SCHEDULING_COMPOSE") != "1" {
		t.Skip("set POLYTRANSIT_SCHEDULING_COMPOSE=1 to restart services")
	}
	return func(args ...string) {
		t.Helper()
		cmd := exec.Command("docker", append([]string{"compose", "--profile", "gateway"}, args...)...)
		cmd.Dir = repoRoot(t)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("docker compose %v: %v\n%s", args, err, out)
		}
	}
}

func liveOrder() map[string]string {
	return map[string]string{"orderId": uuid.NewString(), "reason": "payment window expired", "cancelledAt": "2031-01-01T00:00:00Z"}
}

func liveScheduler(t *testing.T, mutate ...func(*GatewayConfig)) *Scheduler {
	t.Helper()
	gateway, _, registry, provider := liveEnv(t)
	var token string = os.Getenv("POLYTRANSIT_SCHEDULING_TOKEN")
	settings := map[string]any{"baseUrl": gateway, "token": token}
	p, err := CreateProvider(provider, settings)
	if err != nil {
		t.Fatal(err)
	}
	if len(mutate) > 0 {
		cfg := GatewayConfig{BaseURL: gateway, Token: token}
		for _, m := range mutate {
			m(&cfg)
		}
		if p, err = NewGatewayScheduleProvider(cfg); err != nil {
			t.Fatal(err)
		}
	}
	s, err := NewScheduler(SchedulerConfig{Provider: p, RegistryURL: registry}) // validated here AND by the gateway
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Events(liveCancelled); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}

type liveConsumer struct {
	mu  sync.Mutex
	got []*Message
}

func (c *liveConsumer) count() int { c.mu.Lock(); defer c.mu.Unlock(); return len(c.got) }
func (c *liveConsumer) first() *Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.got[0]
}

func startLiveConsumer(t *testing.T) *liveConsumer {
	t.Helper()
	_, amqpURL, registry, _ := liveEnv(t)
	c := &liveConsumer{}
	m, err := New(Config{ApplicationName: "go-sched-" + uuid.NewString()[:8], RegistryURL: registry, AMQPURL: amqpURL})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Consumes(liveCancelled, func(ctx context.Context, msg *Message) error {
		c.mu.Lock()
		c.got = append(c.got, msg)
		c.mu.Unlock()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.Start(context.Background()); err != nil { // the queue must exist before the dispatch, or the broker drops the event
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Stop(context.Background()) })
	return c
}

func until(d time.Duration, f func() bool) bool {
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		if f() {
			return true
		}
		time.Sleep(200 * time.Millisecond)
	}
	return false
}

func untilStatus(s *Scheduler, id ScheduleID, want ScheduleStatus, d time.Duration) bool {
	return until(d, func() bool {
		info, err := s.GetStatus(context.Background(), string(id))
		return err == nil && info != nil && info.Status == want
	})
}

func TestSchedulingLiveAScheduledEventIsDeliveredWithTheScheduledMessageID(t *testing.T) {
	_, _, _, provider := liveEnv(t)
	consumer := startLiveConsumer(t)
	s := liveScheduler(t)
	ctx := context.Background()
	want := map[string]string{"native": "native-postgres", "hangfire": "hangfire", "quartz": "quartz"}[provider]
	if c := s.Capabilities(); c.Provider != want || !c.Cancel || !c.Reschedule || !c.IdempotentCreate || !c.Durable {
		t.Fatalf("%+v", c)
	}
	payload := liveOrder()
	r, err := s.ScheduleEvent(ctx, "orders.order-cancelled", payload, time.Now().Add(3*time.Second), WithIdempotencyKey(uuid.NewString()), WithScheduleCorrelationID("corr-1"))
	if err != nil || r.Outcome != CreateCreated || r.Status != StatusScheduled {
		t.Fatalf("%+v %v", r, err)
	}
	if consumer.count() != 0 {
		t.Fatal("accepted is not delivered")
	}
	if !until(30*time.Second, func() bool { return consumer.count() > 0 }) {
		t.Fatal("the scheduled event was not delivered")
	}
	m := consumer.first()
	var got map[string]string
	_ = m.Decode(&got)
	if m.MessageID != r.MessageID || m.CorrelationID != "corr-1" || got["orderId"] != payload["orderId"] {
		t.Fatalf("%+v %v", m, got)
	}
	if !untilStatus(s, r.ID, StatusDispatched, 15*time.Second) {
		t.Fatal("the status must reach dispatched")
	}
}

func TestSchedulingLiveIdempotencyStatusRescheduleCancelAndValidation(t *testing.T) {
	s := liveScheduler(t)
	ctx := context.Background()
	due := time.Now().Add(time.Hour)
	key, payload := uuid.NewString(), liveOrder()
	first, err := s.ScheduleEvent(ctx, "orders.order-cancelled", payload, due, WithIdempotencyKey(key))
	if err != nil {
		t.Fatal(err)
	}
	again, err := s.ScheduleEvent(ctx, "orders.order-cancelled", payload, due, WithIdempotencyKey(key))
	if err != nil || again.Outcome != CreateAlreadyExists || again.ID != first.ID || again.MessageID != first.MessageID {
		t.Fatalf("%+v %v", again, err)
	}
	var conflict *ScheduleConflictError
	if _, err := s.ScheduleEvent(ctx, "orders.order-cancelled", liveOrder(), due, WithIdempotencyKey(key)); !errors.As(err, &conflict) {
		t.Fatalf("got %v", err)
	}
	info, err := s.GetStatus(ctx, string(first.ID))
	if err != nil || info.Status != StatusScheduled || info.MessageID != first.MessageID || info.DueAtUTC.Sub(due).Abs() > 2*time.Millisecond {
		t.Fatalf("%+v %v", info, err)
	}
	later := due.Add(10 * time.Minute)
	moved, err := s.Reschedule(ctx, string(first.ID), later)
	if err != nil || moved.Outcome != RescheduleRescheduled || moved.DueAtUTC.Sub(later).Abs() > 2*time.Millisecond {
		t.Fatalf("%+v %v", moved, err)
	}
	if info, _ := s.GetStatus(ctx, string(first.ID)); info.MessageID != first.MessageID {
		t.Fatal("reschedule must not change the message id")
	}
	for _, want := range []CancelOutcome{CancelCancelled, CancelAlreadyCancelled} {
		if got, err := s.Cancel(ctx, string(first.ID)); err != nil || got != want {
			t.Fatalf("%s %v", got, err)
		}
	}
	if res, _ := s.Reschedule(ctx, string(first.ID), later); res.Outcome != RescheduleCancelled {
		t.Fatal(res.Outcome)
	}
	missing := "sch_00000000000000000000000000000000"
	if got, _ := s.Cancel(ctx, missing); got != CancelNotFound {
		t.Fatal(got)
	}
	if info, err := s.GetStatus(ctx, missing); info != nil || err != nil {
		t.Fatalf("%v %v", info, err)
	}
	bad := liveOrder()
	bad["reason"] = ""
	var cve *ContractValidationError
	if _, err := s.ScheduleEvent(ctx, "orders.order-cancelled", bad, due); !errors.As(err, &cve) {
		t.Fatalf("refused locally, before any request: %v", err)
	}
}

type lossyTransport struct {
	next http.RoundTripper
	mu   sync.Mutex
	lose bool
}

func (l *lossyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := l.next.RoundTrip(r) // the gateway applies it...
	l.mu.Lock()
	drop := l.lose && r.Method == http.MethodPost
	if drop {
		l.lose = false
	}
	l.mu.Unlock()
	if drop && err == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return nil, fmt.Errorf("response lost") // ...but the answer never arrives
	}
	return resp, err
}

func TestSchedulingLiveARetryAfterALostResponseWithTheSameKeyFindsTheSameSchedule(t *testing.T) {
	transport := &lossyTransport{next: http.DefaultTransport, lose: true}
	s := liveScheduler(t, func(c *GatewayConfig) { c.HTTPClient = &http.Client{Transport: transport} })
	ctx := context.Background()
	key, due, payload := uuid.NewString(), time.Now().Add(time.Hour), liveOrder()
	var ue *SchedulerUnavailableError
	if _, err := s.ScheduleEvent(ctx, "orders.order-cancelled", payload, due, WithIdempotencyKey(key)); !errors.As(err, &ue) || !ue.MaybeApplied {
		t.Fatalf("a lost response to a write is maybe-applied: %v", err)
	}
	retried, err := s.ScheduleEvent(ctx, "orders.order-cancelled", payload, due, WithIdempotencyKey(key))
	if err != nil || retried.Outcome != CreateAlreadyExists {
		t.Fatalf("%+v %v", retried, err)
	}
	if got, _ := s.Cancel(ctx, string(retried.ID)); got != CancelCancelled {
		t.Fatal(got)
	}
}

func TestSchedulingLiveAScheduleThatIsAlreadyLateIsDeliveredAtOnceAndReportsWhen(t *testing.T) {
	consumer := startLiveConsumer(t)
	s := liveScheduler(t)
	r, err := s.ScheduleEvent(context.Background(), "orders.order-cancelled", liveOrder(), time.Now().Add(-30*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !until(30*time.Second, func() bool { return consumer.count() > 0 }) || consumer.first().MessageID != r.MessageID {
		t.Fatal("the late schedule was not delivered with its message id")
	}
	if !untilStatus(s, r.ID, StatusDispatched, 15*time.Second) {
		t.Fatal("must reach dispatched")
	}
	info, _ := s.GetStatus(context.Background(), string(r.ID))
	if info.DispatchedAtUTC == nil || info.DispatchedAtUTC.Before(info.DueAtUTC) {
		t.Fatalf("%+v", info)
	}
}

func TestSchedulingLiveTheGatewayValidatesEvenWhenTheClientDoesNot(t *testing.T) {
	gateway, _, _, provider := liveEnv(t)
	p, err := CreateProvider(provider, map[string]any{"baseUrl": gateway, "token": os.Getenv("POLYTRANSIT_SCHEDULING_TOKEN")})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := NewScheduler(SchedulerConfig{Provider: p})
	_ = s.Events(liveCancelled, Unvalidated())
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	bad := liveOrder()
	bad["reason"] = ""
	var cve *ContractValidationError
	_, err = s.ScheduleEvent(context.Background(), "orders.order-cancelled", bad, time.Now().Add(time.Hour))
	if !errors.As(err, &cve) {
		t.Fatalf("got %v", err)
	}
	found := false
	for _, e := range cve.Errors {
		found = found || regexpContains(e.Path, "reason")
	}
	if !found {
		t.Fatalf("%v", cve.Errors)
	}
}

func regexpContains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestSchedulingLiveAScheduleSurvivesAGatewayRestart(t *testing.T) {
	compose := liveCompose(t)
	consumer := startLiveConsumer(t)
	s := liveScheduler(t)
	r, err := s.ScheduleEvent(context.Background(), "orders.order-cancelled", liveOrder(), time.Now().Add(25*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	compose("restart", "scheduling-gateway")
	if !until(90*time.Second, func() bool { return consumer.count() > 0 }) || consumer.first().MessageID != r.MessageID {
		t.Fatal("the schedule must be delivered after the gateway restarted")
	}
}

func TestSchedulingLiveAScheduleDueDuringABrokerOutageIsDeliveredAfterIt(t *testing.T) {
	compose := liveCompose(t)
	consumer := startLiveConsumer(t)
	s := liveScheduler(t)
	r, err := s.ScheduleEvent(context.Background(), "orders.order-cancelled", liveOrder(), time.Now().Add(8*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	compose("stop", "rabbitmq")
	func() {
		defer compose("start", "rabbitmq")
		time.Sleep(14 * time.Second) // the due time passes with no broker
		info, err := s.GetStatus(context.Background(), string(r.ID))
		if err != nil || info == nil || info.Status == StatusDispatched {
			t.Errorf("the stored schedule must still be there and undelivered: %+v %v", info, err)
		}
	}()
	if !until(120*time.Second, func() bool { return consumer.count() > 0 }) || consumer.first().MessageID != r.MessageID {
		t.Fatal("the schedule must be delivered after the broker returned")
	}
	if !untilStatus(s, r.ID, StatusDispatched, 60*time.Second) {
		t.Fatal("must reach dispatched")
	}
}
