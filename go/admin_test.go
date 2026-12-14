package polytransit

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

func TestAdminKindAndTarget(t *testing.T) {
	if k, err := KindOf("a.q._error"); err != nil || k != FailedError {
		t.Fatal(k, err)
	}
	if TargetQueue("a.q._invalid", amqp.Table{}) != "a.q" {
		t.Fatal("suffix not removed")
	}
	if TargetQueue("a.q._error", amqp.Table{"x-original-queue": "other"}) != "other" {
		t.Fatal("x-original-queue ignored")
	}
	var ae *AdminError
	if _, err := KindOf("a.q"); !errors.As(err, &ae) {
		t.Fatalf("a regular queue must be refused: %v", err)
	}
	if _, err := InspectFailed(context.Background(), "amqp://x", "a.q", AdminOptions{}); !errors.As(err, &ae) {
		t.Fatalf("inspect must refuse a regular queue before connecting: %v", err)
	}
	if _, err := ReplayFailed(context.Background(), "amqp://x", "a.q._error", AdminOptions{Limit: MaxAdminBatch + 1}); !errors.As(err, &ae) {
		t.Fatalf("the batch is bounded: %v", err)
	}
}

func TestAdminReplayHeadersDropFailureMetadataButKeepIdentity(t *testing.T) {
	h := ReplayHeaders("a.q._error", amqp.Table{
		"x-message-id": "m1", "x-source": "svc", "traceparent": "00-aa-bb-01", "x-retry-count": "4", "x-retry-reason": "x", "x-error-reason": "x",
		"x-invalid-errors": "[]", "x-replay-count": "1", "x-death": []any{}, "x-first-death-queue": "q",
	}, time.Date(2026, 12, 14, 1, 2, 3, 0, time.FixedZone("x", 3600)))
	if h["x-message-id"] != "m1" || h["x-source"] != "svc" || h["traceparent"] != "00-aa-bb-01" {
		t.Fatalf("identity lost: %v", h)
	}
	if h[hReplayCount] != "2" || h[hReplayedFrom] != "a.q._error" || h[hOriginalQueue] != "a.q" {
		t.Fatalf("replay metadata: %v", h)
	}
	if h[hReplayedAt] != "2026-12-14T00:02:03.000Z" {
		t.Fatalf("x-replayed-at must be UTC: %v", h[hReplayedAt])
	}
	for k := range h {
		if isFailureHeader(k) {
			t.Fatalf("%s survived", k)
		}
	}
}

func TestAdminHidesPayloadAndValidationTextUnlessAsked(t *testing.T) {
	d := amqp.Delivery{MessageId: "m", Body: []byte(`{"secret":1}`), Headers: amqp.Table{
		"x-retry-count": "2", "x-invalid-errors": `[{"path":"$.card","message":"4111 is bad"}]`}}
	plain, _ := DescribeFailed("a.q._invalid", d, false)
	if plain.Payload != "" || plain.RetryCount != 2 || len(plain.Errors) != 1 || plain.Errors[0]["message"] != nil || plain.Errors[0]["path"] != "$.card" {
		t.Fatalf("plain = %+v", plain)
	}
	full, _ := DescribeFailed("a.q._invalid", d, true)
	if full.Payload != `{"secret":1}` || full.Errors[0]["message"] != "4111 is bad" {
		t.Fatalf("full = %+v", full)
	}
}

// -- against a broker ----------------------------------------------------------------------------------------------------------

func adminBase() string { return "pt-admin-" + uuid.NewString()[:8] }

func seedFailed(t *testing.T, base, kind string, n int, original string) []string {
	t.Helper()
	r := rawBroker(t)
	r.deleteQueues(t, base, base+"._"+kind)
	for _, q := range []string{base, base + "._" + kind} {
		if _, err := r.ch.QueueDeclare(q, true, false, false, false, nil); err != nil {
			t.Fatal(err)
		}
	}
	ids := make([]string, n)
	for i := range ids {
		ids[i] = uuid.NewString()
		err := r.ch.PublishWithContext(context.Background(), "", base+"._"+kind, false, false, amqp.Publishing{
			MessageId: ids[i], ContentType: "application/json", DeliveryMode: amqp.Persistent, Body: []byte(fmt.Sprintf(`{"n":%d}`, i)),
			Headers: amqp.Table{"x-message-id": ids[i], "x-message-type": "orders.order-submitted", "x-error-reason": "boom", "x-retry-count": "4",
				"x-original-queue": original, "x-source": "svc", "traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return ids
}

// drain takes every message currently on a queue.
func drain(t *testing.T, queue string) []amqp.Delivery {
	t.Helper()
	r := rawBroker(t)
	var out []amqp.Delivery
	for {
		d, ok, err := r.ch.Get(queue, true)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return out
		}
		out = append(out, d)
	}
}

func amqpURL(t *testing.T) string { a, _ := env(t); return a }

func TestAdminInspectDoesNotConsume(t *testing.T) {
	b := adminBase()
	ids := seedFailed(t, b, "error", 3, b)
	first, err := InspectFailed(context.Background(), amqpURL(t), b+"._error", AdminOptions{})
	if err != nil || len(first) != 3 {
		t.Fatalf("%v %v", first, err)
	}
	for i, m := range first {
		if m.MessageID != ids[i] || m.Payload != "" || m.Reason != "boom" || m.RetryCount != 4 {
			t.Fatalf("message %d: %+v (order must be kept)", i, m)
		}
	}
	if again, _ := InspectFailed(context.Background(), amqpURL(t), b+"._error", AdminOptions{}); len(again) != 3 {
		t.Fatalf("inspect consumed: %d left", len(again))
	}
	if _, err := InspectFailed(context.Background(), amqpURL(t), b+".missing._error", AdminOptions{}); err == nil {
		t.Fatal("a missing queue must be an error")
	}
}

func TestAdminDryRunChangesNothing(t *testing.T) {
	b := adminBase()
	seedFailed(t, b, "error", 3, b)
	r, err := ReplayFailed(context.Background(), amqpURL(t), b+"._error", AdminOptions{DryRun: true})
	if err != nil || len(r.Replayed) != 3 || !r.DryRun {
		t.Fatalf("%+v %v", r, err)
	}
	if len(drain(t, b)) != 0 || len(drain(t, b+"._error")) != 3 {
		t.Fatal("a dry run moved messages")
	}
}

func TestAdminReplaysASelectedMessageKeepingItsCanonicalIdAndResettingCounters(t *testing.T) {
	b := adminBase()
	ids := seedFailed(t, b, "error", 3, b)
	r, err := ReplayFailed(context.Background(), amqpURL(t), b+"._error", AdminOptions{IDs: []string{ids[1]}})
	if err != nil || len(r.Replayed) != 1 || r.Replayed[0].MessageID != ids[1] || !r.OK() {
		t.Fatalf("%+v %v", r, err)
	}
	back := drain(t, b)
	if len(back) != 1 || back[0].MessageId != ids[1] {
		t.Fatalf("back = %d", len(back))
	}
	h := back[0].Headers
	if h["x-message-id"] != ids[1] || h["x-source"] != "svc" || h["traceparent"] == nil {
		t.Fatalf("identity lost: %v", h)
	}
	if h[hReplayCount] != "1" || h[hRetryCount] != nil || h[hErrorReason] != nil {
		t.Fatalf("counters: %v", h)
	}
	if left := drain(t, b+"._error"); len(left) != 2 {
		t.Fatalf("%d left in the error queue", len(left))
	}
}

func TestAdminRepeatedReplayOfTheSameIdDeliversOnce(t *testing.T) {
	b := adminBase()
	ids := seedFailed(t, b, "error", 1, b)
	if _, err := ReplayFailed(context.Background(), amqpURL(t), b+"._error", AdminOptions{IDs: ids}); err != nil {
		t.Fatal(err)
	}
	again, err := ReplayFailed(context.Background(), amqpURL(t), b+"._error", AdminOptions{IDs: ids})
	if err != nil || len(again.Replayed) != 0 || len(again.NotFound) != 1 || again.NotFound[0] != ids[0] {
		t.Fatalf("%+v %v", again, err)
	}
	if len(drain(t, b)) != 1 {
		t.Fatal("delivered more than once")
	}
}

func TestAdminReplayIsBoundedByTheLimit(t *testing.T) {
	b := adminBase()
	seedFailed(t, b, "error", 5, b)
	r, _ := ReplayFailed(context.Background(), amqpURL(t), b+"._error", AdminOptions{Limit: 2})
	if len(r.Replayed) != 2 || len(drain(t, b)) != 2 || len(drain(t, b+"._error")) != 3 {
		t.Fatalf("%+v", r)
	}
}

func TestAdminAPublishFailureKeepsTheOriginal(t *testing.T) {
	b := adminBase()
	ids := seedFailed(t, b, "error", 1, b+".missing")
	r, err := ReplayFailed(context.Background(), amqpURL(t), b+"._error", AdminOptions{})
	if err != nil || r.Failed == nil || r.Failed.MessageID != ids[0] || len(r.Replayed) != 0 || r.OK() {
		t.Fatalf("%+v %v", r, err)
	}
	if len(drain(t, b+"._error")) != 1 {
		t.Fatal("the original was lost")
	}
}

func TestAdminCancellationLeavesEverythingInPlace(t *testing.T) {
	b := adminBase()
	seedFailed(t, b, "error", 3, b)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r, err := ReplayFailed(ctx, amqpURL(t), b+"._error", AdminOptions{})
	if err == nil || r != nil || len(drain(t, b+"._error")) != 3 { // cancelled before the connection: nothing was touched
		t.Fatalf("%+v %v", r, err)
	}
	if (&ReplayReport{Cancelled: true}).OK() {
		t.Fatal("a cancelled run is not OK")
	}
}

func TestAdminInvalidMessagesReplayToTheirConsumerQueue(t *testing.T) {
	b := adminBase()
	seedFailed(t, b, "invalid", 1, b)
	if r, err := ReplayFailed(context.Background(), amqpURL(t), b+"._invalid", AdminOptions{}); err != nil || len(r.Replayed) != 1 {
		t.Fatalf("%+v %v", r, err)
	}
	if len(drain(t, b)) != 1 {
		t.Fatal("not back on the consumer queue")
	}
}

func TestAdminAnIdBouncedBackIsReplayedOnlyOncePerRun(t *testing.T) {
	b := adminBase()
	ids := seedFailed(t, b, "error", 1, b)
	r := rawBroker(t)
	_ = r.ch.PublishWithContext(context.Background(), "", b+"._error", false, false, amqp.Publishing{MessageId: ids[0], Body: []byte("{}"), Headers: amqp.Table{"x-original-queue": b}})
	rep, err := ReplayFailed(context.Background(), amqpURL(t), b+"._error", AdminOptions{IDs: ids, Limit: 10})
	if err != nil || len(rep.Replayed) != 1 || len(drain(t, b+"._error")) != 1 {
		t.Fatalf("%+v %v", rep, err)
	}
}

// Two operators replaying the same queue at once: every message is delivered to the consumer queue at least once and none is lost
// (the broker hands each message to one of them at a time, so normally exactly once).
func TestAdminConcurrentReplaysLoseNothing(t *testing.T) {
	b := adminBase()
	ids := seedFailed(t, b, "error", 20, b)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := ReplayFailed(context.Background(), amqpURL(t), b+"._error", AdminOptions{Limit: 20}); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	got := map[string]int{}
	for _, d := range drain(t, b) {
		got[d.MessageId]++
	}
	for _, id := range ids {
		if got[id] < 1 {
			t.Fatalf("message %s was lost", id)
		}
	}
	if left := drain(t, b+"._error"); len(left) != 0 {
		t.Fatalf("%d left", len(left))
	}
}

// The whole loop: a consumer faults a message, the operator replays it, the consumer (now fixed) processes it with the same id.
func TestAdminReplayAfterAConsumerFaultsAndRunningConsumersAreUnaffected(t *testing.T) {
	name := app("go-admin")
	var broken atomic.Bool
	broken.Store(true)
	var seenIDs sync.Map
	var calls atomic.Int32
	m := newMessaging(t, name, func(c *Config) {
		c.MaxConsumerAttempts = 1
		c.Retry = &RetryConfig{}
	})
	_ = m.Consumes(submitted, func(_ context.Context, msg *Message) error {
		calls.Add(1)
		seenIDs.Store(msg.MessageID, true)
		if broken.Load() {
			return errors.New("boom")
		}
		return nil
	})
	q := queueName(name, "orders.order-submitted")
	r := rawBroker(t)
	r.deleteQueues(t, q, invalidQueueName(q), errorQueueName(q))
	start(t, m)
	id := uuid.NewString()
	if err := r.ch.PublishWithContext(context.Background(), "message.orders.order-submitted", "", false, false,
		amqp.Publishing{ContentType: "application/json", MessageId: id, Headers: amqp.Table{hProtocol: "1", hMessageID: id}, Body: inboxBody(t, id)}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the message to reach the error queue", func() bool {
		qi, err := r.ch.QueueInspect(errorQueueName(q))
		return err == nil && qi.Messages == 1
	})
	broken.Store(false) // the operator fixed the cause
	rep, err := ReplayFailed(context.Background(), amqpURL(t), errorQueueName(q), AdminOptions{IDs: []string{id}})
	if err != nil || len(rep.Replayed) != 1 {
		t.Fatalf("%+v %v", rep, err)
	}
	waitFor(t, "the replayed message to be processed", func() bool { return calls.Load() == 2 })
	if _, ok := seenIDs.Load(id); !ok {
		t.Fatal("the canonical id changed")
	}
	waitFor(t, "the error queue to be empty", func() bool {
		qi, _ := r.ch.QueueInspect(errorQueueName(q))
		return qi.Messages == 0
	})
}

func TestAdminMessagesWithoutAnIdAreNotTreatedAsDuplicatesOfEachOther(t *testing.T) {
	b := adminBase()
	r := rawBroker(t)
	r.deleteQueues(t, b, b+"._error")
	for _, q := range []string{b, b + "._error"} {
		if _, err := r.ch.QueueDeclare(q, true, false, false, false, nil); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		_ = r.ch.PublishWithContext(context.Background(), "", b+"._error", false, false, amqp.Publishing{Body: []byte("{}"), Headers: amqp.Table{"x-original-queue": b}})
	}
	rep, err := ReplayFailed(context.Background(), amqpURL(t), b+"._error", AdminOptions{Limit: 10})
	if err != nil || len(rep.Replayed) != 3 || len(drain(t, b)) != 3 {
		t.Fatalf("%+v %v", rep, err)
	}
}
