// PT-957 phase 2: key reliability behaviours against a real Service Bus namespace (POLYTRANSIT_ASB_REAL_CONNECTION_STRING; the outbox test also needs POLYTRANSIT_POSTGRES_URL).
// They share the real-namespace rig of transport_test.go: contracts are "smoke.*", applications "smoke-*", and the cleanup deletes what the test created even when it fails.
// Nothing here pauses a broker (not possible on a real cloud); the pause tests of reliability_test.go stay emulator-only.
package azureservicebus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

// A handler that fails twice and then succeeds is retried: every retry copy keeps the original message id, the attempt counter grows, and the handler runs three times.
func TestRealNamespaceAFailingHandlerIsRetriedUnderTheSameIDThenSucceeds(t *testing.T) {
	r := newRealRig(t)
	contract := r.contract()
	var mu sync.Mutex
	var counts, ids []string
	consumer := r.bus(r.app("go-c", contract), contract, func(_ context.Context, msg *polytransit.Message) error {
		mu.Lock()
		defer mu.Unlock()
		counts = append(counts, msg.Headers["x-retry-count"])
		ids = append(ids, msg.MessageID)
		if len(counts) < 3 {
			return errors.New("boom")
		}
		return nil
	}, false, false, false, 5)
	producer := r.bus(r.app("go-p", contract), contract, nil, true, false, false, 0)
	start(t, consumer, producer)
	id, err := producer.Publish(context.Background(), contract, map[string]string{"text": "retry me"})
	must(t, err)
	until(t, "three attempts", 100*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(counts) >= 3 })
	time.Sleep(3 * time.Second) // a fourth run would show here
	mu.Lock()
	defer mu.Unlock()
	if len(counts) != 3 {
		t.Errorf("the handler ran %d times, want 3", len(counts))
	}
	if j := strings.Join(counts, ","); j != ",1,2" && j != "0,1,2" {
		t.Errorf("attempt headers %v", counts)
	}
	for _, got := range ids {
		if got != id {
			t.Errorf("a retry changed the message id: %s != %s", got, id)
		}
	}
}

// A message that always fails is dead-lettered after the configured attempts with the fault reason and the original message id.
func TestRealNamespaceAPoisonEventIsDeadLetteredWithItsMessageIDAfterTheConfiguredAttempts(t *testing.T) {
	r := newRealRig(t)
	contract := r.contract()
	var runs atomic.Int32
	app := r.app("go-c", contract)
	consumer := r.bus(app, contract, func(context.Context, *polytransit.Message) error { runs.Add(1); return errors.New("always") }, false, false, false, 3)
	producer := r.bus(r.app("go-p", contract), contract, nil, true, false, false, 0)
	start(t, consumer, producer)
	id, err := producer.Publish(context.Background(), contract, map[string]string{"text": "poison"})
	must(t, err)
	parked := deadLettersOf(t, realCS, contract, app, 100*time.Second)
	if len(parked) != 1 || parked[0].DeadLetterReason == nil || *parked[0].DeadLetterReason != "fault" {
		t.Fatalf("dead letters %+v", parked)
	}
	if got := fmt.Sprint(parked[0].ApplicationProperties["x-message-id"]); got != id {
		t.Errorf("dead-lettered x-message-id %q, published %q", got, id)
	}
	if runs.Load() != 3 {
		t.Errorf("%d attempts, want 3", runs.Load())
	}
}

// The same message id sent twice reaches the handler's effect once when an inbox is configured.
func TestRealNamespaceTheInboxRunsAHandlerOnceForADuplicateDelivery(t *testing.T) {
	r := newRealRig(t)
	contract := r.contract()
	g := &got{}
	consumer := r.busWith(r.app("go-c", contract), contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, false, false, 0,
		func(c *polytransit.Config) { c.Inbox = polytransit.NewInMemoryInboxStore() })
	start(t, consumer)
	client, err := azservicebus.NewClientFromConnectionString(realCS, nil)
	must(t, err)
	defer client.Close(context.Background())
	s, err := client.NewSender(contract, nil)
	must(t, err)
	defer s.Close(context.Background())
	id := "6f1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a15"
	envelope, _ := json.Marshal(map[string]any{"messageId": id, "messageType": contract, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "dup", "payload": map[string]string{"text": "once"}})
	headers := map[string]any{"x-message-id": id, "x-message-type": contract, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dup"}
	for range 2 { // as a publisher that retried after an unknown outcome produces
		brokerID := fmt.Sprintf("dup-%d", time.Now().UnixNano())
		must(t, s.SendMessage(context.Background(), &azservicebus.Message{Body: envelope, MessageID: &brokerID, ApplicationProperties: headers}, nil))
	}
	until(t, "the first delivery", 90*time.Second, func() bool { return g.len() >= 1 })
	time.Sleep(10 * time.Second) // the duplicate follows
	if g.len() != 1 || g.all()[0].MessageID != id {
		t.Errorf("the handler ran %d times for one message id", g.len())
	}
}

// A row the dispatcher published but never recorded as sent (its lease expires) is published again by the next dispatcher under the stored message id; the consumer
// receives both copies and its inbox runs the handler once. Everything goes through the real Service Bus adapter and the PostgreSQL outbox.
func TestRealNamespaceAnOutboxRowIsRedeliveredUnderTheSameMessageID(t *testing.T) {
	r := newRealRig(t)
	if postgresURL == "" {
		t.Skip("POLYTRANSIT_POSTGRES_URL is not set")
	}
	contract := r.contract()
	g := &got{}
	consumer := r.busWith(r.app("go-c", contract), contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, false, false, 0,
		func(c *polytransit.Config) { c.Inbox = polytransit.NewInMemoryInboxStore() })
	start(t, consumer)
	rig := newOutboxRigWith(t, contract, Options{ConnectionString: realCS, ProvisioningMode: polytransit.CreateIfMissing, OperationTimeout: 15 * time.Second})
	ctx := context.Background()
	records, _, err := rig.store.Claim(ctx, 10, time.Second, 10) // a dispatcher claims the row ...
	must(t, err)
	if len(records) != 1 {
		t.Fatalf("claimed %d", len(records))
	}
	msg, err := records[0].Message()
	must(t, err)
	must(t, rig.transport.EnsureEventRoute(ctx, msg.Contract))
	must(t, rig.transport.Publish(ctx, msg)) // ... the broker accepts it ...
	time.Sleep(1500 * time.Millisecond)      // ... and the dispatcher dies before recording "sent": the lease expires
	res, err := rig.dispatcher.RunOnce(ctx)  // another dispatcher publishes the row again
	must(t, err)
	if res.Sent != 1 {
		t.Fatalf("%+v", res)
	}
	until(t, "the delivery", 90*time.Second, func() bool { return g.len() >= 1 })
	time.Sleep(10 * time.Second) // the second copy follows; the inbox absorbs it
	if g.len() != 1 || g.all()[0].MessageID != rig.id {
		t.Errorf("handler ran %d times, first under %s, stored as %s", g.len(), g.all()[0].MessageID, rig.id)
	}
	if c, _ := rig.store.Counts(ctx); c != (polytransit.OutboxCounts{Sent: 1}) {
		t.Errorf("counts %+v", c)
	}
}
