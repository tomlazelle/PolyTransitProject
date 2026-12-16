// PT-957 phase 2: key reliability behaviours against a real AWS account (POLYTRANSIT_AWS_REAL=1; the outbox test also needs POLYTRANSIT_POSTGRES_URL).
// They share the real-account rig of transport_test.go: every name carries "ptsmoke-" and the cleanup deletes what the test created even when it fails.
// Nothing here pauses a broker (not possible on a real cloud); the pause tests of reliability_test.go stay LocalStack-only.
package awssnssqs

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

// A handler that fails twice and then succeeds is retried: every retry copy keeps the original message id, the attempt counter grows, and the handler's success is settled once.
func TestRealAWSAFailingHandlerIsRetriedUnderTheSameIDThenSucceeds(t *testing.T) {
	r := newRealRig(t)
	contract := contractName()
	var mu sync.Mutex
	var counts, ids []string
	consumer := r.bus("awreal1", contract, func(_ context.Context, msg *polytransit.Message) error {
		mu.Lock()
		defer mu.Unlock()
		counts = append(counts, msg.Headers["x-retry-count"])
		ids = append(ids, msg.MessageID)
		if len(counts) < 3 {
			return errors.New("boom")
		}
		return nil
	}, false, false, false, 5)
	producer := r.bus("awrealp", contract, nil, true, false, false, 0)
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

// A message that always fails is parked after the configured attempts with the fault reason and the original message id.
func TestRealAWSAPoisonEventIsParkedWithItsMessageIDAfterTheConfiguredAttempts(t *testing.T) {
	r := newRealRig(t)
	contract := contractName()
	var runs atomic.Int32
	consumer := r.bus("awreal1", contract, func(context.Context, *polytransit.Message) error { runs.Add(1); return errors.New("always") }, false, false, false, 3)
	producer := r.bus("awrealp", contract, nil, true, false, false, 0)
	start(t, consumer, producer)
	id, err := producer.Publish(context.Background(), contract, map[string]string{"text": "poison"})
	must(t, err)
	queue, _ := QueueFor(realPrefix, "awreal1", contract)
	parked := r.parked(queue, 100*time.Second)
	if len(parked) != 1 || aws.ToString(parked[0].MessageAttributes[ParkedReasonAttribute].StringValue) != "fault" {
		t.Fatalf("parked %+v", parked)
	}
	var h map[string]string
	must(t, json.Unmarshal([]byte(aws.ToString(parked[0].MessageAttributes[HeadersAttribute].StringValue)), &h))
	if h["x-message-id"] != id {
		t.Errorf("parked id %q, published %q", h["x-message-id"], id)
	}
	if runs.Load() != 3 {
		t.Errorf("%d attempts, want 3", runs.Load())
	}
}

// The same message id published twice reaches the handler's effect once when an inbox is configured; both copies are settled.
func TestRealAWSTheInboxRunsAHandlerOnceForADuplicateDelivery(t *testing.T) {
	r := newRealRig(t)
	contract := contractName()
	g := &got{}
	consumer := r.busWith("awreal1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, false, false, 0,
		func(c *polytransit.Config) { c.Inbox = polytransit.NewInMemoryInboxStore() })
	start(t, consumer)
	snsc, _ := r.clients()
	topic, _ := TopicFor(realPrefix, contract)
	tc, err := snsc.CreateTopic(context.Background(), &sns.CreateTopicInput{Name: aws.String(topic)})
	must(t, err)
	id := "6f1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a14"
	envelope, _ := json.Marshal(map[string]any{"messageId": id, "messageType": contract, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "dup", "payload": map[string]string{"text": "once"}})
	h, _ := json.Marshal(map[string]string{"x-message-id": id, "x-message-type": contract, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dup"})
	for range 2 { // as a publisher that retried after an unknown outcome produces
		_, err = snsc.Publish(context.Background(), &sns.PublishInput{TopicArn: tc.TopicArn, Message: aws.String(string(envelope)), MessageAttributes: map[string]snstypes.MessageAttributeValue{HeadersAttribute: stringAttr(string(h))}})
		must(t, err)
	}
	until(t, "the first delivery", 90*time.Second, func() bool { return g.len() >= 1 })
	time.Sleep(10 * time.Second) // the duplicate follows
	if g.len() != 1 || g.all()[0].MessageID != id {
		t.Errorf("the handler ran %d times for one message id", g.len())
	}
}

// A row the dispatcher published but never recorded as sent (its lease expires) is published again by the next dispatcher under the stored message id; the consumer
// receives both copies and its inbox runs the handler once. Everything goes through the real SNS adapter and the PostgreSQL outbox.
func TestRealAWSAnOutboxRowIsRedeliveredUnderTheSameMessageID(t *testing.T) {
	r := newRealRig(t)
	if postgresURL == "" {
		t.Skip("POLYTRANSIT_POSTGRES_URL is not set")
	}
	contract := contractName()
	g := &got{}
	consumer := r.busWith("awreal1", contract, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false, false, false, 0,
		func(c *polytransit.Config) { c.Inbox = polytransit.NewInMemoryInboxStore() })
	start(t, consumer)
	rig := newOutboxRigWith(t, contract, Options{Region: os.Getenv("AWS_REGION"), NamePrefix: realPrefix, ProvisioningMode: polytransit.CreateIfMissing, OperationTimeout: 15 * time.Second})
	ctx := context.Background()
	records, _, err := rig.store.Claim(ctx, 10, time.Second, 10) // a dispatcher claims the row ...
	must(t, err)
	if len(records) != 1 {
		t.Fatalf("claimed %d", len(records))
	}
	msg, err := records[0].Message()
	must(t, err)
	must(t, rig.transport.EnsureEventRoute(ctx, msg.Contract))
	must(t, rig.transport.Publish(ctx, msg)) // ... SNS accepts it ...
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
