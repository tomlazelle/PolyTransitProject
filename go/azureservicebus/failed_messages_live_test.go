// Failed-message scenarios on a real Service Bus namespace (#404, #295, docs/live-cloud.md): the Go twin of python/tests/test_failed_messages_live.py.
// Gated by POLYTRANSIT_ASB_REAL_CONNECTION_STRING; contracts are "smoke.*" and applications "smoke-*", and the rig deletes what the test created.
package azureservicebus

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func liveAdmin(t *testing.T) *FailedMessageAdmin {
	t.Helper()
	a, err := NewFailedMessageAdmin(Options{ConnectionString: realCS}, nil)
	must(t, err)
	return a
}

// eventuallyCount polls a count until it reaches want (management counts lag a settle by a moment on a real service).
func eventuallyCount(t *testing.T, what string, want int, read func() (polytransit.FailedMessageCount, error)) polytransit.FailedMessageCount {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for {
		c, err := read()
		must(t, err)
		if c.Count == want || time.Now().After(deadline) {
			if c.Count != want {
				t.Fatalf("%s: count %d, want %d", what, c.Count, want)
			}
			return c
		}
		time.Sleep(2 * time.Second)
	}
}

func TestRealNamespaceAFaultingEventIsDeadLetteredCountedInspectedAndReplayed(t *testing.T) {
	r := newRealRig(t)
	contract := r.contract()
	app := r.app("go-dlq", contract)
	var calls atomic.Int32
	consumer := r.bus(app, contract, func(_ context.Context, _ *polytransit.Message) error {
		if calls.Add(1) == 1 {
			return errors.New("first delivery fails")
		}
		return nil
	}, false, false, false, 1)
	producer := r.bus("smoke-go-dlq-producer", contract, nil, true, false, false, 0)
	start(t, consumer, producer)
	sent, err := producer.Publish(context.Background(), contract, map[string]string{"text": "doomed"})
	must(t, err)
	a := liveAdmin(t)
	ctx := context.Background()
	c := eventuallyCount(t, "dead letters", 1, func() (polytransit.FailedMessageCount, error) { return a.CountEvents(ctx, contract, app, DeadLetter) })
	if !c.Exact || c.Method != "management-api" {
		t.Fatalf("count %+v, want exact via management-api", c)
	}
	records, err := a.InspectEvents(ctx, contract, app, InspectOptions{})
	must(t, err)
	if len(records) != 1 || records[0].MessageID == nil || *records[0].MessageID != sent || records[0].NativeReason == nil || *records[0].NativeReason != "fault" ||
		records[0].FailureStage == nil || *records[0].FailureStage != polytransit.StageConsumerProcessing || records[0].OriginalDestination != contract+"/Subscriptions/"+app {
		t.Fatalf("records %+v", records)
	}
	report, err := a.ReplayEvents(ctx, contract, app, ReplayOptions{MessageIDs: []string{sent}})
	must(t, err)
	if len(report.MessageIDs) != 1 || report.MessageIDs[0] != sent || report.Failure != "" {
		t.Fatalf("report %+v", report)
	}
	until(t, "the replayed message to be handled", 60*time.Second, func() bool { return calls.Load() == 2 })
	eventuallyCount(t, "dead letters after replay", 0, func() (polytransit.FailedMessageCount, error) { return a.CountEvents(ctx, contract, app, DeadLetter) })
}

func TestRealNamespaceAFaultingCommandIsDeadLetteredAndReplayedAndABrokerDeadLetterKeepsItsReason(t *testing.T) {
	r := newRealRig(t)
	contract := r.contract()
	rawContract := fmt.Sprintf("smoke.gor%d", rand.Int63n(1_000_000_000_000))
	app := r.app("go-cmddlq", contract)
	rawApp := r.app("go-cmddlq", rawContract)
	var calls atomic.Int32
	receiver := r.bus(app, contract, func(_ context.Context, _ *polytransit.Message) error {
		if calls.Add(1) == 1 {
			return errors.New("first delivery fails")
		}
		return nil
	}, false, true, false, 1)
	sender := r.bus("smoke-go-cmddlq-sender", contract, nil, false, false, true, 0)
	start(t, receiver, sender)
	var sent string
	deadline := time.Now().Add(60 * time.Second)
	for {
		id, err := sender.Send(context.Background(), contract, app, map[string]string{"text": "doomed"})
		if err == nil {
			sent = id
			break
		}
		if !errors.Is(err, polytransit.ErrEndpointNotFound) || time.Now().After(deadline) { // a just-created queue is not immediately sendable on a real namespace
			t.Fatalf("send: %v", err)
		}
		time.Sleep(time.Second)
	}
	a := liveAdmin(t)
	ctx := context.Background()
	c := eventuallyCount(t, "command dead letters", 1, func() (polytransit.FailedMessageCount, error) { return a.CountCommands(ctx, app, contract, DeadLetter) })
	if !c.Exact || c.Method != "management-api" {
		t.Fatalf("count %+v", c)
	}
	records, err := a.InspectCommands(ctx, app, contract, InspectOptions{})
	must(t, err)
	if len(records) != 1 || records[0].MessageID == nil || *records[0].MessageID != sent || records[0].NativeReason == nil || *records[0].NativeReason != "fault" {
		t.Fatalf("records %+v", records)
	}
	report, err := a.ReplayCommands(ctx, app, contract, ReplayOptions{MessageIDs: []string{sent}})
	must(t, err)
	if len(report.MessageIDs) != 1 || report.Failure != "" {
		t.Fatalf("report %+v", report)
	}
	until(t, "the replayed command to be handled", 60*time.Second, func() bool { return calls.Load() == 2 })

	// A broker dead-letter: the queue allows one delivery, so one abandoned receive moves the message with the broker's own reason.
	rawQueue, err := CommandQueueFor(rawApp, rawContract)
	must(t, err)
	_, err = r.adm.CreateQueue(ctx, rawQueue, &admin.CreateQueueOptions{Properties: &admin.QueueProperties{MaxDeliveryCount: to.Ptr(int32(1))}})
	must(t, err)
	r.t.Cleanup(func() { _, _ = r.adm.DeleteQueue(context.Background(), rawQueue, nil) })
	client, err := azservicebus.NewClientFromConnectionString(realCS, nil)
	must(t, err)
	defer client.Close(ctx)
	send, err := client.NewSender(rawQueue, nil)
	must(t, err)
	must(t, send.SendMessage(ctx, &azservicebus.Message{Body: []byte(`{"text":"raw"}`), ApplicationProperties: map[string]any{"x-message-id": "raw-1", "x-message-type": rawContract, "x-contract-version": "1.0"}}, nil))
	send.Close(ctx)
	recv, err := client.NewReceiverForQueue(rawQueue, nil)
	must(t, err)
	rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	msgs, err := recv.ReceiveMessages(rctx, 1, nil)
	must(t, err)
	if len(msgs) == 0 {
		t.Fatal("the raw message never became receivable")
	}
	must(t, recv.AbandonMessage(ctx, msgs[0], nil))
	recv.Close(ctx)
	var parked []polytransit.FailedMessageRecord
	until(t, "the broker dead-letter to be visible", 60*time.Second, func() bool {
		parked, err = a.InspectCommands(ctx, rawApp, rawContract, InspectOptions{})
		return err == nil && len(parked) == 1
	})
	if parked[0].NativeReason == nil || *parked[0].NativeReason != "MaxDeliveryCountExceeded" || parked[0].FailureStage != nil {
		t.Fatalf("broker dead-letter %+v", parked[0])
	}
}
