package awssnssqs

// The failed-message admin against a fake SQS (no AWS), then against LocalStack (needLocalStack): see docs/failed-messages-design.md.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

type fakeSQS struct {
	parking   []sqstypes.Message
	hidden    map[string]bool
	sent      []*sqs.SendMessageInput
	deleted   []string
	released  []string
	renewed   []string
	urlErr    map[string]error // by queue name
	recvErr   error
	sendErr   error
	sendFails int // the n-th send fails with sendErr (1-based, 0: none)
	delErr    error
	attrs     map[string]string
	sourceURL string
}

func (f *fakeSQS) GetQueueUrl(_ context.Context, in *sqs.GetQueueUrlInput, _ ...func(*sqs.Options)) (*sqs.GetQueueUrlOutput, error) {
	if err := f.urlErr[aws.ToString(in.QueueName)]; err != nil {
		return nil, err
	}
	return &sqs.GetQueueUrlOutput{QueueUrl: aws.String("http://sqs/" + aws.ToString(in.QueueName))}, nil
}

func (f *fakeSQS) ReceiveMessage(_ context.Context, in *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	if f.recvErr != nil {
		return nil, f.recvErr
	}
	if f.hidden == nil {
		f.hidden = map[string]bool{}
	}
	var out []sqstypes.Message
	for _, m := range f.parking {
		if len(out) == int(in.MaxNumberOfMessages) {
			break
		}
		if !f.hidden[aws.ToString(m.ReceiptHandle)] {
			f.hidden[aws.ToString(m.ReceiptHandle)] = true
			out = append(out, m)
		}
	}
	return &sqs.ReceiveMessageOutput{Messages: out}, nil
}

func (f *fakeSQS) SendMessage(_ context.Context, in *sqs.SendMessageInput, _ ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	if f.sendFails > 0 && len(f.sent)+1 == f.sendFails {
		return nil, f.sendErr
	}
	f.sent = append(f.sent, in)
	return &sqs.SendMessageOutput{}, nil
}

func (f *fakeSQS) DeleteMessage(_ context.Context, in *sqs.DeleteMessageInput, _ ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error) {
	if f.delErr != nil {
		return nil, f.delErr
	}
	f.deleted = append(f.deleted, aws.ToString(in.ReceiptHandle))
	delete(f.hidden, aws.ToString(in.ReceiptHandle))
	for i, m := range f.parking {
		if aws.ToString(m.ReceiptHandle) == aws.ToString(in.ReceiptHandle) {
			f.parking = append(f.parking[:i], f.parking[i+1:]...)
			break
		}
	}
	return &sqs.DeleteMessageOutput{}, nil
}

func (f *fakeSQS) ChangeMessageVisibilityBatch(_ context.Context, in *sqs.ChangeMessageVisibilityBatchInput, _ ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error) {
	for _, e := range in.Entries {
		if e.VisibilityTimeout == 0 {
			delete(f.hidden, aws.ToString(e.ReceiptHandle))
			f.released = append(f.released, aws.ToString(e.ReceiptHandle))
		} else {
			f.renewed = append(f.renewed, aws.ToString(e.ReceiptHandle))
		}
	}
	return &sqs.ChangeMessageVisibilityBatchOutput{}, nil
}

func (f *fakeSQS) GetQueueAttributes(_ context.Context, _ *sqs.GetQueueAttributesInput, _ ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error) {
	return &sqs.GetQueueAttributesOutput{Attributes: f.attrs}, nil
}

func api(code string) error { return &smithy.GenericAPIError{Code: code, Message: code} }

func headerAttr(h map[string]string) map[string]sqstypes.MessageAttributeValue {
	raw, _ := json.Marshal(h)
	return map[string]sqstypes.MessageAttributeValue{HeadersAttribute: sqsStringAttr(string(raw))}
}

func parkedMsg(id, reason string) sqstypes.Message {
	attrs := headerAttr(map[string]string{"x-message-id": id, "x-message-type": "orders.placed", "x-contract-version": "1.0.0", "x-source": "shop", "x-correlation-id": "c-" + id,
		"x-retry-count": "4", "x-error-consumer": "billing", "x-error-timestamp": "2026-12-14T10:11:12Z", "X-Custom": "Keep-Case", "traceparent": "00-aa-bb-01"})
	if reason != "" {
		attrs[ParkedReasonAttribute] = sqsStringAttr(reason)
		attrs[ParkedDetailAttribute] = sqsStringAttr("it broke")
	}
	return sqstypes.Message{MessageId: aws.String("sqs-" + id), ReceiptHandle: aws.String("rh-" + id), Body: aws.String(`{"id":"` + id + `"}`), MessageAttributes: attrs,
		Attributes: map[string]string{"ApproximateReceiveCount": "7", "SentTimestamp": "1000"}}
}

func threeParked() []sqstypes.Message {
	return []sqstypes.Message{parkedMsg("m-1", "fault"), parkedMsg("m-2", "fault"), parkedMsg("m-3", "fault")}
}

func newAdmin(f *fakeSQS, audit func(string)) *FailedMessageAdmin {
	return &FailedMessageAdmin{sqs: f, prefix: "pt-", timeout: time.Second, audit: audit}
}

func TestInspectMapsAParkedMessageAndInventsNothing(t *testing.T) {
	recs, err := newAdmin(&fakeSQS{parking: threeParked()}, nil).InspectEvents(context.Background(), "orders.placed", "billing", InspectOptions{})
	must(t, err)
	r := recs[0]
	if len(recs) != 3 || *r.MessageID != "m-1" || *r.Contract != "orders.placed" || *r.ConsumerApplication != "billing" || *r.NativeReason != "fault" || *r.NativeDescription != "it broke" {
		t.Fatalf("unexpected record: %+v", r)
	}
	if *r.FailureStage != polytransit.StageConsumerProcessing || r.Attempts != nil || *r.LastFailedAt != "2026-12-14T10:11:12.000Z" || r.Payload != nil {
		t.Fatalf("attempts are never taken from the receive count, and the payload only when asked: %+v", r)
	}
	if !strings.Contains(*r.Diagnostics, "sqs-approximate-receive-count=7") || r.NativeAddress != "pt-billing__orders_pplaced__dlq" {
		t.Fatalf("the receive count is a diagnostic: %+v", r)
	}
}

func TestInspectGivesTheMessagesBackAtOnceAndNeverDeletes(t *testing.T) {
	f := &fakeSQS{parking: threeParked()}
	_, err := newAdmin(f, nil).InspectEvents(context.Background(), "orders.placed", "billing", InspectOptions{})
	must(t, err)
	if len(f.deleted) != 0 || len(f.released) != 3 || len(f.hidden) != 0 {
		t.Fatalf("inspect must release what it received: deleted %v released %v", f.deleted, f.released)
	}
}

func TestInspectOfASubscriptionDeadLetterQueueUsesSNSsErrorAttributes(t *testing.T) {
	m := parkedMsg("m-1", "")
	m.MessageAttributes["ERROR_CODE"] = sqsStringAttr("AuthorizationError")
	m.MessageAttributes["ERROR_MESSAGE"] = sqsStringAttr("not allowed to send")
	f := &fakeSQS{parking: []sqstypes.Message{m}}
	recs, err := newAdmin(f, nil).InspectSubscriptionFailures(context.Background(), "orders.placed", "billing", InspectOptions{})
	must(t, err)
	r := recs[0]
	if *r.FailureStage != polytransit.StagePublishToSubscription || *r.NativeReason != "AuthorizationError" || *r.NativeDescription != "not allowed to send" || r.NativeAddress != "pt-billing__orders_pplaced__sdl" {
		t.Fatalf("got %+v", r)
	}
	f.urlErr = map[string]error{"pt-billing__orders_pplaced__sdl": api("AWS.SimpleQueueService.NonExistentQueue")}
	_, err = newAdmin(f, nil).InspectSubscriptionFailures(context.Background(), "orders.placed", "billing", InspectOptions{})
	if !errors.Is(err, polytransit.ErrResourceMissing) || !strings.Contains(err.Error(), "SubscriptionDeadLetterQueue") {
		t.Fatalf("a missing subscription DLQ says it was never enabled, got %v", err)
	}
}

func TestAMissingPermissionIsAnUnsupportedCapabilityButBadCredentialsAreNot(t *testing.T) {
	f := &fakeSQS{parking: threeParked(), recvErr: api("AccessDenied")}
	_, err := newAdmin(f, nil).InspectEvents(context.Background(), "orders.placed", "billing", InspectOptions{})
	if !errors.Is(err, polytransit.ErrUnsupportedCapability) || !strings.Contains(err.Error(), "sqs:ReceiveMessage") {
		t.Fatalf("got %v", err)
	}
	f.recvErr = api("ExpiredToken")
	_, err = newAdmin(f, nil).InspectEvents(context.Background(), "orders.placed", "billing", InspectOptions{})
	if err == nil || errors.Is(err, polytransit.ErrUnsupportedCapability) {
		t.Fatalf("an expired credential is not a missing permission, got %v", err)
	}
}

func TestCountIsAnApproximationAndSaysSo(t *testing.T) {
	f := &fakeSQS{attrs: map[string]string{"ApproximateNumberOfMessages": "4", "ApproximateNumberOfMessagesNotVisible": "2", "ApproximateNumberOfMessagesDelayed": "1"}}
	n, err := newAdmin(f, nil).CountCommands(context.Background(), "billing", "orders.charge")
	must(t, err)
	if n != (polytransit.FailedMessageCount{Count: 7, Exact: false, Method: "sqs-approximate"}) {
		t.Fatalf("got %+v", n)
	}
	f.urlErr = map[string]error{"pt-billing__orders_pcharge__cmd__dlq": api("QueueDoesNotExist")}
	if _, err = newAdmin(f, nil).CountCommands(context.Background(), "billing", "orders.charge"); !errors.Is(err, polytransit.ErrResourceMissing) {
		t.Fatalf("got %v", err)
	}
}

func TestReplaySendsToTheSourceQueueKeepsIdentityAndDeletesTheParkedCopyAfterwards(t *testing.T) {
	var lines []string
	f := &fakeSQS{parking: threeParked()}
	rep, err := newAdmin(f, func(s string) { lines = append(lines, s) }).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{Limit: 2})
	must(t, err)
	if strings.Join(rep.MessageIDs, ",") != "m-1,m-2" || rep.Failure != "" || !rep.Incomplete || len(f.deleted) != 2 {
		t.Fatalf("limit 2 of 3: %+v", rep)
	}
	if aws.ToString(f.sent[0].QueueUrl) != "http://sqs/pt-billing__orders_pplaced" {
		t.Fatalf("a replay goes to the source queue, never the topic: %s", aws.ToString(f.sent[0].QueueUrl))
	}
	var h map[string]string
	must(t, json.Unmarshal([]byte(*f.sent[0].MessageAttributes[HeadersAttribute].StringValue), &h))
	if h["x-message-id"] != "m-1" || h["x-replay-count"] != "1" || h["x-replayed-from"] != "pt-billing__orders_pplaced__dlq" || h["x-retry-count"] != "" || h["x-error-consumer"] != "" ||
		h["X-Custom"] != "Keep-Case" || h["x-correlation-id"] != "c-m-1" || h["traceparent"] != "00-aa-bb-01" {
		t.Fatalf("identity kept (custom headers as written), failure and retry state dropped, replay headers added: %v", h)
	}
	if lines[0] != "replayed pt-billing__orders_pplaced m-1" {
		t.Fatalf("audit lines: %v", lines)
	}
}

func TestReplayByIDTakesOnlyThoseAndReleasesTheRest(t *testing.T) {
	f := &fakeSQS{parking: threeParked()}
	rep, err := newAdmin(f, nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{MessageIDs: []string{"m-2"}})
	must(t, err)
	if strings.Join(rep.MessageIDs, ",") != "m-2" || rep.Incomplete || len(f.deleted) != 1 || len(f.parking) != 2 || len(f.hidden) != 0 {
		t.Fatalf("the others must be released, not lost: %+v hidden %v", rep, f.hidden)
	}
}

func TestACopySQSRejectsMidwayStopsTheRunAndReportsWhoGotThrough(t *testing.T) {
	f := &fakeSQS{parking: threeParked(), sendFails: 2, sendErr: errors.New("throttled")}
	rep, err := newAdmin(f, nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{})
	must(t, err)
	if strings.Join(rep.MessageIDs, ",") != "m-1" || !strings.Contains(rep.Failure, "m-2 was not accepted") || len(f.deleted) != 1 || len(f.parking) != 2 || len(f.hidden) != 0 {
		t.Fatalf("got %+v, hidden %v", rep, f.hidden)
	}
}

func TestAParkedMessageThatCouldNotBeDeletedAfterTheCopyIsReportedAsAPossibleDuplicate(t *testing.T) {
	f := &fakeSQS{parking: threeParked()[:1], delErr: errors.New("receipt handle expired")}
	rep, err := newAdmin(f, nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{})
	must(t, err)
	if len(rep.MessageIDs) != 1 || !strings.Contains(rep.Failure, "could not be removed") {
		t.Fatalf("got %+v", rep)
	}
}

func TestAReplayToAMissingSourceQueueSaysSo(t *testing.T) {
	f := &fakeSQS{parking: threeParked(), urlErr: map[string]error{"pt-billing__orders_pplaced": api("QueueDoesNotExist")}}
	_, err := newAdmin(f, nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{})
	if !errors.Is(err, polytransit.ErrResourceMissing) || !strings.Contains(err.Error(), "nowhere to replay to") {
		t.Fatalf("got %v", err)
	}
}

func TestAMessageWithoutPolyTransitHeadersIsListedAsUnreplayableAndStaysParked(t *testing.T) {
	foreign := sqstypes.Message{MessageId: aws.String("sqs-foreign"), ReceiptHandle: aws.String("rh-foreign"), Body: aws.String("x"),
		MessageAttributes: map[string]sqstypes.MessageAttributeValue{ParkedReasonAttribute: sqsStringAttr("unrecognized")}, Attributes: map[string]string{}}
	f := &fakeSQS{parking: append([]sqstypes.Message{foreign}, threeParked()[:1]...)}
	rep, err := newAdmin(f, nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{})
	must(t, err)
	if strings.Join(rep.MessageIDs, ",") != "m-1" || strings.Join(rep.Unreplayable, ",") != "sqs-foreign" || len(f.parking) != 1 {
		t.Fatalf("got %+v", rep)
	}
}

func TestAMessageParkedAfterTheRunStartedIsNotReplayedSoARunCannotLoop(t *testing.T) {
	late := parkedMsg("m-late", "fault")
	late.Attributes["SentTimestamp"] = fmt.Sprint(time.Now().Add(time.Hour).UnixMilli())
	f := &fakeSQS{parking: []sqstypes.Message{late}}
	rep, err := newAdmin(f, nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{})
	must(t, err)
	if len(rep.MessageIDs) != 0 || len(f.sent) != 0 || len(f.parking) != 1 {
		t.Fatalf("got %+v", rep)
	}
}

func TestADryRunSendsAndDeletesNothingAndReleasesWhatItReceived(t *testing.T) {
	f := &fakeSQS{parking: threeParked()}
	rep, err := newAdmin(f, nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{Limit: 2, DryRun: true})
	must(t, err)
	if !rep.DryRun || len(rep.MessageIDs) != 2 || !rep.Incomplete || len(f.sent) != 0 || len(f.deleted) != 0 || len(f.hidden) != 0 {
		t.Fatalf("got %+v", rep)
	}
}

func TestARateLimitedReplayRenewsTheHoldOfTheWholeReceivedBatch(t *testing.T) {
	f := &fakeSQS{parking: threeParked()}
	rep, err := newAdmin(f, nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{MinInterval: time.Millisecond})
	must(t, err)
	if len(rep.MessageIDs) != 3 {
		t.Fatalf("got %+v", rep)
	}
	has := func(s string) bool {
		for _, r := range f.renewed {
			if r == s {
				return true
			}
		}
		return false
	}
	if !has("rh-m-3") {
		t.Fatalf("the last message of the batch is renewed before the first is handled: %v", f.renewed)
	}
}

func TestReplayChecksItsBoundsAndAnAuditPanicLosesNothing(t *testing.T) {
	a := newAdmin(&fakeSQS{parking: threeParked()[:1]}, func(string) { panic("sink down") })
	if _, err := a.ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{Limit: 1001}); err == nil {
		t.Fatal("a limit above 1000 must be refused")
	}
	if _, err := a.ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{MinInterval: -1}); err == nil {
		t.Fatal("a negative interval must be refused")
	}
	rep, err := a.ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{})
	must(t, err)
	if len(rep.MessageIDs) != 1 {
		t.Fatalf("got %+v", rep)
	}
}

func TestTheTransportDeclaresTheFailedMessageCapabilitiesAndNoPurge(t *testing.T) {
	tr, err := New("billing", Options{})
	must(t, err)
	caps := tr.Capabilities()
	for _, c := range []polytransit.Capabilities{polytransit.CapFailedMessageInspect, polytransit.CapFailedMessageCount, polytransit.CapFailedMessageReplay} {
		if !caps.Has(c) {
			t.Fatalf("missing %s", c)
		}
	}
	if strings.Contains(strings.ToLower(caps.String()), "purge") {
		t.Fatal("purge is reserved and never offered")
	}
}

// ---- LocalStack --------------------------------------------------------------------------------------------------------

func TestLocalStackInspectCountAndReplayAParkedEvent(t *testing.T) {
	needLocalStack(t)
	contract, app := contractName(), "awapp1"
	h := &script{decide: func(polytransit.InboundMessage, int) polytransit.InboundResult {
		return polytransit.InboundResult{Disposition: polytransit.DispositionFault, Reason: "gave up"}
	}}
	_, producer, stop := transports(t, contract, app, h, nil)
	defer stop()
	ctx := context.Background()
	must(t, producer.Publish(ctx, message(contract, "poison")))
	until(t, "the consumer to see the message", 20*time.Second, func() bool { return h.count() >= 1 })
	time.Sleep(time.Second)

	a, err := NewFailedMessageAdmin(ctx, localOptions(), nil)
	must(t, err)
	var recs []polytransit.FailedMessageRecord
	until(t, "the message to be parked", 20*time.Second, func() bool {
		recs, err = a.InspectEvents(ctx, contract, app, InspectOptions{ShowPayload: true})
		return err == nil && len(recs) == 1
	})
	if *recs[0].NativeReason != "fault" || *recs[0].ConsumerApplication != app || !strings.Contains(*recs[0].Payload, "poison") || recs[0].Attempts != nil {
		t.Fatalf("got %+v", recs[0])
	}
	n, err := a.CountEvents(ctx, contract, app)
	must(t, err)
	if n.Exact || n.Method != "sqs-approximate" {
		t.Fatalf("got %+v", n)
	}
	h.decide = func(polytransit.InboundMessage, int) polytransit.InboundResult { return ack() }
	var rep ReplayReport
	until(t, "the message to be visible again", 40*time.Second, func() bool {
		rep, err = a.ReplayEvents(ctx, contract, app, ReplayOptions{})
		return err == nil && len(rep.MessageIDs) == 1
	})
	if rep.Failure != "" {
		t.Fatalf("got %+v", rep)
	}
	until(t, "the replayed message to be handled again under the same id", 20*time.Second, func() bool { return h.count() >= 2 })
	seen := h.all()
	if seen[1].Headers["x-replay-count"] != "1" || seen[0].Headers["x-message-id"] != seen[1].Headers["x-message-id"] {
		t.Fatalf("the replay keeps the id and counts itself: %v", seen[1].Headers)
	}
}
