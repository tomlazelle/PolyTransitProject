package azureservicebus

// The failed-message admin against fakes of the SDK's receiver and sender (no broker), then against the Service Bus emulator
// (needEmulator): see docs/failed-messages-design.md.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

const dummyCS = "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=s;UseDevelopmentEmulator=true;"

func ptr[T any](v T) *T { return &v }

type fakeReceiver struct {
	mu        sync.Mutex
	msgs      []*azservicebus.ReceivedMessage
	locked    map[int64]bool
	cursor    int
	completed []int64
	abandoned []int64
	peekErr   error
	failDone  bool // CompleteMessage fails (lock lost)
	receives  int
	failAfter int // the receive after this many fails with a link error (0: never)
}

func (r *fakeReceiver) PeekMessages(_ context.Context, n int, _ *azservicebus.PeekMessagesOptions) ([]*azservicebus.ReceivedMessage, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.peekErr != nil {
		return nil, r.peekErr
	}
	end := min(r.cursor+n, len(r.msgs))
	out := append([]*azservicebus.ReceivedMessage(nil), r.msgs[r.cursor:end]...)
	r.cursor = end
	return out, nil
}

func (r *fakeReceiver) ReceiveMessages(_ context.Context, n int, _ *azservicebus.ReceiveMessagesOptions) ([]*azservicebus.ReceivedMessage, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.receives++
	if r.failAfter > 0 && r.receives > r.failAfter {
		return nil, errors.New("link detached")
	}
	if r.locked == nil {
		r.locked = map[int64]bool{}
	}
	var out []*azservicebus.ReceivedMessage
	for _, m := range r.msgs {
		if len(out) == n {
			break
		}
		if !r.locked[*m.SequenceNumber] {
			r.locked[*m.SequenceNumber] = true
			out = append(out, m)
		}
	}
	if len(out) == 0 {
		return nil, context.DeadlineExceeded
	}
	return out, nil
}

func (r *fakeReceiver) CompleteMessage(_ context.Context, m *azservicebus.ReceivedMessage, _ *azservicebus.CompleteMessageOptions) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failDone {
		return errors.New("lock lost")
	}
	r.completed = append(r.completed, *m.SequenceNumber)
	for i, x := range r.msgs {
		if x == m {
			r.msgs = append(r.msgs[:i], r.msgs[i+1:]...)
			break
		}
	}
	return nil
}

func (r *fakeReceiver) AbandonMessage(_ context.Context, m *azservicebus.ReceivedMessage, _ *azservicebus.AbandonMessageOptions) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.abandoned = append(r.abandoned, *m.SequenceNumber)
	delete(r.locked, *m.SequenceNumber)
	return nil
}

func (r *fakeReceiver) Close(context.Context) error { return nil }

type fakeSender struct {
	sent   []*azservicebus.Message
	failAt int // 1-based send that fails (0: none)
	err    error
}

func (s *fakeSender) SendMessage(_ context.Context, m *azservicebus.Message, _ *azservicebus.SendMessageOptions) error {
	if s.failAt > 0 && len(s.sent)+1 == s.failAt {
		s.failAt = -1
		return s.err
	}
	s.sent = append(s.sent, m)
	return nil
}

func (s *fakeSender) Close(context.Context) error { return nil }

type fakeConn struct {
	recv        *fakeReceiver
	send        *fakeSender
	recvErr     error
	dead, trans int
	countErr    error
	notFound    bool
}

func (c *fakeConn) deadLetterReceiver(string, string) (receiverAPI, error) {
	if c.recvErr != nil {
		return nil, c.recvErr
	}
	return c.recv, nil
}
func (c *fakeConn) sender(string) (senderAPI, error) { return c.send, nil }
func (c *fakeConn) counts(context.Context, string, string) (int, int, bool, error) {
	return c.dead, c.trans, !c.notFound, c.countErr
}
func (c *fakeConn) close(context.Context) {}

func parked(id string, seq int64, reason string) *azservicebus.ReceivedMessage {
	return &azservicebus.ReceivedMessage{
		MessageID: "broker-" + id, SequenceNumber: ptr(seq), Body: []byte(`{"n":` + fmt.Sprint(seq) + `}`), DeliveryCount: 3,
		DeadLetterReason: ptr(reason), DeadLetterErrorDescription: ptr(reason + "; x-error-consumer=billing"),
		ApplicationProperties: map[string]any{"x-message-id": id, "x-message-type": "orders.placed", "x-contract-version": "1.0.0", "x-source": "shop",
			"x-error-consumer": "billing", "x-error-timestamp": "2026-12-14T10:11:12Z", "x-retry-count": "2", "x-retry-reason": "boom", "x-correlation-id": "c-" + id, "traceparent": "00-aa-bb-01",
			"x-target-application": "billing"},
	}
}

func three() []*azservicebus.ReceivedMessage {
	return []*azservicebus.ReceivedMessage{parked("m-1", 1, "fault"), parked("m-2", 2, "fault"), parked("m-3", 3, "fault")}
}

func newAdmin(conn *fakeConn, audit func(string)) *FailedMessageAdmin {
	return &FailedMessageAdmin{open: func() (connection, error) { return conn, nil }, useAPI: true, timeout: time.Second, audit: audit}
}

func rig(msgs []*azservicebus.ReceivedMessage) *fakeConn {
	return &fakeConn{recv: &fakeReceiver{msgs: msgs}, send: &fakeSender{}}
}

func TestInspectMapsADeadLetteredMessageAndInventsNothing(t *testing.T) {
	recs, err := newAdmin(rig(three()), nil).InspectEvents(context.Background(), "orders.placed", "billing", InspectOptions{})
	must(t, err)
	r := recs[0]
	if len(recs) != 3 || *r.MessageID != "m-1" || *r.Contract != "orders.placed" || *r.ConsumerApplication != "billing" || *r.NativeReason != "fault" {
		t.Fatalf("unexpected record: %+v", r)
	}
	if *r.FailureStage != polytransit.StageConsumerProcessing || *r.Attempts != 3 || *r.LastFailedAt != "2026-12-14T10:11:12.000Z" {
		t.Fatalf("stage, attempts (retry count + 1) and the failure time must come from the headers: %+v", r)
	}
	if r.FirstFailedAt != nil || r.Payload != nil || r.OriginalDestination != "orders.placed/Subscriptions/billing" || r.NativeAddress != "orders.placed/Subscriptions/billing/$deadletterqueue" {
		t.Fatalf("absent means nil, and the payload only when asked: %+v", r)
	}
	shown, _ := newAdmin(rig(three()), nil).InspectEvents(context.Background(), "orders.placed", "billing", InspectOptions{Limit: 1, ShowPayload: true})
	if len(shown) != 1 || *shown[0].Payload != `{"n":1}` {
		t.Fatalf("the payload was asked for: %+v", shown)
	}
}

func TestInspectReadsTheDiagnosticsThePythonAdapterPutsInTheDescription(t *testing.T) {
	m := parked("m-1", 1, "invalid")
	m.ApplicationProperties = map[string]any{"x-message-id": "m-1"}
	m.DeadLetterErrorDescription = ptr(`invalid; x-invalid-consumer=billing; x-invalid-timestamp=2026-12-14T10:00:00Z; x-invalid-errors=[{"path":"$.n","message":"secret 42"}]`)
	recs, err := newAdmin(rig([]*azservicebus.ReceivedMessage{m}), nil).InspectEvents(context.Background(), "orders.placed", "billing", InspectOptions{})
	must(t, err)
	r := recs[0]
	if *r.ConsumerApplication != "billing" || *r.FailureStage != polytransit.StageValidation || *r.LastFailedAt != "2026-12-14T10:00:00.000Z" {
		t.Fatalf("description pairs must be read: %+v", r)
	}
	if *r.Diagnostics != `[{"path":"$.n"}]` {
		t.Fatalf("without the payload only the failing paths are shown, got %s", *r.Diagnostics)
	}
}

func TestInspectChecksItsArguments(t *testing.T) {
	a := newAdmin(rig(nil), nil)
	if _, err := a.InspectEvents(context.Background(), "orders.placed", "billing", InspectOptions{Limit: 5000}); err == nil {
		t.Fatal("a limit above 1000 must be refused")
	}
	if _, err := a.InspectEvents(context.Background(), "orders.placed", "billing", InspectOptions{Source: "bogus"}); err == nil {
		t.Fatal("an unknown source must be refused")
	}
	_, err := a.InspectEvents(context.Background(), "orders.placed", "billing", InspectOptions{Source: TransferDeadLetter})
	if !errors.Is(err, polytransit.ErrUnsupportedCapability) || !strings.Contains(err.Error(), "transfer") {
		t.Fatalf("the transfer dead-letter queue is refused explicitly, got %v", err)
	}
}

func TestAMissingRoleIsAnUnsupportedCapabilityButABadCredentialIsNot(t *testing.T) {
	c := rig(three())
	c.recv.peekErr = errors.New("amqp: unauthorized-access: the claim is missing")
	_, err := newAdmin(c, nil).InspectEvents(context.Background(), "orders.placed", "billing", InspectOptions{})
	if !errors.Is(err, polytransit.ErrUnsupportedCapability) || !strings.Contains(err.Error(), "Data Receiver") {
		t.Fatalf("a refused receive names the role, got %v", err)
	}
	c.recv.peekErr = errors.New("401 unauthorized: InvalidSignature: the token has an invalid signature")
	_, err = newAdmin(c, nil).InspectEvents(context.Background(), "orders.placed", "billing", InspectOptions{})
	if err == nil || errors.Is(err, polytransit.ErrUnsupportedCapability) || !strings.Contains(err.Error(), "InvalidSignature") {
		t.Fatalf("a wrong credential surfaces as itself, got %v", err)
	}
}

func TestAMissingEntityIsAResourceMissingError(t *testing.T) {
	c := rig(nil)
	c.recv.peekErr = errors.New("amqp:not-found: no such entity")
	_, err := newAdmin(c, nil).InspectEvents(context.Background(), "orders.placed", "billing", InspectOptions{})
	if !errors.Is(err, polytransit.ErrResourceMissing) {
		t.Fatalf("got %v", err)
	}
}

func TestCountIsExactFromTheManagementAPIAndExactByPeekWithoutIt(t *testing.T) {
	c := rig(three())
	c.dead, c.trans = 7, 2
	n, err := newAdmin(c, nil).CountEvents(context.Background(), "orders.placed", "billing", DeadLetter)
	must(t, err)
	if n != (polytransit.FailedMessageCount{Count: 7, Exact: true, Method: "management-api"}) {
		t.Fatalf("got %+v", n)
	}
	if n, _ = newAdmin(c, nil).CountEvents(context.Background(), "orders.placed", "billing", TransferDeadLetter); n.Count != 2 {
		t.Fatalf("the transfer dead-letter count comes from the management API: %+v", n)
	}
	a := newAdmin(rig(three()), nil)
	a.useAPI = false
	n, err = a.CountCommands(context.Background(), "billing", "orders.charge", DeadLetter)
	must(t, err)
	if n != (polytransit.FailedMessageCount{Count: 3, Exact: true, Method: "peek"}) {
		t.Fatalf("got %+v", n)
	}
	if _, err = a.CountCommands(context.Background(), "billing", "orders.charge", TransferDeadLetter); !errors.Is(err, polytransit.ErrUnsupportedCapability) {
		t.Fatalf("peeking the transfer queue is refused, got %v", err)
	}
	c.notFound = true
	if _, err = newAdmin(c, nil).CountEvents(context.Background(), "orders.placed", "billing", DeadLetter); !errors.Is(err, polytransit.ErrResourceMissing) {
		t.Fatalf("a missing entity, got %v", err)
	}
}

func TestReplaySendsACopyToTheFailingApplicationThenSettlesTheOriginal(t *testing.T) {
	var lines []string
	c := rig(three())
	rep, err := newAdmin(c, func(s string) { lines = append(lines, s) }).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{Limit: 2})
	must(t, err)
	if strings.Join(rep.MessageIDs, ",") != "m-1,m-2" || rep.Failure != "" || !rep.Incomplete {
		t.Fatalf("limit 2 of 3 replays two and reports more remain: %+v", rep)
	}
	if len(c.recv.completed) != 2 || len(c.send.sent) != 2 {
		t.Fatalf("each accepted copy settles its original: %v, %d sent", c.recv.completed, len(c.send.sent))
	}
	p := c.send.sent[0].ApplicationProperties
	if p["x-message-id"] != "m-1" || p["x-target-application"] != "billing" || p["x-replay-count"] != "1" || p["x-replayed-from"] != "orders.placed/Subscriptions/billing/$deadletterqueue" ||
		p["x-retry-count"] != nil || p["x-error-consumer"] != nil || p["x-correlation-id"] != "c-m-1" || p["traceparent"] != "00-aa-bb-01" {
		t.Fatalf("identity kept, failure and retry state dropped, replay headers added: %v", p)
	}
	if *c.send.sent[0].MessageID == "broker-m-1" || *c.send.sent[0].MessageID == "" {
		t.Fatal("the broker message id is fresh (duplicate detection must not drop the copy)")
	}
	if lines[0] != "replayed orders.placed/Subscriptions/billing m-1" {
		t.Fatalf("audit lines: %v", lines)
	}
}

func TestReplayByIDTakesOnlyThoseAndReleasesTheRest(t *testing.T) {
	c := rig(three())
	rep, err := newAdmin(c, nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{MessageIDs: []string{"m-2"}})
	must(t, err)
	if strings.Join(rep.MessageIDs, ",") != "m-2" || rep.Incomplete {
		t.Fatalf("got %+v", rep)
	}
	if len(c.recv.abandoned) != 2 || len(c.recv.msgs) != 2 {
		t.Fatalf("the others must be released, not lost: abandoned %v, left %d", c.recv.abandoned, len(c.recv.msgs))
	}
}

func TestACopyTheBrokerRejectsMidwayStopsTheRunLeavesTheOriginalAndReportsWhoGotThrough(t *testing.T) {
	c := rig(three())
	c.send.failAt, c.send.err = 2, errors.New("broker said no")
	rep, err := newAdmin(c, nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{Limit: 10})
	must(t, err)
	if strings.Join(rep.MessageIDs, ",") != "m-1" || !strings.Contains(rep.Failure, "m-2 was not accepted") || rep.Incomplete {
		t.Fatalf("got %+v", rep)
	}
	if len(c.recv.completed) != 1 || len(c.recv.abandoned) != 2 {
		t.Fatalf("only the accepted copy's original is settled and the rest are released: completed %v abandoned %v", c.recv.completed, c.recv.abandoned)
	}
}

func TestALockLostAfterTheCopyWasAcceptedIsReportedAsAPossibleDuplicate(t *testing.T) {
	c := rig(three()[:1])
	c.recv.failDone = true
	rep, err := newAdmin(c, nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{})
	must(t, err)
	if len(rep.MessageIDs) != 1 || !strings.Contains(rep.Failure, "accepted but the original could not be removed") {
		t.Fatalf("got %+v", rep)
	}
}

func TestAReplayToAMissingDestinationSaysSoAndLeavesNothingLocked(t *testing.T) {
	c := rig(three())
	c.send.failAt, c.send.err = 1, errors.New("amqp:not-found: gone")
	_, err := newAdmin(c, nil).ReplayCommands(context.Background(), "billing", "orders.charge", ReplayOptions{})
	if !errors.Is(err, polytransit.ErrResourceMissing) || !strings.Contains(err.Error(), "nowhere to replay to") {
		t.Fatalf("got %v", err)
	}
	if len(c.recv.abandoned) != 3 {
		t.Fatalf("nothing stays locked, abandoned %v", c.recv.abandoned)
	}
}

func TestARefusalAfterSomeCopiesIsAReportNotAnErrorSoTheCallerLearnsWhoGotThrough(t *testing.T) {
	c := rig(three())
	c.send.failAt, c.send.err = 2, errors.New("amqp: unauthorized-access")
	rep, err := newAdmin(c, nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{})
	must(t, err)
	if strings.Join(rep.MessageIDs, ",") != "m-1" || !strings.Contains(rep.Failure, "replay stopped after 1") && !strings.Contains(rep.Failure, "stopped after 1") {
		t.Fatalf("got %+v", rep)
	}
}

func TestADryRunPeeksChangesNothingAndReportsIncompleteByTheRealRunsRule(t *testing.T) {
	c := rig(three())
	rep, err := newAdmin(c, nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{Limit: 2, DryRun: true})
	must(t, err)
	if !rep.DryRun || strings.Join(rep.MessageIDs, ",") != "m-1,m-2" || !rep.Incomplete || len(c.send.sent) != 0 || len(c.recv.completed) != 0 || len(c.recv.locked) != 0 {
		t.Fatalf("a dry run sends, settles and locks nothing: %+v", rep)
	}
	many := make([]*azservicebus.ReceivedMessage, 1200)
	for i := range many {
		many[i] = parked(fmt.Sprintf("m-%d", i+1), int64(i+1), "fault")
	}
	far, err := newAdmin(rig(many), nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{MessageIDs: []string{"m-1100"}, DryRun: true})
	must(t, err)
	if len(far.MessageIDs) != 0 || !far.Incomplete {
		t.Fatalf("beyond the 1000-message reach of a real run a dry run reports incomplete too: %+v", far)
	}
}

func TestReplayChecksItsBounds(t *testing.T) {
	a := newAdmin(rig(nil), nil)
	if _, err := a.ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{Limit: 1001}); err == nil {
		t.Fatal("a limit above 1000 must be refused")
	}
	if _, err := a.ReplayEvents(context.Background(), "", "billing", ReplayOptions{}); err == nil {
		t.Fatal("a contract is required")
	}
}

func TestAnAuditSinkThatPanicsLosesNothing(t *testing.T) {
	c := rig(three()[:1])
	rep, err := newAdmin(c, func(string) { panic("sink down") }).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{})
	must(t, err)
	if len(rep.MessageIDs) != 1 || len(c.recv.completed) != 1 {
		t.Fatalf("got %+v", rep)
	}
}

func TestTheTransportDeclaresTheFailedMessageCapabilitiesAndNoPurge(t *testing.T) {
	tr, err := New("billing", Options{ConnectionString: dummyCS})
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

func TestNewFailedMessageAdminValidatesItsOptions(t *testing.T) {
	if _, err := NewFailedMessageAdmin(Options{}, nil); err == nil {
		t.Fatal("a connection is required")
	}
	if _, err := NewFailedMessageAdmin(Options{ConnectionString: "x", FullyQualifiedNamespace: "y"}, nil); err == nil {
		t.Fatal("exactly one of the two")
	}
	if _, err := NewFailedMessageAdmin(Options{ConnectionString: dummyCS}, nil); err != nil {
		t.Fatal(err)
	}
}

// ---- the emulator ------------------------------------------------------------------------------------------------------

// deadLetterOne makes the consumer fault on a message of the event contract so it ends up in the subscription's dead-letter queue.
func deadLetterOne(t *testing.T, topic, app, text string) {
	t.Helper()
	h := &script{decide: func(polytransit.InboundMessage, int) polytransit.InboundResult {
		return polytransit.InboundResult{Disposition: polytransit.DispositionFault, Reason: "boom"}
	}}
	_, producer, stop := transports(t, topic, app, h, nil)
	defer stop()
	must(t, producer.Publish(context.Background(), message(topic, text)))
	until(t, "the message to be dead-lettered", 20*time.Second, func() bool { return h.count() >= 1 })
	time.Sleep(time.Second)
}

func emulatorAdmin(t *testing.T) *FailedMessageAdmin {
	t.Helper()
	a, err := NewFailedMessageAdmin(emulatorOptions(), nil)
	must(t, err)
	return a
}

func TestEmulatorInspectCountAndReplayADeadLetteredEvent(t *testing.T) {
	needEmulator(t)
	topic := nextTopic(t)
	deadLetterOne(t, topic, "azapp1", "poison")
	a := emulatorAdmin(t)
	a.useAPI = false // the emulator has no management API
	ctx := context.Background()
	recs, err := a.InspectEvents(ctx, topic, "azapp1", InspectOptions{ShowPayload: true})
	must(t, err)
	if len(recs) != 1 || *recs[0].NativeReason != "fault" || *recs[0].ConsumerApplication != "azapp1" || !strings.Contains(*recs[0].Payload, "poison") {
		t.Fatalf("got %+v", recs)
	}
	again, err := a.InspectEvents(ctx, topic, "azapp1", InspectOptions{})
	must(t, err)
	if len(again) != 1 {
		t.Fatal("inspecting twice shows the same message: it is read-only")
	}
	n, err := a.CountEvents(ctx, topic, "azapp1", DeadLetter)
	must(t, err)
	if n.Count != 1 || n.Method != "peek" {
		t.Fatalf("got %+v", n)
	}
	rep, err := a.ReplayEvents(ctx, topic, "azapp1", ReplayOptions{})
	must(t, err)
	if len(rep.MessageIDs) != 1 || rep.Failure != "" {
		t.Fatalf("got %+v", rep)
	}
	if n, _ = a.CountEvents(ctx, topic, "azapp1", DeadLetter); n.Count != 0 {
		t.Fatalf("the dead-letter queue is empty after the replay: %+v", n)
	}
}

func TestAnOrdinaryErrorAfterSomeCopiesIsAReportNotAnErrorSoTheCallerLearnsWhoGotThrough(t *testing.T) {
	msgs := make([]*azservicebus.ReceivedMessage, 15)
	for i := range msgs {
		msgs[i] = parked(fmt.Sprintf("m-%d", i+1), int64(i+1), "fault")
	}
	c := rig(msgs)
	c.recv.failAfter = 1
	rep, err := newAdmin(c, nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{Limit: 15})
	must(t, err)
	if len(rep.MessageIDs) != 10 || !strings.Contains(rep.Failure, "stopped after 10") || len(c.recv.completed) != 10 {
		t.Fatalf("the first page was replayed and removed, so the caller must be told: %+v", rep)
	}
}

func TestReplayOfAnEmptyDeadLetterQueueReturnsAnEmptyCompleteReport(t *testing.T) {
	rep, err := newAdmin(rig(nil), nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{})
	must(t, err)
	if len(rep.MessageIDs) != 0 || rep.Incomplete || rep.Failure != "" {
		t.Fatalf("got %+v", rep)
	}
}

func TestACopyDropsRetryAndReplayStateWhateverTheCaseOfTheKey(t *testing.T) {
	m := parked("m-1", 1, "fault")
	m.ApplicationProperties["X-Retry-Count"] = "9"
	m.ApplicationProperties["X-Replay-Count"] = "2"
	delete(m.ApplicationProperties, "x-retry-count")
	p := BuildCopy(m, "billing", "orders.placed/Subscriptions/billing", time.Unix(0, 0)).ApplicationProperties
	if p["X-Retry-Count"] != nil || p["X-Replay-Count"] != nil || p["x-replay-count"] != "3" {
		t.Fatalf("got %v", p)
	}
}

func TestADryRunWithNamedIDsIsCompleteLikeARealRun(t *testing.T) {
	a, b := parked("m-1", 1, "fault"), parked("m-1", 2, "fault")
	rep, err := newAdmin(rig([]*azservicebus.ReceivedMessage{a, b}), nil).ReplayEvents(context.Background(), "orders.placed", "billing", ReplayOptions{MessageIDs: []string{"m-1"}, DryRun: true})
	must(t, err)
	if rep.Incomplete {
		t.Fatalf("got %+v", rep)
	}
}
