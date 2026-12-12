package polytransit

// Scheduling abstraction (PT-640): provider substitution, input validation, lifecycle, capability checks, fake semantics, wire-contract parity.

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"testing"
	"time"
)

const schedName = "orders.order-cancelled"
const schedSchema = `{"type":"object","required":["orderId"],"properties":{"orderId":{"type":"string"}},"additionalProperties":false}`

var schedDue = time.Date(2031, 5, 6, 7, 8, 9, 123_000_000, time.UTC)

func newTestScheduler(t *testing.T, provider ScheduleProvider) *Scheduler {
	t.Helper()
	s, err := NewScheduler(SchedulerConfig{Provider: provider, Schemas: map[string][]byte{schedName + ":1.0": []byte(schedSchema)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Events(schedName + ":1.0"); err != nil {
		t.Fatal(err)
	}
	if err := s.Commands(schedName + ":1.0"); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}

func startedFake(t *testing.T) (*Scheduler, *FakeScheduleProvider) {
	f := NewFakeScheduleProvider()
	return newTestScheduler(t, f), f
}

func schedOrder(id string) map[string]string { return map[string]string{"orderId": id} }

func TestScheduleWireValuesMatchTheGatewayOpenAPI(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "dotnet", "src", "PolyTransit.SchedulingGateway", "openapi.v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Components struct {
			Schemas map[string]struct {
				Enum       []string `json:"enum"`
				Pattern    string   `json:"pattern"`
				Properties map[string]struct {
					Enum []string `json:"enum"`
				} `json:"properties"`
			} `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	s := doc.Components.Schemas
	strs := func(n int, f func(i int) string) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = f(i)
		}
		return out
	}
	eq := func(name string, got, want []string) {
		if len(got) != len(want) {
			t.Fatalf("%s: got %v, want %v", name, got, want)
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("%s: got %v, want %v", name, got, want)
			}
		}
	}
	eq("status", strs(len(ScheduleStatuses), func(i int) string { return string(ScheduleStatuses[i]) }), s["Status"].Enum)
	eq("kind", strs(len(ScheduleKinds), func(i int) string { return string(ScheduleKinds[i]) }), s["Schedule"].Properties["kind"].Enum)
	eq("create", strs(len(CreateOutcomes), func(i int) string { return string(CreateOutcomes[i]) }), s["CreateResult"].Properties["outcome"].Enum)
	in := func(name string, set []string, values ...string) {
		for _, v := range values {
			ok := false
			for _, x := range set {
				ok = ok || x == v
			}
			if !ok {
				t.Fatalf("%s: %q is not a known wire value %v", name, v, set)
			}
		}
	}
	cancel := strs(len(CancelOutcomes), func(i int) string { return string(CancelOutcomes[i]) })
	in("cancel", cancel, s["CancelResult"].Properties["outcome"].Enum...)
	in("cancel", cancel, "tooLate", "notFound")
	in("reschedule", strs(len(RescheduleOutcomes), func(i int) string { return string(RescheduleOutcomes[i]) }), s["RescheduleResult"].Properties["outcome"].Enum...)
	if !regexp.MustCompile(s["Instant"].Pattern).MatchString(FormatInstant(schedDue)) {
		t.Fatal("FormatInstant does not match the OpenAPI instant pattern")
	}
}

func TestInstants(t *testing.T) {
	if got := FormatInstant(schedDue); got != "2031-05-06T07:08:09.123Z" {
		t.Fatal(got)
	}
	if got := FormatInstant(schedDue.Add(time.Microsecond)); got != "2031-05-06T07:08:09.124Z" {
		t.Fatalf("sub-millisecond must round up, never early: %s", got)
	}
	if got := FormatInstant(schedDue.In(time.FixedZone("x", 7200))); got != "2031-05-06T07:08:09.123Z" {
		t.Fatal(got)
	}
	for in, want := range map[string]time.Time{
		"2031-05-06T07:08:09.123Z": schedDue, "2031-05-06T07:08:09+00:00": schedDue.Add(-123 * time.Millisecond), "2031-05-06T07:08:09.1231Z": schedDue.Add(time.Millisecond),
	} {
		got, err := ParseInstant(in)
		if err != nil || !got.Equal(want) {
			t.Fatalf("%s: %v %v", in, got, err)
		}
	}
	for _, bad := range []string{"2031-05-06T07:08:09", "2031-05-06T07:08:09+02:00", "2031-05-06", "soon", "", "2030-02-31T00:00:00Z", "٢٠٣٠-01-01T00:00:00Z"} {
		if _, err := ParseInstant(bad); err == nil {
			t.Fatalf("%q must be rejected", bad)
		}
	}
}

func TestScheduleIDs(t *testing.T) {
	if !regexp.MustCompile(`^sch_[0-9a-f]{32}$`).MatchString(string(NewScheduleID())) {
		t.Fatal("minted id shape")
	}
	if _, err := ParseScheduleID("a.b_c:d-1"); err != nil {
		t.Fatal(err)
	}
	long := make([]byte, 129)
	for i := range long {
		long[i] = 'x'
	}
	for _, bad := range []string{"", "has space", "slash/inside", "ünï", string(long), "a\nb"} {
		if _, err := ParseScheduleID(bad); err == nil {
			t.Fatalf("%q must be rejected", bad)
		}
	}
}

func TestScheduleEventReachesTheProviderAsValidatedJSON(t *testing.T) {
	s, f := startedFake(t)
	r, err := s.ScheduleEvent(context.Background(), schedName, schedOrder("o-1"), schedDue, WithScheduleCorrelationID("c-1"), WithScheduleCausationID("m-1"))
	if err != nil {
		t.Fatal(err)
	}
	if r.Outcome != CreateCreated || r.Status != StatusScheduled || !r.DueAtUTC.Equal(schedDue) {
		t.Fatalf("%+v", r)
	}
	req := f.Requests()[0]
	if req.Kind != KindEvent || req.Contract != schedName || req.ContractVersion != "1.0" || string(req.Payload) != `{"orderId":"o-1"}` || req.CorrelationID != "c-1" || req.CausationID != "m-1" || req.Endpoint != "" {
		t.Fatalf("%+v", req)
	}
}

func TestScheduleCommandCarriesTheEndpoint(t *testing.T) {
	s, f := startedFake(t)
	if _, err := s.ScheduleCommand(context.Background(), schedName, "billing", schedOrder("o"), schedDue); err != nil {
		t.Fatal(err)
	}
	if req := f.Requests()[0]; req.Kind != KindCommand || req.Endpoint != "billing" {
		t.Fatalf("%+v", req)
	}
}

func TestInvalidInputIsRejectedBeforeTheProviderIsCalled(t *testing.T) {
	s, f := startedFake(t)
	ctx := context.Background()
	var cve *ContractValidationError
	if _, err := s.ScheduleEvent(ctx, schedName, map[string]int{"orderId": 5}, schedDue); !errors.As(err, &cve) {
		t.Fatalf("want ContractValidationError, got %v", err)
	}
	for name, payload := range map[string]any{"nan": map[string]float64{"orderId": nan()}, "chan": make(chan int), "func": func() {}} {
		if _, err := s.ScheduleEvent(ctx, schedName, payload, schedDue); err == nil || errors.As(err, &cve) {
			t.Fatalf("%s: want a serialization error, got %v", name, err)
		}
	}
	if _, err := s.ScheduleEvent(ctx, schedName, schedOrder("o"), time.Time{}); err == nil {
		t.Fatal("the zero time must be refused")
	}
	for _, e := range []string{"", "has space", "-leading", "a/b"} {
		if _, err := s.ScheduleCommand(ctx, schedName, e, schedOrder("o"), schedDue); err == nil {
			t.Fatalf("endpoint %q must be refused", e)
		}
	}
	for _, k := range []string{string(make([]byte, 201)), "bad\nkey"} {
		if _, err := s.ScheduleEvent(ctx, schedName, schedOrder("o"), schedDue, WithIdempotencyKey(k)); err == nil {
			t.Fatalf("key %q must be refused", k)
		}
	}
	if _, err := s.ScheduleEvent(ctx, "orders.other", schedOrder("o"), schedDue); err == nil {
		t.Fatal("an undeclared contract must be refused")
	}
	if _, err := s.GetStatus(ctx, "bad id"); err == nil {
		t.Fatal("a bad id must be refused")
	}
	if len(f.Requests()) != 0 {
		t.Fatal("the provider must not have been called")
	}
}

func nan() float64 { var z float64; return z / z }

func TestSchedulerDeclarationRules(t *testing.T) {
	f := NewFakeScheduleProvider()
	s, _ := NewScheduler(SchedulerConfig{Provider: f})
	if err := s.Events(schedName + ":1.0"); err != nil {
		t.Fatal(err)
	}
	if err := s.Events(schedName + ":2.0"); err == nil {
		t.Fatal("a second version must be refused")
	}
	if err := s.Commands(schedName+":1.0", Unvalidated()); err == nil {
		t.Fatal("declaring with and without validation must be refused")
	}
	if _, err := NewScheduler(SchedulerConfig{}); err == nil {
		t.Fatal("a provider is required")
	}
	s2, _ := startedFake(t)
	if err := s2.Events("orders.other:1.0"); err == nil {
		t.Fatal("declaring after Start must be refused")
	}
}

func TestIdempotency(t *testing.T) {
	s, f := startedFake(t)
	ctx := context.Background()
	first, _ := s.ScheduleEvent(ctx, schedName, schedOrder("o-1"), schedDue, WithIdempotencyKey("k"))
	again, err := s.ScheduleEvent(ctx, schedName, schedOrder("o-1"), schedDue, WithIdempotencyKey("k"))
	if err != nil || again.Outcome != CreateAlreadyExists || again.ID != first.ID || again.MessageID != first.MessageID || len(f.Requests()) != 1 {
		t.Fatalf("%+v %v", again, err)
	}
	var conflict *ScheduleConflictError
	if _, err := s.ScheduleEvent(ctx, schedName, schedOrder("o-2"), schedDue, WithIdempotencyKey("k")); !errors.As(err, &conflict) || !errors.Is(err, ErrScheduling) {
		t.Fatalf("different payload must conflict: %v", err)
	}
	if _, err := s.ScheduleEvent(ctx, schedName, schedOrder("o-1"), schedDue.Add(time.Second), WithIdempotencyKey("k")); !errors.As(err, &conflict) {
		t.Fatalf("different due time must conflict: %v", err)
	}
}

func TestStatusNeverContainsThePayloadAndUnknownIsNil(t *testing.T) {
	s, _ := startedFake(t)
	ctx := context.Background()
	r, _ := s.ScheduleEvent(ctx, schedName, schedOrder("secret"), schedDue)
	info, err := s.GetStatus(ctx, string(r.ID))
	if err != nil || info == nil || info.Status != StatusScheduled || info.MessageID != r.MessageID {
		t.Fatalf("%+v %v", info, err)
	}
	if b, _ := json.Marshal(info); regexp.MustCompile("secret").Match(b) {
		t.Fatal("the payload leaked into the status")
	}
	if info, err := s.GetStatus(ctx, "sch_"+string(make([]byte, 0))+"0000000000000000000000000000000a"); info != nil || err != nil {
		t.Fatalf("unknown must be (nil, nil): %v %v", info, err)
	}
}

func TestCancelOutcomes(t *testing.T) {
	s, f := startedFake(t)
	ctx := context.Background()
	a, _ := s.ScheduleEvent(ctx, schedName, schedOrder("a"), schedDue)
	for _, want := range []CancelOutcome{CancelCancelled, CancelAlreadyCancelled} {
		if got, _ := s.Cancel(ctx, string(a.ID)); got != want {
			t.Fatalf("got %s want %s", got, want)
		}
	}
	b, _ := s.ScheduleEvent(ctx, schedName, schedOrder("b"), schedDue)
	_ = f.BeginDispatch(string(b.ID))
	if got, _ := s.Cancel(ctx, string(b.ID)); got != CancelTooLate {
		t.Fatal(got)
	}
	_ = f.CompleteDispatch(string(b.ID))
	if got, _ := s.Cancel(ctx, string(b.ID)); got != CancelTooLate {
		t.Fatal(got)
	}
	if got, _ := s.Cancel(ctx, "missing"); got != CancelNotFound {
		t.Fatal(got)
	}
}

func TestRescheduleOutcomes(t *testing.T) {
	s, f := startedFake(t)
	ctx := context.Background()
	a, _ := s.ScheduleEvent(ctx, schedName, schedOrder("a"), schedDue)
	later := schedDue.Add(time.Hour)
	if r, _ := s.Reschedule(ctx, string(a.ID), later); r.Outcome != RescheduleRescheduled || !r.DueAtUTC.Equal(later) {
		t.Fatalf("%+v", r)
	}
	if info, _ := s.GetStatus(ctx, string(a.ID)); !info.DueAtUTC.Equal(later) {
		t.Fatal("the new due time must be stored")
	}
	if _, err := s.Reschedule(ctx, string(a.ID), time.Time{}); err == nil {
		t.Fatal("the zero time must be refused")
	}
	_ = f.BeginDispatch(string(a.ID))
	if r, _ := s.Reschedule(ctx, string(a.ID), later); r.Outcome != RescheduleTooLate {
		t.Fatal(r.Outcome)
	}
	c, _ := s.ScheduleEvent(ctx, schedName, schedOrder("c"), schedDue)
	_, _ = s.Cancel(ctx, string(c.ID))
	if r, _ := s.Reschedule(ctx, string(c.ID), later); r.Outcome != RescheduleCancelled {
		t.Fatal(r.Outcome)
	}
	if r, _ := s.Reschedule(ctx, "missing", later); r.Outcome != RescheduleNotFound {
		t.Fatal(r.Outcome)
	}
}

func TestStatusTracksDispatchAndFailure(t *testing.T) {
	s, f := startedFake(t)
	ctx := context.Background()
	r, _ := s.ScheduleEvent(ctx, schedName, schedOrder("a"), schedDue)
	id := string(r.ID)
	_ = f.BeginDispatch(id)
	_ = f.FailDispatch(id, "broker nacked", false)
	if info, _ := s.GetStatus(ctx, id); info.Status != StatusScheduled || info.Attempts != 1 || info.LastError != "broker nacked" {
		t.Fatalf("%+v", info)
	}
	_ = f.BeginDispatch(id)
	_ = f.CompleteDispatch(id)
	if info, _ := s.GetStatus(ctx, id); info.Status != StatusDispatched || info.DispatchedAtUTC == nil {
		t.Fatalf("%+v", info)
	}
	r2, _ := s.ScheduleEvent(ctx, schedName, schedOrder("b"), schedDue)
	_ = f.BeginDispatch(string(r2.ID))
	_ = f.FailDispatch(string(r2.ID), "gave up", true)
	if info, _ := s.GetStatus(ctx, string(r2.ID)); info.Status != StatusFailed {
		t.Fatal(info.Status)
	}
}

func TestUnsupportedOperationsFailClearlyAndChangeNothing(t *testing.T) {
	ctx := context.Background()
	base := SchedulerCapabilities{Provider: "limited", Events: true, Commands: true, Cancel: true, Reschedule: true, IdempotentCreate: true}
	cases := map[string]struct {
		mutate func(*SchedulerCapabilities)
		call   func(*Scheduler) error
	}{
		"events": {func(c *SchedulerCapabilities) { c.Events = false }, func(s *Scheduler) error { _, e := s.ScheduleEvent(ctx, schedName, schedOrder("o"), schedDue); return e }},
		"commands": {func(c *SchedulerCapabilities) { c.Commands = false }, func(s *Scheduler) error {
			_, e := s.ScheduleCommand(ctx, schedName, "billing", schedOrder("o"), schedDue)
			return e
		}},
		"cancel":     {func(c *SchedulerCapabilities) { c.Cancel = false }, func(s *Scheduler) error { _, e := s.Cancel(ctx, "sch_x"); return e }},
		"reschedule": {func(c *SchedulerCapabilities) { c.Reschedule = false }, func(s *Scheduler) error { _, e := s.Reschedule(ctx, "sch_x", schedDue); return e }},
		"idempotent": {func(c *SchedulerCapabilities) { c.IdempotentCreate = false }, func(s *Scheduler) error {
			_, e := s.ScheduleEvent(ctx, schedName, schedOrder("o"), schedDue, WithIdempotencyKey("k"))
			return e
		}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := NewFakeScheduleProvider()
			c := base
			tc.mutate(&c)
			f.SetCapabilities(c)
			s := newTestScheduler(t, f)
			var ce *SchedulerCapabilityError
			err := tc.call(s)
			if !errors.As(err, &ce) || ce.Provider != "limited" || !errors.Is(err, ErrScheduling) {
				t.Fatalf("want SchedulerCapabilityError, got %v", err)
			}
			if len(f.Requests()) != 0 {
				t.Fatal("nothing may be scheduled")
			}
		})
	}
}

func TestLifecycle(t *testing.T) {
	ctx := context.Background()
	f := NewFakeScheduleProvider()
	s, _ := NewScheduler(SchedulerConfig{Provider: f})
	if _, err := s.Cancel(ctx, "sch_x"); !errors.Is(err, ErrSchedulerNotStarted) || !errors.Is(err, ErrScheduling) {
		t.Fatalf("before Start: %v", err)
	}
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(ctx); err != nil {
		t.Fatal("Start is idempotent")
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal("Close is idempotent")
	}
	if !f.Closed() {
		t.Fatal("the provider must be closed")
	}
	if _, err := s.Cancel(ctx, "sch_x"); !errors.Is(err, ErrSchedulerClosed) {
		t.Fatalf("after Close: %v", err)
	}
	if err := s.Start(ctx); !errors.Is(err, ErrSchedulerClosed) {
		t.Fatalf("Start after Close: %v", err)
	}
}

type slowCancel struct {
	*FakeScheduleProvider
	gate chan struct{}
}

func (s *slowCancel) Cancel(ctx context.Context, id ScheduleID) (CancelOutcome, error) {
	<-s.gate
	return CancelCancelled, nil
}

func TestCloseWaitsForInFlightCallsAndConcurrentClosesBothWait(t *testing.T) {
	slow := &slowCancel{NewFakeScheduleProvider(), make(chan struct{})}
	s := newTestScheduler(t, slow)
	ctx := context.Background()
	result := make(chan CancelOutcome, 1)
	go func() { r, _ := s.Cancel(ctx, "sch_x"); result <- r }()
	time.Sleep(30 * time.Millisecond)
	var wg sync.WaitGroup
	closed := make(chan struct{}, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _ = s.Close(ctx); closed <- struct{}{} }()
	}
	time.Sleep(50 * time.Millisecond)
	if len(closed) != 0 || slow.Closed() {
		t.Fatal("Close must wait for the in-flight call")
	}
	if _, err := s.Cancel(ctx, "sch_y"); !errors.Is(err, ErrSchedulerClosed) {
		t.Fatalf("new calls are refused at once: %v", err)
	}
	close(slow.gate)
	if got := <-result; got != CancelCancelled {
		t.Fatal(got)
	}
	wg.Wait()
	if !slow.Closed() {
		t.Fatal("the provider must be closed after the drain")
	}
}

func TestCloseHonoursItsContextWhileDraining(t *testing.T) {
	slow := &slowCancel{NewFakeScheduleProvider(), make(chan struct{})}
	s := newTestScheduler(t, slow)
	go func() { _, _ = s.Cancel(context.Background(), "sch_x") }()
	time.Sleep(30 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := s.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	close(slow.gate)
}

func TestStartWithoutARegistryOrSchemaNamesTheMissingContractAndFailedStartCloses(t *testing.T) {
	f := NewFakeScheduleProvider()
	s, _ := NewScheduler(SchedulerConfig{Provider: f})
	_ = s.Events(schedName + ":1.0")
	err := s.Start(context.Background())
	var se *StartupError
	if !errors.As(err, &se) || !regexp.MustCompile(schedName).MatchString(se.Message) || !regexp.MustCompile("Unvalidated").MatchString(se.Message) {
		t.Fatalf("got %v", err)
	}
	if !f.Closed() {
		t.Fatal("a failed Start closes the provider")
	}
	if err := s.Start(context.Background()); !errors.Is(err, ErrSchedulerClosed) {
		t.Fatalf("a failed Start is final: %v", err)
	}
}

func TestUnvalidatedNeedsNoRegistry(t *testing.T) {
	s, _ := NewScheduler(SchedulerConfig{Provider: NewFakeScheduleProvider()})
	_ = s.Events(schedName+":1.0", Unvalidated())
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r, err := s.ScheduleEvent(context.Background(), schedName, map[string]bool{"anything": true}, schedDue); err != nil || r.Outcome != CreateCreated {
		t.Fatalf("%+v %v", r, err)
	}
}

type openFails struct{ *FakeScheduleProvider }

func (openFails) Open(context.Context) error {
	return &SchedulerUnavailableError{Message: "gateway down"}
}

func TestAProviderThatCannotOpenFailsStartWithItsErrorAndIsClosed(t *testing.T) {
	f := &openFails{NewFakeScheduleProvider()}
	s, _ := NewScheduler(SchedulerConfig{Provider: f})
	err := s.Start(context.Background())
	var ue *SchedulerUnavailableError
	if !errors.As(err, &ue) || ue.Message != "gateway down" || !f.Closed() {
		t.Fatalf("%v closed=%v", err, f.Closed())
	}
}

func TestCloseDuringStartWins(t *testing.T) {
	gate := make(chan struct{})
	f := &blockingOpen{NewFakeScheduleProvider(), gate}
	s, _ := NewScheduler(SchedulerConfig{Provider: f})
	started := make(chan error, 1)
	go func() { started <- s.Start(context.Background()) }()
	time.Sleep(30 * time.Millisecond)
	closed := make(chan error, 1)
	go func() { closed <- s.Close(context.Background()) }()
	time.Sleep(30 * time.Millisecond)
	close(gate)
	if err := <-started; !errors.Is(err, ErrSchedulerClosed) {
		t.Fatalf("Start must report the scheduler was closed: %v", err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if !f.Closed() {
		t.Fatal("the provider must be closed")
	}
	if _, err := s.Cancel(context.Background(), "sch_x"); !errors.Is(err, ErrSchedulerClosed) {
		t.Fatal(err)
	}
}

type blockingOpen struct {
	*FakeScheduleProvider
	gate chan struct{}
}

func (b *blockingOpen) Open(context.Context) error { <-b.gate; return nil }

func TestAProviderOutageIsUnavailableAndRecovers(t *testing.T) {
	s, f := startedFake(t)
	f.FailNext(&SchedulerUnavailableError{Message: "backend down"})
	var ue *SchedulerUnavailableError
	if _, err := s.ScheduleEvent(context.Background(), schedName, schedOrder("o"), schedDue); !errors.As(err, &ue) || !errors.Is(err, ErrScheduling) {
		t.Fatalf("got %v", err)
	}
	if len(f.Requests()) != 0 {
		t.Fatal("nothing was created")
	}
	if _, err := s.ScheduleEvent(context.Background(), schedName, schedOrder("o"), schedDue); err != nil {
		t.Fatal(err)
	}
}

func TestACancelledContextStopsTheCallBeforeTheProviderIsTouched(t *testing.T) {
	s, f := startedFake(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.ScheduleEvent(ctx, schedName, schedOrder("o"), schedDue); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if _, err := s.Cancel(ctx, "sch_x"); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if len(f.Requests()) != 0 {
		t.Fatal("nothing may be scheduled")
	}
}

type recording struct {
	*FakeScheduleProvider
	calls int
}

func (r *recording) Capabilities() SchedulerCapabilities {
	return SchedulerCapabilities{Provider: "recording", Events: true, Commands: true, IdempotentCreate: true, Durable: true}
}
func (r *recording) Create(ctx context.Context, req ScheduleRequest) (ScheduleResult, error) {
	r.calls++
	return r.FakeScheduleProvider.Create(ctx, req)
}
func (r *recording) Cancel(context.Context, ScheduleID) (CancelOutcome, error) {
	panic("never called: capability says no")
}

func TestAProviderIsSubstitutableThroughTheRegistry(t *testing.T) {
	RegisterProvider("recording-test", func(map[string]any) (ScheduleProvider, error) {
		return &recording{FakeScheduleProvider: NewFakeScheduleProvider()}, nil
	})
	p, err := CreateProvider("recording-test", nil)
	if err != nil {
		t.Fatal(err)
	}
	s := newTestScheduler(t, p)
	if _, err := s.ScheduleEvent(context.Background(), schedName, schedOrder("o"), schedDue); err != nil {
		t.Fatal(err)
	}
	if p.(*recording).calls != 1 {
		t.Fatal("the custom provider must be used")
	}
	var ce *SchedulerCapabilityError
	if _, err := s.Cancel(context.Background(), "sch_x"); !errors.As(err, &ce) {
		t.Fatalf("the capability gate must stop the call: %v", err)
	}
}

func TestProviderRegistry(t *testing.T) {
	if _, err := CreateProvider("nope", nil); err == nil {
		t.Fatal("unknown name")
	}
	if p, err := CreateProvider("fake", nil); err != nil || p == nil {
		t.Fatal(err)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("registering a name twice must panic")
		}
	}()
	RegisterProvider("fake", func(map[string]any) (ScheduleProvider, error) { return nil, nil })
}

func TestTheFakeKeepsItsOwnPayloadCopyAndAnOriginalCreateCanBeRetriedAfterAReschedule(t *testing.T) {
	s, f := startedFake(t)
	ctx := context.Background()
	r, _ := s.ScheduleEvent(ctx, schedName, schedOrder("o"), schedDue, WithIdempotencyKey("k"))
	f.Requests()[0].Payload[0] = 'X' // a copy: the fake's own record is untouched
	if string(f.Requests()[0].Payload) != `{"orderId":"o"}` {
		t.Fatal("Requests must return copies the caller cannot use to alter the fake")
	}
	_, _ = s.Reschedule(ctx, string(r.ID), schedDue.Add(time.Minute))
	if again, err := s.ScheduleEvent(ctx, schedName, schedOrder("o"), schedDue, WithIdempotencyKey("k")); err != nil || again.Outcome != CreateAlreadyExists {
		t.Fatalf("%+v %v", again, err)
	}
}

func TestSchedulerLifecycleErrorsWinOverInputErrorsAndDeclarationErrorsAreSchedulingErrors(t *testing.T) {
	s, _ := startedFake(t)
	_ = s.Close(context.Background())
	if _, err := s.Cancel(context.Background(), "bad id!"); !errors.Is(err, ErrSchedulerClosed) {
		t.Fatalf("a closed scheduler must say so first: %v", err)
	}
	if _, err := s.Reschedule(context.Background(), "bad id!", time.Time{}); !errors.Is(err, ErrSchedulerClosed) {
		t.Fatal(err)
	}
	n, _ := NewScheduler(SchedulerConfig{Provider: NewFakeScheduleProvider()})
	_ = n.Events(schedName + ":1.0")
	if err := n.Events(schedName + ":2.0"); !errors.Is(err, ErrScheduling) {
		t.Fatalf("got %v", err)
	}
	if err := n.Commands(schedName+":1.0", Unvalidated()); !errors.Is(err, ErrScheduling) {
		t.Fatalf("got %v", err)
	}
}

func TestLimitsCountCharactersNotBytes(t *testing.T) {
	s, _ := startedFake(t)
	key := ""
	for i := 0; i < 150; i++ {
		key += "日" // 450 bytes, 150 characters
	}
	if _, err := s.ScheduleEvent(context.Background(), schedName, schedOrder("o"), schedDue, WithIdempotencyKey(key)); err != nil {
		t.Fatalf("a 150-character key is valid: %v", err)
	}
}

func TestTheFakeRefusesTransitionsTheRealLifecycleForbids(t *testing.T) {
	s, f := startedFake(t)
	ctx := context.Background()
	r, _ := s.ScheduleEvent(ctx, schedName, schedOrder("o"), schedDue)
	id := string(r.ID)
	if f.CompleteDispatch(id) == nil || f.FailDispatch(id, "x", false) == nil {
		t.Fatal("a schedule that was never claimed cannot complete or fail")
	}
	_, _ = s.Cancel(ctx, id)
	if f.BeginDispatch(id) == nil {
		t.Fatal("a cancelled schedule cannot be claimed")
	}
}
