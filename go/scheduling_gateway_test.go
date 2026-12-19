package polytransit

// GatewayScheduleProvider (PT-641..643): HTTP mapping against a mock gateway, and a replay of the shared conformance scenarios.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

const gwSID = "sch_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

var gwMID = uuid.NewString()

type gwSeen struct {
	method, path string
	header       http.Header
	body         map[string]any
}

type mockGateway struct {
	mu       sync.Mutex
	requests []gwSeen
	handler  func(w http.ResponseWriter, r *http.Request, seen gwSeen)
	srv      *httptest.Server
}

func newMockGateway(t *testing.T, handler func(w http.ResponseWriter, r *http.Request, seen gwSeen)) *mockGateway {
	t.Helper()
	g := &mockGateway{handler: handler}
	g.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen := gwSeen{method: r.Method, path: r.URL.EscapedPath(), header: r.Header.Clone()}
		if raw, _ := io.ReadAll(r.Body); len(raw) > 0 {
			_ = json.Unmarshal(raw, &seen.body)
		}
		g.mu.Lock()
		g.requests = append(g.requests, seen)
		g.mu.Unlock()
		if r.URL.Path == "/v1/capabilities" {
			gwJSON(w, 200, map[string]any{
				"apiVersion": "1", "provider": "native-postgres", "events": true, "commands": true, "cancel": true, "reschedule": true, "idempotentCreate": true,
				"durable": true, "ownerChecks": true, "maxBodyBytes": 1048576, "contracts": []map[string]string{{"name": schedName, "version": "1.0"}},
			})
			return
		}
		handler(w, r, seen)
	}))
	t.Cleanup(g.srv.Close)
	return g
}

func TestGatewayForAnotherTransportIsRefusedAndAMissingOrMatchingOneIsAccepted(t *testing.T) {
	serve := func(transport string) *httptest.Server {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body := map[string]any{"apiVersion": "1", "provider": "native-postgres", "events": true, "commands": true, "cancel": true}
			if transport != "" {
				body["transport"] = transport
			}
			gwJSON(w, 200, body)
		}))
		t.Cleanup(srv.Close)
		return srv
	}
	open := func(reported, expected string) (*GatewayScheduleProvider, error) {
		p, err := NewGatewayScheduleProvider(GatewayConfig{BaseURL: serve(reported).URL, ExpectedTransport: expected})
		if err != nil {
			t.Fatal(err)
		}
		return p, p.Open(context.Background())
	}

	_, err := open("rabbitmq", "azureservicebus")
	var mismatch *SchedulerTransportMismatchError
	if !errors.As(err, &mismatch) || mismatch.Expected != "azureservicebus" || mismatch.Gateway != "rabbitmq" {
		t.Fatalf("want a transport mismatch naming both, got %v", err)
	}
	if !errors.Is(err, ErrSchedulerTransportMismatch) || !errors.Is(err, ErrScheduling) {
		t.Fatalf("a mismatch must match ErrSchedulerTransportMismatch and ErrScheduling: %v", err)
	}
	for _, c := range []struct{ reported, expected string }{{"azureservicebus", "AzureServiceBus"}, {"azureservicebus", "azureservicebus"}, {"azureservicebus", ""}, {"", "azureservicebus"}} {
		p, err := open(c.reported, c.expected)
		if err != nil {
			t.Fatalf("reported %q expected %q: %v", c.reported, c.expected, err)
		}
		if p.Transport() != c.reported {
			t.Fatalf("Transport() = %q, want %q", p.Transport(), c.reported)
		}
	}
}

func (g *mockGateway) last() gwSeen {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.requests[len(g.requests)-1]
}

func gwJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func gwErr(w http.ResponseWriter, status int, code string, extra map[string]any) {
	body := map[string]any{"code": code, "message": "m"}
	for k, v := range extra {
		body[k] = v
	}
	gwJSON(w, status, body)
}

func gwCreated(w http.ResponseWriter, status int, outcome string) {
	gwJSON(w, status, map[string]any{"id": gwSID, "outcome": outcome, "status": "scheduled", "dueAtUtc": FormatInstant(schedDue), "messageId": gwMID, "delivery": "not-confirmed"})
}

func gwSchedule(over map[string]any) map[string]any {
	m := map[string]any{
		"id": gwSID, "status": "scheduled", "kind": "event", "contract": schedName, "contractVersion": "1.0", "endpoint": nil, "dueAtUtc": FormatInstant(schedDue),
		"messageId": gwMID, "createdAtUtc": "2031-01-01T00:00:00.000Z", "dispatchedAtUtc": nil, "attempts": 0,
	}
	for k, v := range over {
		if v == nil {
			delete(m, k)
		} else {
			m[k] = v
		}
	}
	return m
}

func openGateway(t *testing.T, handler func(w http.ResponseWriter, r *http.Request, seen gwSeen), mutate ...func(*GatewayConfig)) (*GatewayScheduleProvider, *mockGateway) {
	t.Helper()
	g := newMockGateway(t, handler)
	cfg := GatewayConfig{BaseURL: g.srv.URL}
	for _, m := range mutate {
		m(&cfg)
	}
	p, err := NewGatewayScheduleProvider(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	return p, g
}

func gwReq(over func(*ScheduleRequest)) ScheduleRequest {
	r := ScheduleRequest{Kind: KindEvent, Contract: schedName, ContractVersion: "1.0", DueAtUTC: schedDue, Payload: json.RawMessage(`{"orderId":"o"}`)}
	if over != nil {
		over(&r)
	}
	return r
}

func TestGatewayOpenReadsCapabilities(t *testing.T) {
	p, _ := openGateway(t, nil)
	c := p.Capabilities()
	if c.Provider != "native-postgres" || !c.OwnerChecks || !c.Cancel || p.MaxBodyBytes() != 1048576 || len(p.ServedContracts()) != 1 || p.ServedContracts()[0].Name != schedName {
		t.Fatalf("%+v %+v", c, p.ServedContracts())
	}
	if (&GatewayScheduleProvider{}).Capabilities().Cancel {
		t.Fatal("an unopened provider reports nothing supported")
	}
	for _, bad := range []string{"not a url", "localhost:5052", "redis://h", "ftp://x", ""} {
		if _, err := NewGatewayScheduleProvider(GatewayConfig{BaseURL: bad}); err == nil {
			t.Fatalf("%q must be refused", bad)
		}
	}
}

func TestGatewayWrongAPIVersionIsRefused(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gwJSON(w, 200, map[string]any{"apiVersion": "2", "provider": "x"})
	}))
	defer srv.Close()
	p, _ := NewGatewayScheduleProvider(GatewayConfig{BaseURL: srv.URL})
	var ce *SchedulerCapabilityError
	if err := p.Open(context.Background()); !errors.As(err, &ce) {
		t.Fatalf("got %v", err)
	}
}

func TestGatewayCreateSendsTheDocumentedBodyAndMapsTheResult(t *testing.T) {
	p, g := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) { gwCreated(w, 202, "created") })
	res, err := p.Create(context.Background(), gwReq(func(r *ScheduleRequest) {
		r.Kind, r.Endpoint, r.IdempotencyKey, r.CorrelationID, r.CausationID = KindCommand, "billing", "k", "c", "m"
	}))
	if err != nil {
		t.Fatal(err)
	}
	b := g.last().body
	if b["kind"] != "command" || b["contract"] != schedName || b["contractVersion"] != "1.0" || b["dueAtUtc"] != "2031-05-06T07:08:09.123Z" || b["endpoint"] != "billing" ||
		b["idempotencyKey"] != "k" || b["correlationId"] != "c" || b["causationId"] != "m" || b["payload"].(map[string]any)["orderId"] != "o" {
		t.Fatalf("%v", b)
	}
	if string(res.ID) != gwSID || res.Outcome != CreateCreated || res.Status != StatusScheduled || res.MessageID != gwMID || !res.DueAtUTC.Equal(schedDue) {
		t.Fatalf("%+v", res)
	}
}

func TestGatewayOptionalFieldsAreOmittedAndAlreadyExistsMaps(t *testing.T) {
	p, g := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) { gwCreated(w, 200, "alreadyExists") })
	res, err := p.Create(context.Background(), gwReq(nil))
	if err != nil || res.Outcome != CreateAlreadyExists {
		t.Fatalf("%+v %v", res, err)
	}
	keys := []string{}
	for k := range g.last().body {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if strings.Join(keys, ",") != "contract,contractVersion,dueAtUtc,kind,payload" {
		t.Fatal(keys)
	}
}

func TestGatewayCreateErrorsMapToTheErrorTaxonomy(t *testing.T) {
	type tc struct {
		name   string
		status int
		code   string
		extra  map[string]any
		check  func(error) bool
	}
	as := func(target any) func(error) bool { return func(err error) bool { return errors.As(err, target) } }
	var conflict *ScheduleConflictError
	var cve *ContractValidationError
	var rejected *ScheduleRejectedError
	var capErr *SchedulerCapabilityError
	var unavailable *SchedulerUnavailableError
	cases := []tc{
		{"conflict", 409, "idempotency_conflict", nil, as(&conflict)},
		{"invalid", 422, "contract_invalid", map[string]any{"errors": []map[string]string{{"path": "$.orderId", "message": "bad"}}}, as(&cve)},
		{"not served", 422, "contract_not_served", nil, as(&rejected)},
		{"bad request", 400, "invalid_request", nil, as(&rejected)},
		{"too large", 413, "invalid_request", nil, as(&rejected)},
		{"401", 401, "unauthorized", nil, func(e error) bool { return errors.Is(e, ErrSchedulerAuth) }},
		{"403", 403, "forbidden", nil, func(e error) bool { return errors.Is(e, ErrSchedulerAuth) }},
		{"501", 501, "unsupported", nil, as(&capErr)},
		{"503", 503, "scheduler_unavailable", nil, as(&unavailable)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p, _ := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) { gwErr(w, c.status, c.code, c.extra) })
			err := func() error {
				_, e := p.Create(context.Background(), gwReq(func(r *ScheduleRequest) { r.IdempotencyKey = "k" }))
				return e
			}()
			if !c.check(err) || (c.name != "invalid" && !errors.Is(err, ErrScheduling)) {
				t.Fatalf("got %T %v", err, err)
			}
		})
	}
	p, _ := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) {
		w.WriteHeader(502)
		_, _ = w.Write([]byte("<html>bad gateway</html>"))
	})
	_, err := p.Create(context.Background(), gwReq(nil))
	if !errors.As(err, &unavailable) || !unavailable.MaybeApplied {
		t.Fatalf("a bad gateway after a write may have been applied: %v", err)
	}
}

func TestGatewayContractValidationErrorsCarryTheGatewaysPaths(t *testing.T) {
	p, _ := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) {
		gwErr(w, 422, "contract_invalid", map[string]any{"errors": []map[string]string{{"path": "$.orderId", "message": "bad"}}})
	})
	_, err := p.Create(context.Background(), gwReq(nil))
	var cve *ContractValidationError
	if !errors.As(err, &cve) || cve.Errors[0] != (ValidationError{Path: "$.orderId", Message: "bad"}) || cve.Contract != schedName+":1.0" {
		t.Fatalf("%v", err)
	}
}

func TestGatewayGetMapsStatusAndUnknownIsNil(t *testing.T) {
	p, g := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) {
		gwJSON(w, 200, gwSchedule(map[string]any{"status": "dispatched", "dispatchedAtUtc": "2031-05-06T07:08:10.000Z", "attempts": 2, "lastError": "redacted"}))
	})
	info, err := p.Get(context.Background(), gwSID)
	if err != nil || info == nil || info.Status != StatusDispatched || info.Attempts != 2 || info.LastError != "redacted" || info.MessageID != gwMID || info.DispatchedAtUTC == nil {
		t.Fatalf("%+v %v", info, err)
	}
	if g.last().method != "GET" || g.last().path != "/v1/schedules/"+gwSID {
		t.Fatalf("%+v", g.last())
	}
	p2, _ := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) { gwErr(w, 404, "not_found", nil) })
	if info, err := p2.Get(context.Background(), gwSID); info != nil || err != nil {
		t.Fatalf("unknown must be (nil, nil): %v %v", info, err)
	}
}

func TestGatewayCancelAndRescheduleOutcomesMap(t *testing.T) {
	for _, c := range []struct {
		status  int
		body    string
		code    string
		outcome CancelOutcome
	}{{200, "cancelled", "", CancelCancelled}, {200, "alreadyCancelled", "", CancelAlreadyCancelled}, {409, "", "too_late", CancelTooLate}, {404, "", "not_found", CancelNotFound}} {
		p, g := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) {
			if c.code != "" {
				gwErr(w, c.status, c.code, nil)
			} else {
				gwJSON(w, 200, map[string]any{"id": gwSID, "outcome": c.body})
			}
		})
		got, err := p.Cancel(context.Background(), gwSID)
		if err != nil || got != c.outcome || g.last().method != "POST" || g.last().path != "/v1/schedules/"+gwSID+"/cancel" {
			t.Fatalf("%+v: %v %v", c, got, err)
		}
	}
	later := schedDue.Add(time.Hour)
	p, g := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) {
		gwJSON(w, 200, map[string]any{"id": gwSID, "outcome": "rescheduled", "dueAtUtc": FormatInstant(later)})
	})
	res, err := p.Reschedule(context.Background(), gwSID, later)
	if err != nil || res.Outcome != RescheduleRescheduled || !res.DueAtUTC.Equal(later) || g.last().body["dueAtUtc"] != FormatInstant(later) {
		t.Fatalf("%+v %v", res, err)
	}
	for _, c := range []struct {
		status int
		code   string
		want   RescheduleOutcome
	}{{409, "too_late", RescheduleTooLate}, {409, "cancelled", RescheduleCancelled}, {404, "not_found", RescheduleNotFound}} {
		q, _ := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) { gwErr(w, c.status, c.code, nil) })
		if got, err := q.Reschedule(context.Background(), gwSID, later); err != nil || got.Outcome != c.want {
			t.Fatalf("%+v: %v %v", c, got, err)
		}
	}
}

func TestGatewayA404ThatIsNotTheGatewaysNotFoundIsNotAnUnknownSchedule(t *testing.T) {
	p, _ := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) {
		w.WriteHeader(404)
		_, _ = w.Write([]byte("nginx: not found"))
	})
	var rejected *ScheduleRejectedError
	if _, err := p.Get(context.Background(), gwSID); !errors.As(err, &rejected) {
		t.Fatal(err)
	}
	if _, err := p.Cancel(context.Background(), gwSID); !errors.As(err, &rejected) {
		t.Fatal(err)
	}
	if _, err := p.Reschedule(context.Background(), gwSID, schedDue); !errors.As(err, &rejected) {
		t.Fatal(err)
	}
}

func TestGatewayFailureCertainty(t *testing.T) {
	var ue *SchedulerUnavailableError
	// a refused connection: the request was never sent
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	p, _ := NewGatewayScheduleProvider(GatewayConfig{BaseURL: url})
	if _, err := p.Create(context.Background(), gwReq(nil)); !errors.As(err, &ue) || ue.MaybeApplied {
		t.Fatalf("refused connection: %v", err)
	}
	if strings.Contains(ue.Error(), "127.0.0.1") {
		t.Fatalf("the address must not leak: %v", ue)
	}
	// a connection dropped after the request was read: a write may have been applied, a read cannot have changed anything
	hang := newMockGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) {
		conn, _, _ := w.(http.Hijacker).Hijack()
		_ = conn.Close()
	})
	q, _ := NewGatewayScheduleProvider(GatewayConfig{BaseURL: hang.srv.URL})
	if _, err := q.Create(context.Background(), gwReq(nil)); !errors.As(err, &ue) || !ue.MaybeApplied {
		t.Fatalf("dropped write: %v", err)
	}
	if _, err := q.Get(context.Background(), gwSID); !errors.As(err, &ue) || ue.MaybeApplied {
		t.Fatalf("dropped read: %v", err)
	}
	// 503 scheduler_unavailable is trusted as not-applied only on a 503
	r, _ := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) { gwErr(w, 503, "scheduler_unavailable", nil) })
	if _, err := r.Create(context.Background(), gwReq(nil)); !errors.As(err, &ue) || ue.MaybeApplied {
		t.Fatalf("503: %v", err)
	}
	r2, _ := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) { gwErr(w, 500, "scheduler_unavailable", nil) })
	if _, err := r2.Create(context.Background(), gwReq(nil)); !errors.As(err, &ue) || !ue.MaybeApplied {
		t.Fatalf("500: %v", err)
	}
}

func TestGatewayTimeoutIsMaybeAppliedForAWriteAndTheCallersCancellationIsTheirs(t *testing.T) {
	slow := newMockGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) { time.Sleep(300 * time.Millisecond) })
	p, _ := NewGatewayScheduleProvider(GatewayConfig{BaseURL: slow.srv.URL, Timeout: 50 * time.Millisecond})
	var ue *SchedulerUnavailableError
	_, err := p.Create(context.Background(), gwReq(nil))
	if !errors.As(err, &ue) || !ue.MaybeApplied || !strings.Contains(ue.Message, "timed out") {
		t.Fatalf("got %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(30 * time.Millisecond); cancel() }()
	q, _ := NewGatewayScheduleProvider(GatewayConfig{BaseURL: slow.srv.URL, Timeout: 5 * time.Second})
	_, err = q.Create(ctx, gwReq(nil))
	if !errors.Is(err, context.Canceled) || !errors.As(err, &ue) || !ue.MaybeApplied {
		t.Fatalf("a cancelled write may have been applied, and still unwraps to the context error: %v", err)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	go func() { time.Sleep(30 * time.Millisecond); cancel2() }()
	if _, err := q.Get(ctx2, gwSID); !errors.Is(err, context.Canceled) || errors.Is(err, ErrScheduling) {
		t.Fatalf("a cancelled read is just the context error: %v", err)
	}
}

func TestGatewayBearerToken(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	handler := func(w http.ResponseWriter, r *http.Request, s gwSeen) {
		mu.Lock()
		seen = append(seen, s.header.Get("Authorization"))
		mu.Unlock()
		gwCreated(w, 202, "created")
	}
	for _, mutate := range []func(*GatewayConfig){
		func(c *GatewayConfig) { c.Token = "abc\n" },
		func(c *GatewayConfig) {
			c.TokenFunc = func(context.Context) (string, error) { return "rotated\n", nil }
		},
	} {
		p, _ := openGateway(t, handler, mutate)
		if _, err := p.Create(context.Background(), gwReq(nil)); err != nil {
			t.Fatal(err)
		}
	}
	if seen[len(seen)-2] != "Bearer abc" || seen[len(seen)-1] != "Bearer rotated" {
		t.Fatalf("%v", seen)
	}
	g := newMockGateway(t, handler)
	for name, cfg := range map[string]GatewayConfig{
		"space":  {BaseURL: g.srv.URL, Token: "has space"},
		"failed": {BaseURL: g.srv.URL, TokenFunc: func(context.Context) (string, error) { return "", errors.New("secret detail") }},
	} {
		p, _ := NewGatewayScheduleProvider(cfg)
		err := p.Open(context.Background())
		if !errors.Is(err, ErrSchedulerAuth) || strings.Contains(err.Error(), "has space") && name == "space" {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestGatewayIDsArePercentEncodedAndIncompleteResponsesAreUnusable(t *testing.T) {
	p, g := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) { gwErr(w, 404, "not_found", nil) })
	_, _ = p.Get(context.Background(), "a/b?c")
	if g.last().path != "/v1/schedules/a%2Fb%3Fc" {
		t.Fatal(g.last().path)
	}
	var ue *SchedulerUnavailableError
	q, _ := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) {
		gwJSON(w, 202, map[string]any{"id": gwSID, "outcome": "created", "status": "scheduled", "dueAtUtc": FormatInstant(schedDue)})
	})
	if _, err := q.Create(context.Background(), gwReq(nil)); !errors.As(err, &ue) {
		t.Fatalf("a response without a message id is unusable: %v", err)
	}
	r, _ := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) {
		gwJSON(w, 200, gwSchedule(map[string]any{"messageId": nil}))
	})
	if _, err := r.Get(context.Background(), gwSID); !errors.As(err, &ue) {
		t.Fatalf("a status without a message id is unusable: %v", err)
	}
}

func TestSchedulerOverTheGatewayProviderNeedsNoLocalSchemaWhenUnvalidated(t *testing.T) {
	p, g := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) { gwCreated(w, 202, "created") })
	s, _ := NewScheduler(SchedulerConfig{Provider: p})
	_ = s.Events(schedName+":1.0", Unvalidated())
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	res, err := s.ScheduleEvent(context.Background(), schedName, map[string]string{"orderId": "o"}, schedDue, WithIdempotencyKey("k"))
	if err != nil || res.Outcome != CreateCreated || g.last().body["idempotencyKey"] != "k" {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestGatewayProvidersAreRegisteredByName(t *testing.T) {
	for _, name := range []string{"gateway", "native", "hangfire", "quartz"} {
		p, err := CreateProvider(name, map[string]any{"baseUrl": "http://localhost:1"})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := p.(*GatewayScheduleProvider); !ok {
			t.Fatalf("%s: %T", name, p)
		}
	}
	if _, err := CreateProvider("native", map[string]any{}); err == nil {
		t.Fatal("baseUrl is required")
	}
}

// ---- shared conformance scenarios, replayed against a mock ---------------------------------------------------------------------------------------------

type scenarioStep struct {
	Name    string `json:"name"`
	Request struct {
		Method  string          `json:"method"`
		Path    string          `json:"path"`
		Body    json.RawMessage `json:"body"`
		RawBody *string         `json:"rawBody"`
	} `json:"request"`
	Expect struct {
		Status int            `json:"status"`
		Body   map[string]any `json:"body"`
	} `json:"expect"`
	Capture map[string]string `json:"capture"`
}

var varRE = regexp.MustCompile(`\{\{(\w+)\}\}`)

func materialize(v any, vars map[string]string) any {
	switch x := v.(type) {
	case string:
		s := varRE.ReplaceAllStringFunc(x, func(m string) string { return vars[varRE.FindStringSubmatch(m)[1]] })
		switch s {
		case "$id":
			return "sch_" + strings.ReplaceAll(uuid.NewString(), "-", "")
		case "$uuid":
			return uuid.NewString()
		case "$instant":
			return "2031-01-01T00:00:00.000Z"
		case "$any":
			return "x"
		case "$nonEmpty":
			return []any{map[string]any{}}
		}
		return s
	case map[string]any:
		out := map[string]any{}
		for k, e := range x {
			if e == "$absent" {
				continue
			}
			out[k] = materialize(e, vars)
		}
		return out
	}
	return v
}

func scenarioVars(spec map[string]string) map[string]string {
	out := map[string]string{}
	re := regexp.MustCompile(`^now([+-])(\d+)s$`)
	for k, v := range spec {
		if v == "uuid" {
			out[k] = uuid.NewString()
			continue
		}
		m := re.FindStringSubmatch(v)
		secs := time.Duration(atoi(m[2])) * time.Second
		if m[1] == "-" {
			secs = -secs
		}
		out[k] = FormatInstant(time.Now().Add(secs))
	}
	return out
}

func atoi(s string) int {
	n := 0
	for _, c := range s {
		n = n*10 + int(c-'0')
	}
	return n
}

func defaultGatewayResponse(method, path string, status int) map[string]any {
	switch {
	case status >= 400:
		return map[string]any{"code": "invalid_request", "message": "m"}
	case strings.HasSuffix(path, "/cancel"):
		return map[string]any{"id": gwSID, "outcome": "cancelled"}
	case strings.HasSuffix(path, "/reschedule"):
		return map[string]any{"id": gwSID, "outcome": "rescheduled", "dueAtUtc": "2031-01-01T00:00:00.000Z"}
	case method == "POST":
		return map[string]any{"id": gwSID, "outcome": "created", "status": "scheduled", "dueAtUtc": "2031-01-01T00:00:00.000Z", "messageId": gwMID, "delivery": "not-confirmed"}
	}
	return gwSchedule(nil)
}

func TestSharedSchedulingScenariosRoundTripThroughTheProvider(t *testing.T) {
	dir := filepath.Join(repoRoot(t), "conformance", "scheduling", "scenarios")
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	if len(files) == 0 {
		t.Fatal("no scenarios found")
	}
	idRE := regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	for _, file := range files {
		t.Run(strings.TrimSuffix(filepath.Base(file), ".json"), func(t *testing.T) {
			raw, _ := os.ReadFile(file)
			var sc struct {
				Vars  map[string]string `json:"vars"`
				Steps []scenarioStep    `json:"steps"`
			}
			if err := json.Unmarshal(raw, &sc); err != nil {
				t.Fatal(err)
			}
			vars := scenarioVars(sc.Vars)
			for _, step := range sc.Steps {
				if step.Request.RawBody != nil {
					continue // deliberately malformed: the gateway's to reject
				}
				path := materialize(step.Request.Path, vars).(string)
				if path == "/v1/capabilities" {
					continue
				}
				var sent map[string]any
				if len(step.Request.Body) > 0 {
					var b any
					_ = json.Unmarshal(step.Request.Body, &b)
					sent, _ = materialize(b, vars).(map[string]any)
				}
				expected := defaultGatewayResponse(step.Request.Method, path, step.Expect.Status)
				for k, v := range materialize(any(step.Expect.Body), vars).(map[string]any) {
					expected[k] = v
				}
				var sid string
				if parts := strings.Split(path, "/"); len(parts) > 3 {
					sid = parts[3]
					if !idRE.MatchString(sid) {
						continue // an id the typed API refuses before any request is made
					}
				}
				p, g := openGateway(t, func(w http.ResponseWriter, r *http.Request, _ gwSeen) { gwJSON(w, step.Expect.Status, expected) })
				ctx := context.Background()
				did := false
				switch {
				case path == "/v1/schedules" && step.Request.Method == "POST":
					req, ok := scenarioCreate(sent)
					if !ok {
						continue
					}
					res, err := p.Create(ctx, req)
					if err != nil {
						if !errors.Is(err, ErrScheduling) && !errors.As(err, new(*ContractValidationError)) {
							t.Fatalf("%s: %v", step.Name, err)
						}
						if !contains([]int{400, 409, 413, 422}, step.Expect.Status) {
							t.Fatalf("%s: unexpected error %v for status %d", step.Name, err, step.Expect.Status)
						}
					} else if !contains([]int{200, 202}, step.Expect.Status) || string(res.Outcome) != expected["outcome"] {
						t.Fatalf("%s: %+v", step.Name, res)
					}
					did = true
				case step.Request.Method == "GET":
					info, err := p.Get(ctx, ScheduleID(sid))
					if err != nil {
						t.Fatalf("%s: %v", step.Name, err)
					}
					if (info == nil) != (step.Expect.Status == 404) || info != nil && string(info.Status) != expected["status"] {
						t.Fatalf("%s: %+v", step.Name, info)
					}
					did = true
				case strings.HasSuffix(path, "/cancel"):
					out, err := p.Cancel(ctx, ScheduleID(sid))
					if err != nil {
						t.Fatalf("%s: %v", step.Name, err)
					}
					if !contains([]int{404, 409}, step.Expect.Status) && string(out) != expected["outcome"] {
						t.Fatalf("%s: %s", step.Name, out)
					}
					did = true
				case strings.HasSuffix(path, "/reschedule"):
					due, err := ParseInstant(sent["dueAtUtc"].(string))
					if err != nil {
						continue
					}
					res, err := p.Reschedule(ctx, ScheduleID(sid), due)
					if err != nil || !contains([]int{200, 404, 409}, step.Expect.Status) || step.Expect.Status == 200 && res.Outcome != RescheduleRescheduled {
						t.Fatalf("%s: %+v %v", step.Name, res, err)
					}
					did = true
				}
				if !did {
					continue
				}
				seen := g.last()
				if seen.method != step.Request.Method || seen.path != path {
					t.Fatalf("%s: sent %s %s, want %s %s", step.Name, seen.method, seen.path, step.Request.Method, path)
				}
				if d, ok := sent["dueAtUtc"].(string); ok {
					at, _ := ParseInstant(d)
					if seen.body["dueAtUtc"] != FormatInstant(at) {
						t.Fatalf("%s: dueAtUtc %v", step.Name, seen.body["dueAtUtc"])
					}
				}
				for variable, field := range step.Capture {
					vars[variable], _ = expected[field].(string)
				}
			}
		})
	}
}

func contains(xs []int, x int) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

func scenarioCreate(sent map[string]any) (ScheduleRequest, bool) {
	str := func(k string) string { s, _ := sent[k].(string); return s }
	kind := ScheduleKind(str("kind"))
	if kind != KindEvent && kind != KindCommand {
		return ScheduleRequest{}, false
	}
	due, err := ParseInstant(str("dueAtUtc"))
	payload, perr := json.Marshal(sent["payload"])
	if err != nil || perr != nil || sent["payload"] == nil {
		return ScheduleRequest{}, false
	}
	return ScheduleRequest{
		Kind: kind, Contract: str("contract"), ContractVersion: str("contractVersion"), DueAtUTC: due, Payload: payload, Endpoint: str("endpoint"),
		IdempotencyKey: str("idempotencyKey"), CorrelationID: str("correlationId"), CausationID: str("causationId"),
	}, true
}
