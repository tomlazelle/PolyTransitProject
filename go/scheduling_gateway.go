package polytransit

// A ScheduleProvider that talks to the PolyTransit scheduling gateway (HTTP/JSON API v1, ADR 012, wiki: Scheduling).
//
// The gateway fronts the first-party PostgreSQL scheduler (Gateway:Backend=postgres, PT-641), Hangfire (PT-642) or Quartz (PT-643); this one client works with all
// three, because the semantics (outcomes, races, idempotency, at-least-once) are the gateway's, not the engine's. It stores nothing itself and never publishes to
// the broker: if the gateway is down only scheduling calls fail, and nothing is dispatched early or immediately.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

const gatewayAPIVersion = "1"

// GatewayConfig configures a GatewayScheduleProvider.
type GatewayConfig struct {
	BaseURL string
	// Token is a static bearer token; TokenFunc, when set, is asked before every request (so a rotated token is picked up) and wins. A token is never logged or
	// put in an error message.
	Token     string
	TokenFunc TokenFunc
	// Timeout bounds each request (default 10 s). The caller's context can end it sooner.
	Timeout time.Duration
	// ExpectedTransport is the transport of the adapter your application uses ("rabbitmq", "azureservicebus" or "awssnssqs"). When the gateway reports another one,
	// Open fails with *SchedulerTransportMismatchError; a gateway that reports none (an older one) is accepted. Empty: no check.
	ExpectedTransport string
	// HTTPClient is for tests or custom transports; default is a plain client (the per-request Timeout applies through the context).
	HTTPClient *http.Client
}

// GatewayScheduleProvider implements ScheduleProvider and ProviderOpener over the scheduling gateway.
type GatewayScheduleProvider struct {
	cfg      GatewayConfig
	base     string
	client   *http.Client
	ownsHTTP bool
	opened   atomic.Pointer[gatewayInfo]
}

// gatewayInfo is what Open learned from GET /v1/capabilities, published atomically so other goroutines can read it while Open runs again.
type gatewayInfo struct {
	caps            SchedulerCapabilities
	transport       string
	maxBodyBytes    int64
	servedContracts []ContractIdentity
}

// Transport is the broker the gateway dispatches to, as it reports it ("" before Open or from a gateway that reports none).
func (g *GatewayScheduleProvider) Transport() string {
	if i := g.opened.Load(); i != nil {
		return i.transport
	}
	return ""
}

// MaxBodyBytes is the gateway's request size limit (0 before Open).
func (g *GatewayScheduleProvider) MaxBodyBytes() int64 {
	if i := g.opened.Load(); i != nil {
		return i.maxBodyBytes
	}
	return 0
}

// ServedContracts are the contracts the gateway serves (nil before Open). The slice is a copy.
func (g *GatewayScheduleProvider) ServedContracts() []ContractIdentity {
	if i := g.opened.Load(); i != nil {
		return append([]ContractIdentity(nil), i.servedContracts...)
	}
	return nil
}

// NewGatewayScheduleProvider checks the configuration.
func NewGatewayScheduleProvider(cfg GatewayConfig) (*GatewayScheduleProvider, error) {
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("polytransit: GatewayConfig.BaseURL must be an absolute http(s) URL")
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	c, owns := cfg.HTTPClient, false
	if c == nil {
		c, owns = &http.Client{}, true
	}
	return &GatewayScheduleProvider{cfg: cfg, base: strings.TrimRight(cfg.BaseURL, "/"), client: c, ownsHTTP: owns}, nil
}

// Capabilities reports what the gateway's backend supports. Call Open (Scheduler.Start does) first; before that everything is reported unsupported.
func (g *GatewayScheduleProvider) Capabilities() SchedulerCapabilities {
	if i := g.opened.Load(); i != nil {
		return i.caps
	}
	return SchedulerCapabilities{Provider: "gateway (not opened)"}
}

type gwCapabilities struct {
	APIVersion       string `json:"apiVersion"`
	Provider         string `json:"provider"`
	Transport        string `json:"transport"`
	Events           bool   `json:"events"`
	Commands         bool   `json:"commands"`
	Cancel           bool   `json:"cancel"`
	Reschedule       bool   `json:"reschedule"`
	IdempotentCreate bool   `json:"idempotentCreate"`
	Durable          bool   `json:"durable"`
	OwnerChecks      bool   `json:"ownerChecks"`
	MaxBodyBytes     int64  `json:"maxBodyBytes"`
	Contracts        []struct {
		Name    string `json:"name"`
		Version string `json:"version"`
	} `json:"contracts"`
}

// Open reads GET /v1/capabilities and refuses an API version other than 1.
func (g *GatewayScheduleProvider) Open(ctx context.Context) error {
	status, data, err := g.send(ctx, http.MethodGet, "/v1/capabilities", nil, false)
	if err != nil {
		return err
	}
	var c gwCapabilities
	if status != http.StatusOK || json.Unmarshal(data, &c) != nil {
		return g.errorFor(status, data, false)
	}
	if c.APIVersion != gatewayAPIVersion {
		return &SchedulerCapabilityError{Provider: orDefault(c.Provider, "gateway"), Capability: fmt.Sprintf("API version '%s' (this client speaks %s)", c.APIVersion, gatewayAPIVersion)}
	}
	if g.cfg.ExpectedTransport != "" && c.Transport != "" && !strings.EqualFold(c.Transport, strings.TrimSpace(g.cfg.ExpectedTransport)) {
		return &SchedulerTransportMismatchError{Expected: g.cfg.ExpectedTransport, Gateway: c.Transport}
	}
	info := &gatewayInfo{
		transport: c.Transport,
		caps: SchedulerCapabilities{
			Provider: orDefault(c.Provider, "gateway"), Events: c.Events, Commands: c.Commands, Cancel: c.Cancel, Reschedule: c.Reschedule,
			IdempotentCreate: c.IdempotentCreate, Durable: c.Durable, OwnerChecks: c.OwnerChecks,
		},
		maxBodyBytes: c.MaxBodyBytes,
	}
	for _, x := range c.Contracts {
		if id, err := NewContractIdentity(x.Name, x.Version); err == nil {
			info.servedContracts = append(info.servedContracts, id)
		}
	}
	g.opened.Store(info)
	return nil
}

func orDefault(s, d string) string {
	if s == "" {
		return d
	}
	return s
}

type gwBody struct {
	Kind            string          `json:"kind"`
	Contract        string          `json:"contract"`
	ContractVersion string          `json:"contractVersion"`
	Endpoint        string          `json:"endpoint,omitempty"`
	DueAtUTC        string          `json:"dueAtUtc"`
	Payload         json.RawMessage `json:"payload"`
	IdempotencyKey  string          `json:"idempotencyKey,omitempty"`
	CorrelationID   string          `json:"correlationId,omitempty"`
	CausationID     string          `json:"causationId,omitempty"`
}

type gwError struct {
	Code    string            `json:"code"`
	Message string            `json:"message"`
	Errors  []ValidationError `json:"errors"`
}

func parseGwError(data []byte) gwError {
	var e gwError
	_ = json.Unmarshal(data, &e) // not JSON (an HTML error page from a proxy): the status alone decides
	return e
}

// Create stores the schedule (the gateway answers 202 for a new schedule and 200 for an idempotent repeat; the outcome in the body is what is returned). 202 means
// durable, not delivered.
func (g *GatewayScheduleProvider) Create(ctx context.Context, req ScheduleRequest) (ScheduleResult, error) {
	body := gwBody{
		Kind: string(req.Kind), Contract: req.Contract, ContractVersion: req.ContractVersion, Endpoint: req.Endpoint, DueAtUTC: FormatInstant(req.DueAtUTC),
		Payload: req.Payload, IdempotencyKey: req.IdempotencyKey, CorrelationID: req.CorrelationID, CausationID: req.CausationID,
	}
	status, data, err := g.send(ctx, http.MethodPost, "/v1/schedules", body, true)
	if err != nil {
		return ScheduleResult{}, err
	}
	if status == http.StatusOK || status == http.StatusAccepted {
		var r struct {
			ID        string `json:"id"`
			Outcome   string `json:"outcome"`
			Status    string `json:"status"`
			DueAtUTC  string `json:"dueAtUtc"`
			MessageID string `json:"messageId"`
		}
		res, err := func() (ScheduleResult, error) {
			if err := json.Unmarshal(data, &r); err != nil {
				return ScheduleResult{}, err
			}
			id, err := ParseScheduleID(r.ID)
			if err != nil {
				return ScheduleResult{}, err
			}
			outcome, err := oneOf(CreateOutcomes, r.Outcome, "outcome")
			if err != nil {
				return ScheduleResult{}, err
			}
			st, err := oneOf(ScheduleStatuses, r.Status, "status")
			if err != nil {
				return ScheduleResult{}, err
			}
			due, err := ParseInstant(r.DueAtUTC)
			if err != nil {
				return ScheduleResult{}, err
			}
			if r.MessageID == "" {
				return ScheduleResult{}, errors.New("missing messageId")
			}
			return ScheduleResult{ID: id, Outcome: outcome, Status: st, DueAtUTC: due, MessageID: r.MessageID}, nil
		}()
		if err != nil {
			return ScheduleResult{}, &SchedulerUnavailableError{Message: "the scheduling gateway returned an unreadable create response: " + err.Error(), MaybeApplied: true, Cause: err}
		}
		return res, nil
	}
	e := parseGwError(data)
	if status == http.StatusConflict && e.Code == "idempotency_conflict" {
		return ScheduleResult{}, &ScheduleConflictError{IdempotencyKey: req.IdempotencyKey}
	}
	if status == http.StatusUnprocessableEntity && e.Code == "contract_invalid" {
		errs := e.Errors
		if len(errs) == 0 {
			errs = []ValidationError{{Path: "$", Message: orDefault(e.Message, "the payload does not satisfy the contract")}}
		}
		return ScheduleResult{}, &ContractValidationError{Contract: req.Contract + ":" + req.ContractVersion, Errors: errs}
	}
	return ScheduleResult{}, g.errorFor(status, data, true)
}

func oneOf[T ~string](allowed []T, value, what string) (T, error) {
	for _, a := range allowed {
		if string(a) == value {
			return a, nil
		}
	}
	var zero T
	return zero, fmt.Errorf("unexpected %s '%s'", what, value)
}

// Get returns the schedule, or (nil, nil) when the gateway answers 404 not_found (unknown, or not visible to the caller).
func (g *GatewayScheduleProvider) Get(ctx context.Context, id ScheduleID) (*ScheduleInfo, error) {
	status, data, err := g.send(ctx, http.MethodGet, "/v1/schedules/"+url.PathEscape(string(id)), nil, false)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound && parseGwError(data).Code == "not_found" {
		return nil, nil
	}
	if status != http.StatusOK {
		return nil, g.errorFor(status, data, false)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, &SchedulerUnavailableError{Message: "the scheduling gateway returned an unreadable status response: " + err.Error(), Cause: err}
	}
	str := func(k string) *string {
		var s *string
		_ = json.Unmarshal(raw[k], &s)
		return s
	}
	val := func(k string) string {
		if s := str(k); s != nil {
			return *s
		}
		return ""
	}
	info, err := func() (*ScheduleInfo, error) {
		sid, err := ParseScheduleID(val("id"))
		if err != nil {
			return nil, err
		}
		st, err := oneOf(ScheduleStatuses, val("status"), "status")
		if err != nil {
			return nil, err
		}
		kind, err := oneOf(ScheduleKinds, val("kind"), "kind")
		if err != nil {
			return nil, err
		}
		due, err := ParseInstant(val("dueAtUtc"))
		if err != nil {
			return nil, err
		}
		created, err := ParseInstant(val("createdAtUtc"))
		if err != nil {
			return nil, err
		}
		if val("contract") == "" || val("contractVersion") == "" || val("messageId") == "" {
			return nil, errors.New("missing contract, contractVersion or messageId")
		}
		out := &ScheduleInfo{
			ID: sid, Status: st, Kind: kind, Contract: val("contract"), ContractVersion: val("contractVersion"), Endpoint: val("endpoint"), DueAtUTC: due,
			MessageID: val("messageId"), CreatedAtUTC: created, LastError: val("lastError"),
		}
		_ = json.Unmarshal(raw["attempts"], &out.Attempts)
		if d := val("dispatchedAtUtc"); d != "" {
			t, err := ParseInstant(d)
			if err != nil {
				return nil, err
			}
			out.DispatchedAtUTC = &t
		}
		return out, nil
	}()
	if err != nil {
		return nil, &SchedulerUnavailableError{Message: "the scheduling gateway returned an unreadable status response: " + err.Error(), Cause: err}
	}
	return info, nil
}

// Cancel cancels the schedule: 200 cancelled / alreadyCancelled, 409 too_late, 404 not_found.
func (g *GatewayScheduleProvider) Cancel(ctx context.Context, id ScheduleID) (CancelOutcome, error) {
	status, data, err := g.send(ctx, http.MethodPost, "/v1/schedules/"+url.PathEscape(string(id))+"/cancel", nil, true)
	if err != nil {
		return "", err
	}
	e := parseGwError(data)
	switch {
	case status == http.StatusOK:
		var r struct{ Outcome string }
		if json.Unmarshal(data, &r) == nil {
			if o, err := oneOf(CancelOutcomes, r.Outcome, "outcome"); err == nil {
				return o, nil
			}
		}
		return "", &SchedulerUnavailableError{Message: "the scheduling gateway returned an unreadable cancel response", MaybeApplied: true}
	case status == http.StatusNotFound && e.Code == "not_found":
		return CancelNotFound, nil
	case status == http.StatusConflict && e.Code == "too_late":
		return CancelTooLate, nil
	}
	return "", g.errorFor(status, data, true)
}

// Reschedule moves the schedule: 200 rescheduled, 409 too_late / cancelled, 404 not_found.
func (g *GatewayScheduleProvider) Reschedule(ctx context.Context, id ScheduleID, due time.Time) (RescheduleResult, error) {
	status, data, err := g.send(ctx, http.MethodPost, "/v1/schedules/"+url.PathEscape(string(id))+"/reschedule", map[string]string{"dueAtUtc": FormatInstant(due)}, true)
	if err != nil {
		return RescheduleResult{}, err
	}
	e := parseGwError(data)
	switch {
	case status == http.StatusOK:
		var r struct{ Outcome, DueAtUTC string }
		if json.Unmarshal(data, &r) == nil {
			o, err1 := oneOf(RescheduleOutcomes, r.Outcome, "outcome")
			t, err2 := ParseInstant(r.DueAtUTC)
			if err1 == nil && err2 == nil {
				return RescheduleResult{Outcome: o, DueAtUTC: t}, nil
			}
		}
		return RescheduleResult{}, &SchedulerUnavailableError{Message: "the scheduling gateway returned an unreadable reschedule response", MaybeApplied: true}
	case status == http.StatusNotFound && e.Code == "not_found":
		return RescheduleResult{Outcome: RescheduleNotFound}, nil
	case status == http.StatusConflict && e.Code == "too_late":
		return RescheduleResult{Outcome: RescheduleTooLate}, nil
	case status == http.StatusConflict && e.Code == "cancelled":
		return RescheduleResult{Outcome: RescheduleCancelled}, nil
	}
	return RescheduleResult{}, g.errorFor(status, data, true)
}

// Close has nothing to release but the idle connections of the client the provider created itself.
func (g *GatewayScheduleProvider) Close(context.Context) error {
	if g.ownsHTTP { // a caller-supplied client may be shared with other components
		g.client.CloseIdleConnections()
	}
	return nil
}

// send performs one request. A non-nil error is already a scheduling (or context) error; otherwise the HTTP status and body are returned.
func (g *GatewayScheduleProvider) send(ctx context.Context, method, path string, body any, write bool) (int, []byte, error) {
	token := g.cfg.Token
	if g.cfg.TokenFunc != nil {
		t, err := g.cfg.TokenFunc(ctx)
		if err != nil {
			return 0, nil, fmt.Errorf("%w: the scheduling token could not be obtained: %v", ErrSchedulerAuth, err)
		}
		token = t
	}
	token = strings.TrimSpace(token)
	if token != "" && !safeTokenRE.MatchString(token) {
		// Checked here so the HTTP library never sees (and reports) a bad value: the message must not contain the token.
		return 0, nil, fmt.Errorf("%w: the configured scheduling token contains whitespace or non-ASCII characters and is not a valid bearer token", ErrSchedulerAuth)
	}
	var reader io.Reader
	if body != nil {
		b, err := marshalJSON(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(b)
	}
	rctx, cancel := context.WithTimeout(ctx, g.cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, method, g.base+path, reader)
	if err != nil {
		return 0, nil, &SchedulerUnavailableError{Message: "invalid gateway URL", Cause: errors.New(scrub(err))}
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return 0, nil, g.transportError(ctx, rctx, err, write)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		// The answer was cut off after the gateway began to send it: for a write the request was received and may have been applied.
		return 0, nil, g.transportError(ctx, rctx, err, write)
	}
	return resp.StatusCode, data, nil
}

func (g *GatewayScheduleProvider) transportError(callerCtx, reqCtx context.Context, err error, write bool) error {
	if cerr := callerCtx.Err(); cerr != nil {
		if write {
			// The caller gave up, but the gateway may already have applied the write: say so (the error still unwraps to the context error).
			return &SchedulerUnavailableError{Message: "the call was cancelled by the caller; the request may have been applied", MaybeApplied: true, Cause: cerr}
		}
		return cerr // a read cannot have changed anything
	}
	timedOut := errors.Is(reqCtx.Err(), context.DeadlineExceeded)
	var opErr *net.OpError
	var dnsErr *net.DNSError
	if !timedOut && ((errors.As(err, &opErr) && opErr.Op == "dial") || errors.As(err, &dnsErr)) {
		return &SchedulerUnavailableError{Message: "the scheduling gateway is unreachable; the request was not sent", Cause: errors.New(scrub(err))}
	}
	what := "did not answer"
	if timedOut {
		what = "timed out"
	}
	msg := "the scheduling gateway " + what
	if write {
		msg += "; the request may have been applied"
	}
	return &SchedulerUnavailableError{Message: msg, MaybeApplied: write, Cause: errors.New(scrub(err))}
}

func (g *GatewayScheduleProvider) errorFor(status int, data []byte, write bool) error {
	e := parseGwError(data)
	detail := fmt.Sprintf("HTTP %d", status)
	if e.Code != "" {
		detail += ", " + e.Code
	}
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return fmt.Errorf("%w (%s): %s", ErrSchedulerAuth, detail, e.Message)
	case status == http.StatusNotImplemented || e.Code == "unsupported":
		return &SchedulerCapabilityError{Provider: "gateway", Capability: orDefault(e.Message, "this operation")}
	case status == 400 || status == 413 || status == 422 || e.Code == "invalid_request" || e.Code == "contract_not_served" || e.Code == "contract_invalid":
		return &ScheduleRejectedError{Code: orDefault(e.Code, fmt.Sprintf("http_%d", status)), Message: e.Message}
	case status == http.StatusNotFound:
		return &ScheduleRejectedError{Code: orDefault(e.Code, "not_found"), Message: orDefault(e.Message, "not found")}
	case (status == http.StatusServiceUnavailable && e.Code == "scheduler_unavailable") || !write:
		return &SchedulerUnavailableError{Message: fmt.Sprintf("the scheduling gateway failed (%s); nothing was changed", detail)}
	}
	return &SchedulerUnavailableError{Message: fmt.Sprintf("the scheduling gateway failed (%s); the request may have been applied", detail), MaybeApplied: true}
}

func init() {
	factory := func(settings map[string]any) (ScheduleProvider, error) {
		cfg := GatewayConfig{}
		if v, ok := settings["baseUrl"].(string); ok {
			cfg.BaseURL = v
		}
		if v, ok := settings["token"].(string); ok {
			cfg.Token = v
		}
		if v, ok := settings["tokenFunc"].(TokenFunc); ok {
			cfg.TokenFunc = v
		}
		if v, ok := settings["expectedTransport"].(string); ok {
			cfg.ExpectedTransport = v
		}
		if v, ok := settings["timeout"].(time.Duration); ok {
			cfg.Timeout = v
		}
		if v, ok := settings["httpClient"].(*http.Client); ok {
			cfg.HTTPClient = v
		}
		return NewGatewayScheduleProvider(cfg)
	}
	RegisterProvider("gateway", factory)
	RegisterProvider("quartz", factory)   // PT-643: the gateway with Gateway:Backend=quartz
	RegisterProvider("hangfire", factory) // PT-642: the gateway with Gateway:Backend=hangfire
	RegisterProvider("native", factory)   // PT-641: the gateway with Gateway:Backend=postgres; same client, named for configuration
}
