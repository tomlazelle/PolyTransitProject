package polytransit

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"
)

// Runs the language-neutral suite in /conformance against this SDK.

func repoRoot(t testing.TB) string {
	t.Helper()
	dir, _ := os.Getwd()
	for d := dir; d != filepath.Dir(d); d = filepath.Dir(d) {
		if _, err := os.Stat(filepath.Join(d, "conformance")); err == nil {
			return d
		}
	}
	t.Fatal("conformance/ not found above " + dir)
	return ""
}

func readJSON(t testing.TB, path string, into any) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, into); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}

func files(t testing.TB, dir string) []string {
	t.Helper()
	m, _ := filepath.Glob(filepath.Join(repoRoot(t), "conformance", dir, "*.json"))
	sort.Strings(m)
	return m
}

func contractFrom(t testing.TB, schemaPath, identity string) *Contract {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot(t), schemaPath))
	if err != nil {
		t.Fatal(err)
	}
	v, err := NewSchemaValidator(b)
	if err != nil {
		t.Fatal(err)
	}
	id, err := ParseContract(identity)
	if err != nil {
		t.Fatal(err)
	}
	return &Contract{Identity: id, Hash: "sha256:x", Validator: v}
}

func orderContract(t testing.TB) *Contract {
	return contractFrom(t, "contracts/orders/order-submitted/1.0.json", "orders.order-submitted:1.0")
}

func TestInboundConformance(t *testing.T) {
	cases := files(t, "inbound")
	if len(cases) < 30 {
		t.Fatalf("only %d inbound cases", len(cases))
	}
	for _, path := range cases {
		path := path
		t.Run(strings.TrimSuffix(filepath.Base(path), ".json"), func(t *testing.T) {
			var c struct {
				Headers     map[string]string `json:"headers"`
				Body        json.RawMessage   `json:"body"`
				BodyText    *string           `json:"bodyText"`
				Handler     string            `json:"handler"`
				MaxAttempts int               `json:"maxAttempts"`
				Expect      struct {
					Disposition   string `json:"disposition"`
					HandlerCalled bool   `json:"handlerCalled"`
					ErrorPath     string `json:"errorPath"`
				} `json:"expect"`
			}
			readJSON(t, path, &c)
			body := []byte(c.Body)
			if c.BodyText != nil {
				body = []byte(*c.BodyText)
			}
			called := false
			pipe := NewConsumerPipeline(orderContract(t), func(ctx context.Context, m *Message) error {
				called = true
				if c.Handler == "throws" {
					return errors.New("boom")
				}
				return nil
			}, c.MaxAttempts, false)
			res := pipe.Handle(context.Background(), body, c.Headers)
			if string(res.Disposition) != c.Expect.Disposition {
				t.Fatalf("disposition %s (%s), want %s", res.Disposition, res.Reason, c.Expect.Disposition)
			}
			if called != c.Expect.HandlerCalled {
				t.Fatalf("handler called = %v, want %v", called, c.Expect.HandlerCalled)
			}
			if c.Expect.ErrorPath != "" {
				found := false
				for _, e := range res.Errors {
					found = found || strings.Contains(e.Path, c.Expect.ErrorPath)
				}
				if !found {
					t.Fatalf("no error path contains %q: %+v", c.Expect.ErrorPath, res.Errors)
				}
			}
		})
	}
}

func TestPayloadConformance(t *testing.T) {
	for _, path := range files(t, "payloads") {
		var doc struct {
			Contract string `json:"contract"`
			Schema   string `json:"schema"`
			Cases    []struct {
				Name    string          `json:"name"`
				Payload json.RawMessage `json:"payload"`
				Valid   bool            `json:"valid"`
			} `json:"cases"`
		}
		readJSON(t, path, &doc)
		c := contractFrom(t, doc.Schema, doc.Contract)
		for _, k := range doc.Cases {
			errs, err := c.Validator.ValidateJSON(k.Payload)
			if err != nil {
				t.Fatalf("%s: %v", k.Name, err)
			}
			if (len(errs) == 0) != k.Valid {
				t.Errorf("%s: valid=%v, errors=%+v", k.Name, len(errs) == 0, errs)
			}
		}
	}
}

func TestRetryConformance(t *testing.T) {
	cases := files(t, "retry")
	if len(cases) < 3 {
		t.Fatal("retry suite is empty")
	}
	for _, path := range cases {
		var c struct {
			Config struct {
				MaxAttempts         int     `json:"maxAttempts"`
				InitialDelaySeconds float64 `json:"initialDelaySeconds"`
				MaxDelaySeconds     float64 `json:"maxDelaySeconds"`
				BackoffFactor       float64 `json:"backoffFactor"`
				Jitter              bool    `json:"jitter"`
			} `json:"config"`
			Plan []struct {
				FailedAttempt int    `json:"failedAttempt"`
				Action        string `json:"action"`
				DelayMs       int    `json:"delayMs"`
				Jittered      *struct {
					Low  int `json:"random<0.5"`
					High int `json:"random>=0.5"`
				} `json:"jitteredDelayMs"`
			} `json:"plan"`
			TiersMs []int `json:"tiersMs"`
		}
		readJSON(t, path, &c)
		cfg := c.Config
		s, err := NewRetrySchedule(cfg.MaxAttempts, cfg.InitialDelaySeconds, cfg.MaxDelaySeconds, cfg.BackoffFactor, cfg.Jitter)
		if err != nil {
			t.Fatal(err)
		}
		for _, step := range c.Plan {
			if step.Action == "error-queue" {
				if step.FailedAttempt != cfg.MaxAttempts {
					t.Errorf("%s: error-queue at attempt %d", path, step.FailedAttempt)
				}
				continue
			}
			if got := s.BaseDelayMs(step.FailedAttempt); got != step.DelayMs {
				t.Errorf("%s attempt %d: base %d, want %d", filepath.Base(path), step.FailedAttempt, got, step.DelayMs)
			}
			if got := s.DelayMs(step.FailedAttempt, 0.1); got != step.DelayMs {
				t.Errorf("%s attempt %d: delay %d, want %d", filepath.Base(path), step.FailedAttempt, got, step.DelayMs)
			}
			if step.Jittered != nil {
				if got := s.DelayMs(step.FailedAttempt, 0.9); got != step.Jittered.High {
					t.Errorf("%s attempt %d: jittered %d, want %d", filepath.Base(path), step.FailedAttempt, got, step.Jittered.High)
				}
			}
		}
		tiers := s.Tiers()
		if len(tiers) != len(c.TiersMs) {
			t.Fatalf("%s: tiers %v, want %v", path, tiers, c.TiersMs)
		}
		for i := range tiers {
			if tiers[i] != c.TiersMs[i] {
				t.Fatalf("%s: tiers %v, want %v", path, tiers, c.TiersMs)
			}
		}
	}
}

func TestQueuePolicyConformance(t *testing.T) {
	var f struct {
		QueueTypes []struct {
			Name      string            `json:"name"`
			QueueType string            `json:"queueType"`
			Valid     bool              `json:"valid"`
			Arguments map[string]string `json:"arguments"`
		} `json:"queueTypes"`
		Prefetch []struct {
			Name  string `json:"name"`
			Value int    `json:"value"`
			Valid bool   `json:"valid"`
		} `json:"prefetch"`
	}
	readJSON(t, filepath.Join(repoRoot(t), "conformance/topology/queue-policy.json"), &f)
	for _, c := range f.QueueTypes {
		if validQueueType(c.QueueType) != c.Valid {
			t.Errorf("%s: valid=%v", c.Name, !c.Valid)
		}
		if c.Valid {
			args := queueArguments(c.QueueType)
			if len(args) != len(c.Arguments) {
				t.Errorf("%s: arguments %v, want %v", c.Name, args, c.Arguments)
			}
			for k, v := range c.Arguments {
				if args[k] != v {
					t.Errorf("%s: argument %s = %v, want %v", c.Name, k, args[k], v)
				}
			}
		}
	}
	for _, c := range f.Prefetch {
		if validPrefetch(c.Value) != c.Valid {
			t.Errorf("%s: valid=%v", c.Name, !c.Valid)
		}
	}
}

func TestCommandAddressingConformance(t *testing.T) {
	var f struct {
		Cases []struct {
			Name, Endpoint, Contract string
			Queue                    *string
			Valid                    bool
		} `json:"cases"`
	}
	readJSON(t, filepath.Join(repoRoot(t), "conformance/commands/addressing.json"), &f)
	if len(f.Cases) < 10 {
		t.Fatal("addressing suite is empty")
	}
	for _, c := range f.Cases {
		if ValidEndpoint(c.Endpoint) != c.Valid {
			t.Errorf("%s: ValidEndpoint(%q) != %v", c.Name, c.Endpoint, c.Valid)
		}
		if c.Queue != nil && CommandQueueName(c.Endpoint, c.Contract) != *c.Queue {
			t.Errorf("%s: queue %s, want %s", c.Name, CommandQueueName(c.Endpoint, c.Contract), *c.Queue)
		}
	}
}

func TestRequestConformance(t *testing.T) {
	var addr struct {
		ReplyQueue []struct{ Application, ID, Queue string } `json:"reply_queue"`
		Accept     []struct {
			Name, Address string
			Accept        bool
		} `json:"accept"`
	}
	readJSON(t, filepath.Join(repoRoot(t), "conformance/requests/reply-address.json"), &addr)
	for _, c := range addr.ReplyQueue {
		if got := replyQueueName(c.Application, c.ID); got != c.Queue {
			t.Errorf("reply queue %s, want %s", got, c.Queue)
		}
	}
	for _, c := range addr.Accept {
		if validReplyAddress(c.Address) != c.Accept {
			t.Errorf("%s: validReplyAddress(%q) != %v", c.Name, c.Address, c.Accept)
		}
	}
	var fm struct {
		Cases []struct {
			Name   string
			Length int
			Unit   string
			Valid  bool
		} `json:"cases"`
	}
	readJSON(t, filepath.Join(repoRoot(t), "conformance/requests/failure-message.json"), &fm)
	for _, c := range fm.Cases {
		_, err := NewRequestFailure("some-code", strings.Repeat(c.Unit, c.Length))
		if (err == nil) != c.Valid {
			t.Errorf("%s: err=%v, valid=%v", c.Name, err, c.Valid)
		}
	}
	for _, code := range []string{"handler-failed", "invalid-request", "Bad", "1x", "", strings.Repeat("a", 65), "has space"} {
		if _, err := NewRequestFailure(code, ""); err == nil {
			t.Errorf("%q must not be a usable failure code", code)
		}
	}
}

func TestCorrelationConformance(t *testing.T) {
	var f struct {
		Cases []struct {
			Name    string `json:"name"`
			Inbound *struct {
				MessageID     string  `json:"messageId"`
				CorrelationID *string `json:"correlationId"`
			} `json:"inbound"`
			Explicit struct{ CorrelationID, CausationID string }  `json:"explicit"`
			Expect   struct{ CorrelationID, CausationID *string } `json:"expect"`
		} `json:"cases"`
	}
	readJSON(t, filepath.Join(repoRoot(t), "conformance/tracing/correlation.json"), &f)
	for _, c := range f.Cases {
		var in *currentMessage
		if c.Inbound != nil {
			in = &currentMessage{MessageID: c.Inbound.MessageID}
			if c.Inbound.CorrelationID != nil {
				in.CorrelationID = *c.Inbound.CorrelationID
			}
		}
		corr, caus := resolveCorrelation(in, c.Explicit.CorrelationID, c.Explicit.CausationID)
		want := func(p *string) string {
			if p == nil {
				return ""
			}
			return *p
		}
		if corr != want(c.Expect.CorrelationID) || caus != want(c.Expect.CausationID) {
			t.Errorf("%s: got (%q, %q), want (%q, %q)", c.Name, corr, caus, want(c.Expect.CorrelationID), want(c.Expect.CausationID))
		}
	}
}

func TestTraceparentConformance(t *testing.T) {
	var f struct {
		Cases []struct {
			Name     string  `json:"name"`
			Header   *string `json:"header"`
			Valid    bool    `json:"valid"`
			TraceID  string  `json:"traceId"`
			ParentID string  `json:"parentId"`
			Sampled  bool    `json:"sampled"`
		} `json:"cases"`
	}
	readJSON(t, filepath.Join(repoRoot(t), "conformance/tracing/traceparent.json"), &f)
	for _, c := range f.Cases {
		c := c
		t.Run(c.Name, func(t *testing.T) {
			if c.Header != nil && validTraceparent(*c.Header) != c.Valid {
				t.Fatalf("validTraceparent(%q) != %v", *c.Header, c.Valid)
			}
			exporter := tracetest.NewInMemoryExporter()
			tp := trace.NewTracerProvider(trace.WithSyncer(exporter))
			var seen oteltrace.SpanContext
			pipe := NewConsumerPipeline(orderContract(t), func(ctx context.Context, m *Message) error {
				seen = oteltrace.SpanContextFromContext(ctx)
				return nil
			}, 5, false)
			pipe.telemetry = telemetry{enabled: true, provider: tp}
			headers := map[string]string{hProtocol: "1"}
			if c.Header != nil {
				headers["traceparent"] = *c.Header
			}
			body, _ := os.ReadFile(filepath.Join(repoRoot(t), "conformance/inbound/valid-message.json"))
			var msg struct {
				Body json.RawMessage `json:"body"`
			}
			_ = json.Unmarshal(body, &msg)
			res := pipe.Handle(context.Background(), msg.Body, headers)
			if res.Disposition != DispositionAck || !seen.IsValid() { // an unreadable header never fails delivery
				t.Fatalf("disposition %s, handler context valid=%v", res.Disposition, seen.IsValid())
			}
			var process tracetest.SpanStub
			for _, s := range exporter.GetSpans() {
				if s.SpanKind == oteltrace.SpanKindConsumer {
					process = s
				}
			}
			if c.Valid {
				if seen.TraceID().String() != c.TraceID || seen.IsSampled() != c.Sampled {
					t.Fatalf("handler trace %s sampled=%v, want %s sampled=%v", seen.TraceID(), seen.IsSampled(), c.TraceID, c.Sampled)
				}
				if c.Sampled && process.Parent.SpanID().String() != c.ParentID {
					t.Fatalf("process span parent %s, want %s", process.Parent.SpanID(), c.ParentID)
				}
			} else if process.Parent.IsValid() {
				t.Fatalf("an unreadable header must start a new trace, parent was %s", process.Parent.TraceID())
			}
		})
	}
}

func TestTraceCrossesPublishAndConsume(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tp := trace.NewTracerProvider(trace.WithSyncer(exporter))
	tel := telemetry{enabled: true, provider: tp}
	id, _ := ParseContract("orders.order-submitted:1.0")
	ctx, span := tel.startPublish(context.Background(), id, "message.orders.order-submitted", false)
	headers := map[string]any{}
	tel.inject(ctx, headers)
	span.End()
	tp0, ok := headers["traceparent"].(string)
	if !ok || !validTraceparent(tp0) {
		t.Fatalf("no valid traceparent written: %v", headers)
	}
	var seen oteltrace.SpanContext
	pipe := NewConsumerPipeline(orderContract(t), func(ctx context.Context, m *Message) error {
		seen = oteltrace.SpanContextFromContext(ctx)
		return nil
	}, 5, false)
	pipe.telemetry = tel
	var msg struct {
		Body json.RawMessage `json:"body"`
	}
	b, _ := os.ReadFile(filepath.Join(repoRoot(t), "conformance/inbound/valid-message.json"))
	_ = json.Unmarshal(b, &msg)
	pipe.Handle(context.Background(), msg.Body, map[string]string{hProtocol: "1", "traceparent": tp0})
	if seen.TraceID() != span.SpanContext().TraceID() {
		t.Fatalf("consumer trace %s, producer trace %s", seen.TraceID(), span.SpanContext().TraceID())
	}
}

func TestMessagingSystemComesFromTheTransportProvider(t *testing.T) {
	cases := []struct{ provider, system, event string }{
		{"rabbitmq", "rabbitmq", "rabbitmq"}, {"azure-service-bus", "servicebus", "servicebus"}, {"aws-sns-sqs", "aws_sqs", "aws_sns"},
		{"memory", "memory", "memory"}, {"unknown", "_OTHER", "_OTHER"}, {"", "_OTHER", "_OTHER"},
	}
	id, _ := ParseContract("orders.order-submitted:1.0")
	for _, c := range cases {
		exporter := tracetest.NewInMemoryExporter()
		tp := trace.NewTracerProvider(trace.WithSyncer(exporter))
		tel := telemetry{enabled: true, provider: tp, system: messagingSystem(c.provider)}
		if tel.system != c.system {
			t.Fatalf("%q: system = %q, want %q", c.provider, tel.system, c.system)
		}
		_, s1 := tel.startPublish(context.Background(), id, "d", false)
		s1.End()
		_, s2 := tel.startPublish(context.Background(), id, "d", true)
		s2.End()
		_, s3 := tel.startProcess(context.Background(), map[string]string{})
		s3.End()
		var got []string
		for _, s := range exporter.GetSpans() {
			for _, a := range s.Attributes {
				if string(a.Key) == "messaging.system" {
					got = append(got, a.Value.AsString())
				}
			}
		}
		want := []string{c.event, c.system, c.system}
		if len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
			t.Fatalf("%q: systems = %v, want %v", c.provider, got, want)
		}
	}
}

type namedTransport struct{ Transport }

func (namedTransport) EventDestination(c string) (string, error) { return "pt-" + c, nil }
func (namedTransport) CommandDestination(e, c string) (string, error) {
	return "pt-" + e + "__" + c + "__cmd", nil
}

type refusingTransport struct{ Transport }

func (refusingTransport) EventDestination(string) (string, error) { return "", errors.New("bad name") }
func (refusingTransport) CommandDestination(_, _ string) (string, error) {
	return "", errors.New("bad name")
}

func TestDestinationIsTheEntityTheTransportNames(t *testing.T) {
	if got := destinationFor(namedTransport{}, "orders", ""); got != "pt-orders" {
		t.Fatalf("event = %q", got)
	}
	if got := destinationFor(namedTransport{}, "orders", "shop"); got != "pt-shop__orders__cmd" {
		t.Fatalf("command = %q", got)
	}
	if got := destinationFor(nil, "orders", ""); got != "message.orders" {
		t.Fatalf("fallback event = %q", got)
	}
	if got := destinationFor(refusingTransport{}, "orders", "shop"); got != "shop.orders._command" {
		t.Fatalf("refused command = %q", got)
	}
}
