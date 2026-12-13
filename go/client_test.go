package polytransit

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func cfg() Config {
	return Config{ApplicationName: "app", RegistryURL: "http://x", AMQPURL: "amqp://x"}
}

func TestConfigIsValidatedBeforeAnythingConnects(t *testing.T) {
	bad := map[string]func(*Config){
		"empty name":         func(c *Config) { c.ApplicationName = " " },
		"no broker":          func(c *Config) { c.AMQPURL = "" },
		"prefetch too high":  func(c *Config) { c.Prefetch = 65536 },
		"prefetch negative":  func(c *Config) { c.Prefetch = -1 },
		"unknown queue type": func(c *Config) { c.QueueType = "Quorum" },
		"bad override":       func(c *Config) { c.ContractQueueTypes = map[string]string{"a.b": "stream"} },
		"upper-case key":     func(c *Config) { c.ContractQueueTypes = map[string]string{"A.B": "quorum"} },
		"delay beyond the broker's TTL limit": func(c *Config) {
			c.Retry = &RetryConfig{InitialDelay: time.Hour, MaxDelay: 30 * 24 * time.Hour, BackoffFactor: 2}
		},
		"max delay < initial": func(c *Config) {
			c.Retry = &RetryConfig{InitialDelay: 2e9, MaxDelay: 1e9, BackoffFactor: 2}
		},
	}
	for name, mutate := range bad {
		c := cfg()
		mutate(&c)
		if _, err := New(c); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
	if _, err := New(cfg()); err != nil {
		t.Fatal(err)
	}
}

func TestDeclarationRules(t *testing.T) {
	m, _ := New(cfg())
	if err := m.Consumes("a.b:1.0", func(context.Context, *Message) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := m.Handles("a.b:1.0", func(context.Context, *Message) error { return nil }); err == nil || !strings.Contains(err.Error(), "already") {
		t.Fatalf("a contract is an event consumer or a command handler, not both: %v", err)
	}
	if err := m.Consumes("not-a-contract", nil); err == nil {
		t.Fatal("a contract must be written name:version")
	}
	if err := m.Requests("a.c:1.0", "a.c:1.0"); err == nil || !strings.Contains(err.Error(), "different") {
		t.Fatalf("a request and its response must be different: %v", err)
	}
	if err := m.Publishes("a.d:1.0"); err != nil {
		t.Fatal(err)
	}
	if err := m.Publishes("a.d:2.0"); err == nil {
		t.Fatal("two versions of one contract cannot both be published")
	}
	bad := cfg()
	bad.ApplicationName = "has space"
	n, _ := New(bad)
	if err := n.Handles("a.b:1.0", nil); err == nil {
		t.Fatal("handling commands needs a valid application name")
	}
	if err := n.Requests("a.b:1.0", "a.c:1.0"); err == nil {
		t.Fatal("requests need an application name that can own a reply queue")
	}
}

func TestPublishBeforeStartFailsAsNotReady(t *testing.T) {
	m, _ := New(cfg())
	_ = m.Publishes("a.b:1.0")
	if _, err := m.Publish(context.Background(), "a.b", map[string]any{}); err == nil || !strings.Contains(err.Error(), "not ready") {
		t.Fatalf("got %v", err)
	}
}

func TestStopDuringAStartThatIsStillRetryingDoesNotPanicAndEndsTheStart(t *testing.T) {
	c := cfg()
	c.RegistryURL = "http://127.0.0.1:1" // nothing listens: a transient failure, retried for up to StartupRetryTimeout
	c.StartupRetryTimeout = time.Minute
	m, _ := New(c)
	_ = m.Publishes("a.b:1.0")
	done := make(chan error, 1)
	go func() { done <- m.Start(context.Background()) }()
	time.Sleep(300 * time.Millisecond)
	if err := m.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a stopped Start must report that it did not finish")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start kept retrying after Stop")
	}
	if m.IsReady() {
		t.Fatal("ready after Stop")
	}
}

func TestRegistryGatewayErrorsAreTransientAndClientErrorsAreNot(t *testing.T) {
	for status, transient := range map[int]bool{502: true, 503: true, 504: true, 429: true, 500: true, 400: false, 418: false} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status) }))
		id, _ := ParseContract("a.b:1.0")
		_, err := newRegistryClient(srv.URL, nil).get(context.Background(), id)
		srv.Close()
		var se *StartupError
		if !errors.As(err, &se) || se.Transient != transient {
			t.Errorf("HTTP %d: transient=%v, want %v (%v)", status, se != nil && se.Transient, transient, err)
		}
	}
}

func TestTheRegistryTokenIsSentAndNeverEchoedInErrors(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { got = r.Header.Get("Authorization"); w.WriteHeader(401) }))
	defer srv.Close()
	id, _ := ParseContract("a.b:1.0")
	token := func(context.Context) (string, error) { return "s3cr3t-token\n", nil } // a mounted secret ends in a newline
	_, err := newRegistryClient(srv.URL, token).get(context.Background(), id)
	if got != "Bearer s3cr3t-token" || err == nil || strings.Contains(err.Error(), "s3cr3t") {
		t.Fatalf("header %q, error %v", got, err)
	}
	bad := func(context.Context) (string, error) { return "has space s3cr3t", nil }
	if _, err = newRegistryClient(srv.URL, bad).get(context.Background(), id); err == nil || strings.Contains(err.Error(), "s3cr3t") {
		t.Fatalf("a malformed token must be refused without echoing it: %v", err)
	}
}

func TestAContractDeclaredWithoutUnvalidatedNeedsARegistryAndFailsStartupWithoutOne(t *testing.T) {
	c := cfg()
	c.RegistryURL = ""
	m, err := New(c)
	if err != nil {
		t.Fatalf("a registry is optional when nothing needs it: %v", err)
	}
	_ = m.Publishes("scratch.note:1.0") // validated by default
	err = m.loadContracts(context.Background())
	var se *StartupError
	if !errors.As(err, &se) || se.Transient || !strings.Contains(err.Error(), "Unvalidated()") {
		t.Fatalf("want a permanent startup error that names the opt-in, got %v", err)
	}
}

func TestUnvalidatedContractsLoadWithoutAnyRegistryAndAcceptAnyJSON(t *testing.T) {
	c := cfg()
	c.RegistryURL = ""
	m, _ := New(c)
	_ = m.Publishes("scratch.note:1.0", Unvalidated())
	_ = m.Consumes("scratch.other:1.0", func(context.Context, *Message) error { return nil }, Unvalidated())
	_ = m.Requests("scratch.ask:1.0", "scratch.answer:1.0", Unvalidated())
	if err := m.loadContracts(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, id := range m.wanted() {
		contract := m.contracts.get(id)
		if contract == nil || contract.Hash != "" {
			t.Fatalf("%s: want a hash-less pass-through contract, got %+v", id, contract)
		}
		if errs, err := contract.Validator.ValidateJSON([]byte(`{"anything":[1,"goes"]}`)); err != nil || len(errs) != 0 {
			t.Fatalf("%s: %v %v", id, errs, err)
		}
		if _, err := contract.Validator.ValidateJSON([]byte(`not json`)); err == nil {
			t.Fatalf("%s: text that is not JSON must still be refused", id)
		}
	}
}

func TestDeclaringAContractBothWaysValidatesIt(t *testing.T) {
	c := cfg()
	c.RegistryURL = ""
	m, _ := New(c)
	_ = m.Publishes("scratch.note:1.0", Unvalidated())
	_ = m.Sends("scratch.note:1.0") // validated
	if err := m.loadContracts(context.Background()); err == nil {
		t.Fatal("a validated declaration must not be weakened by an unvalidated one")
	}
}
