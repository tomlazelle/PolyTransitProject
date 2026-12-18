package polytransit

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// endpointTransport hands the test the consumer endpoints, so a delivery of any version can be made directly.
type endpointTransport struct {
	*InMemoryTransport
	eps chan []ConsumerEndpoint
}

func (e *endpointTransport) Consume(eps []ConsumerEndpoint, s ConsumeSettings) {
	e.InMemoryTransport.Consume(eps, s)
	e.eps <- eps
}

const acceptedSchema = `{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","required":["id"],"properties":{"id":{"type":"string"}}}`

// acceptedRegistry serves shop.order 1.0 always and 2.0 only once registered is set.
func acceptedRegistry(t *testing.T, registered *atomic.Bool) *httptest.Server {
	var fetches atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetches.Add(1)
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		if len(parts) != 3 || (parts[2] == "2.0" && !registered.Load()) {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(bodyFor(ContractIdentity{Name: parts[1], Version: parts[2]}, "sha256:"+strings.Repeat("c", 64), acceptedSchema))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func delivery(version string) InboundMessage {
	body, _ := json.Marshal(map[string]any{
		"messageId": "a55d10e8-c722-41e8-970a-4e693640ce3d", "messageType": "shop.order", "contractVersion": version,
		"timestamp": "2026-10-02T20:30:00Z", "correlationId": "c", "causationId": nil, "source": "t", "payload": map[string]any{"id": "x"},
	})
	return InboundMessage{Body: body, Headers: map[string]string{"x-messaging-protocol-version": "1"}}
}

func TestAcceptedVersionIsRetriedUntilTheRegistryHasItThenAccepted(t *testing.T) {
	var registered atomic.Bool
	srv := acceptedRegistry(t, &registered)
	tr := &endpointTransport{NewInMemoryTransport("app"), make(chan []ConsumerEndpoint, 1)}
	m, err := New(Config{ApplicationName: "app", RegistryURL: srv.URL, Transport: tr, MaxConsumerAttempts: 5, ContractRefreshInterval: 50 * time.Millisecond,
		Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	handled := 0
	if err := m.Consumes("shop.order:1.0", func(context.Context, *Message) error { handled++; return nil }, AcceptVersions("2.0")); err != nil {
		t.Fatal(err)
	}
	if err := m.Publishes("shop.order:3.0"); err != nil { // loaded for publishing, but not a version this consumer accepts
		t.Fatal(err)
	}
	// Start succeeds although 2.0 is not registered: an accepted version is never required.
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer m.Stop(context.Background())
	ep := (<-tr.eps)[0].Handler

	if r := ep.Handle(context.Background(), delivery("1.0")); r.Disposition != DispositionAck {
		t.Fatalf("declared version = %s (%s)", r.Disposition, r.Reason)
	}
	if r := ep.Handle(context.Background(), delivery("2.0")); r.Disposition != DispositionRetry {
		t.Fatalf("configured but not loaded must be retried, got %s (%s)", r.Disposition, r.Reason)
	}
	if r := ep.Handle(context.Background(), delivery("9.0")); r.Disposition != DispositionInvalid {
		t.Fatalf("a version nobody configured is invalid, got %s", r.Disposition)
	}
	if r := ep.Handle(context.Background(), delivery("3.0")); r.Disposition != DispositionInvalid {
		t.Fatalf("a loaded version this consumer does not accept is invalid, got %s", r.Disposition)
	}

	registered.Store(true) // registered after startup: the periodic refresh picks it up
	deadline := time.Now().Add(5 * time.Second)
	for m.contracts.get(ContractIdentity{Name: "shop.order", Version: "2.0"}) == nil {
		if time.Now().After(deadline) {
			t.Fatal("the periodic refresh never loaded 2.0")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if r := ep.Handle(context.Background(), delivery("2.0")); r.Disposition != DispositionAck {
		t.Fatalf("loaded accepted version = %s (%s)", r.Disposition, r.Reason)
	}
	results, err := m.ReconcileContracts(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for _, r := range results {
		seen[r.Identity.String()]++
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("%s reconciled %d times", id, n)
		}
	}
	if handled != 2 {
		t.Fatalf("handled = %d", handled)
	}
}

func TestManualRefreshLoadsAnAcceptedVersionRegisteredAfterStart(t *testing.T) {
	var registered atomic.Bool
	srv := acceptedRegistry(t, &registered)
	tr := &endpointTransport{NewInMemoryTransport("app"), make(chan []ConsumerEndpoint, 1)}
	m, _ := New(Config{ApplicationName: "app", RegistryURL: srv.URL, Transport: tr, Logger: slog.New(slog.DiscardHandler)})
	if err := m.Consumes("shop.order:1.0", func(context.Context, *Message) error { return nil }, AcceptVersions("2.0")); err != nil {
		t.Fatal(err)
	}
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer m.Stop(context.Background())
	id := ContractIdentity{Name: "shop.order", Version: "2.0"}
	if r, err := m.RefreshContract(context.Background(), id); err != nil || r.Outcome != RefreshNotFound {
		t.Fatalf("before registration = %v %v", r, err)
	}
	registered.Store(true)
	if r, err := m.RefreshContract(context.Background(), id); err != nil || r.Outcome != RefreshLoaded {
		t.Fatalf("after registration = %v %v", r, err)
	}
}

func TestAcceptVersionsIsValidated(t *testing.T) {
	m, _ := New(Config{ApplicationName: "app", RegistryURL: "http://x", Transport: NewInMemoryTransport("app")})
	h := func(context.Context, *Message) error { return nil }
	if err := m.Consumes("shop.order:1.0", h, AcceptVersions("1.0")); err == nil || !strings.Contains(err.Error(), "already the consumed version") {
		t.Fatalf("same version = %v", err)
	}
	if err := m.Consumes("shop.order:1.0", h, AcceptVersions("2.0", "1.0")); err == nil || m.acceptedSet[ContractIdentity{Name: "shop.order", Version: "2.0"}] {
		t.Fatalf("a failed declaration must leave nothing behind: %v", err)
	}
	if err := m.Consumes("shop.order:1.0", h, AcceptVersions("2.0"), Unvalidated()); err == nil || !strings.Contains(err.Error(), "Unvalidated") {
		t.Fatalf("unvalidated = %v", err)
	}
	if _, err := New(Config{ApplicationName: "app", Transport: NewInMemoryTransport("app"), ContractRefreshInterval: time.Second}); err == nil {
		t.Fatal("an interval needs a registry")
	}
	if _, err := New(Config{ApplicationName: "app", RegistryURL: "http://x", Transport: NewInMemoryTransport("app"), ContractRefreshInterval: -1}); err == nil {
		t.Fatal("a negative interval is refused")
	}
}
