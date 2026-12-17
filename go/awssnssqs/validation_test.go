// The shared Go pipeline validates contracts for every transport (go/client.go, go/publish.go); these tests prove it on SNS/SQS rather than assume it.
package awssnssqs

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

// registryFor serves one contract (name:1.0) whose payload must be an object with a uuid orderId and a non-negative total.
func registryFor(t *testing.T, contract string) string {
	t.Helper()
	schema := `{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","additionalProperties":false,"required":["orderId","total"],` +
		`"properties":{"orderId":{"type":"string","format":"uuid"},"total":{"type":"number","minimum":0}}}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/contracts/"+contract+"/1.0" {
			w.WriteHeader(404)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"name": contract, "version": "1.0", "schemaType": "json-schema", "schemaVersion": "2020-12",
			"hash": "sha256:" + strings.Repeat("a", 64), "schema": json.RawMessage(schema)})
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func validatedBus(t *testing.T, app, contract, registry string, handler polytransit.Handler, publish bool) *polytransit.Messaging {
	t.Helper()
	tr, err := New(app, localOptions())
	must(t, err)
	m, err := polytransit.New(polytransit.Config{ApplicationName: app, Transport: tr, RegistryURL: registry, ShutdownTimeout: 5 * time.Second})
	must(t, err)
	if publish {
		must(t, m.Publishes(contract+":1.0"))
	}
	if handler != nil {
		must(t, m.Consumes(contract+":1.0", handler))
	}
	return m
}

func TestAPayloadThatBreaksItsContractIsRefusedBeforeSendingAndAValidOneIsDelivered(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	registry := registryFor(t, contract)
	g := &got{}
	consumer := validatedBus(t, "awapp1", contract, registry, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false)
	producer := validatedBus(t, "awproducer", contract, registry, nil, true)
	// A second consumer that does not validate sees whatever really reached the broker: a leaked invalid payload would show up here.
	leak := &got{}
	spy, _ := bus(t, "awapp2", contract, func(_ context.Context, msg *polytransit.Message) error { leak.add(msg); return nil }, false, nil)
	start(t, consumer, spy, producer)

	_, err := producer.Publish(context.Background(), contract, map[string]any{"orderId": "not-a-uuid", "total": -1})
	var cv *polytransit.ContractValidationError
	if !errors.As(err, &cv) || len(cv.Errors) == 0 {
		t.Fatalf("want a ContractValidationError, got %v", err)
	}
	_, err = producer.Publish(context.Background(), contract, map[string]any{"orderId": "6f1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a11", "total": 12.5})
	must(t, err)
	until(t, "the valid message", 30*time.Second, func() bool { return g.len() >= 1 && leak.len() >= 1 })
	time.Sleep(2 * time.Second)
	if g.len() != 1 || leak.len() != 1 { // the refused payload never reached the topic
		t.Fatalf("validated consumer got %d, unvalidated consumer got %d messages, want 1 each", g.len(), leak.len())
	}
}

func TestAMessageThatBreaksItsContractOnReceiptIsParkedAsInvalidAndTheHandlerIsNotCalled(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	registry := registryFor(t, contract)
	g := &got{}
	consumer := validatedBus(t, "awapp1", contract, registry, func(_ context.Context, msg *polytransit.Message) error { g.add(msg); return nil }, false)
	unvalidated, _ := bus(t, "awproducer", contract, nil, true, nil) // a sender that does not validate: what a bad or old publisher looks like
	start(t, consumer, unvalidated)

	_, err := unvalidated.Publish(context.Background(), contract, map[string]any{"orderId": "bad", "total": -5})
	must(t, err)
	queue, _ := QueueFor("pt-", "awapp1", contract)
	parked := takeParked(t, queue, 30*time.Second)
	if g.len() != 0 {
		t.Fatal("the handler ran for a message that breaks its contract")
	}
	if len(parked) != 1 || aws.ToString(parked[0].MessageAttributes[ParkedReasonAttribute].StringValue) != "invalid" {
		t.Fatalf("parked %+v", parked)
	}
	var ph map[string]string
	must(t, json.Unmarshal([]byte(aws.ToString(parked[0].MessageAttributes[HeadersAttribute].StringValue)), &ph))
	var reasons []string
	for k := range ph {
		if strings.HasPrefix(k, "x-invalid-") {
			reasons = append(reasons, k)
		}
	}
	if len(reasons) == 0 {
		t.Errorf("no x-invalid-* header explains why: %v", ph)
	}
}
