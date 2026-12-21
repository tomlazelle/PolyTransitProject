// Request/response on a real Service Bus namespace (#402, #295, docs/live-cloud.md, docs/request-response-cloud-design.md): the Go twin of python/tests/test_requests_live.py.
// Gated by POLYTRANSIT_ASB_REAL_CONNECTION_STRING; the requesting application creates its session-enabled reply queue and the rig deletes what the test created.
package azureservicebus

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func TestRealNamespaceARequestGetsItsAnswerThroughTheCallersReplySession(t *testing.T) {
	r := newRealRig(t)
	contract := r.contract()
	server, caller := r.app("go-req-srv", contract), fmt.Sprintf("smoke-go-req-cal-%x", time.Now().UnixNano()%0xffffffff)
	r.t.Cleanup(func() { _, _ = r.adm.DeleteQueue(context.Background(), caller+"._reply", nil) })
	responder := r.bus(server, contract, nil, false, false, false, 1)
	must(t, responder.Responds(contract+":1.0", contract+".answer:1.0", func(_ context.Context, m *polytransit.Message) (any, error) {
		var in map[string]int
		if err := m.Decode(&in); err != nil {
			return nil, err
		}
		if in["n"] < 0 {
			f, _ := polytransit.NewRequestFailure("not-allowed", "nope")
			return nil, f
		}
		return map[string]int{"doubled": in["n"] * 2}, nil
	}, polytransit.Unvalidated()))
	asker := r.bus(caller, contract, nil, false, false, false, 1)
	must(t, asker.Requests(contract+":1.0", contract+".answer:1.0", polytransit.Unvalidated()))
	start(t, responder, asker)
	ctx := context.Background()
	var out []byte
	deadline := time.Now().Add(90 * time.Second)
	for { // a just-created command queue is not immediately found by a sender on a real namespace
		var err error
		out, err = asker.Request(ctx, contract, server, map[string]int{"n": 21}, 30*time.Second)
		if err == nil {
			break
		}
		if !errors.Is(err, polytransit.ErrEndpointNotFound) || time.Now().After(deadline) {
			t.Fatalf("request: %v", err)
		}
		time.Sleep(time.Second)
	}
	if string(out) != `{"doubled":42}` {
		t.Fatalf("response %s", out)
	}
	_, err := asker.Request(ctx, contract, server, map[string]int{"n": -1}, 30*time.Second) // a deliberate rejection is reported and not retried
	var rf *polytransit.RequestFailedError
	if !errors.As(err, &rf) || rf.Code != "not-allowed" {
		t.Fatalf("want a failed response, got %v", err)
	}
	var wg sync.WaitGroup
	results := make([]string, 5)
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			b, err := asker.Request(ctx, contract, server, map[string]int{"n": i + 1}, 60*time.Second)
			if err != nil {
				results[i] = "error: " + err.Error()
				return
			}
			results[i] = string(b)
		}(i)
	}
	wg.Wait()
	for i, got := range results {
		if want := fmt.Sprintf(`{"doubled":%d}`, (i+1)*2); got != want {
			t.Errorf("request %d: got %s, want %s", i+1, got, want)
		}
	}
}
