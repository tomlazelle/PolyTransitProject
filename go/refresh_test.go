package polytransit

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type decisionCase struct {
	Name         string          `json:"name"`
	Identity     string          `json:"identity"`
	LoadedHash   *string         `json:"loadedHash"`
	ExpectedHash *string         `json:"expectedHash"`
	Body         json.RawMessage `json:"body"`
	Expect       struct {
		Outcome string `json:"outcome"`
	} `json:"expect"`
}

func TestDecideMatchesSharedFixtures(t *testing.T) {
	raw, err := os.ReadFile("../conformance/refresh/decisions.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Cases []decisionCase `json:"cases"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Cases) == 0 {
		t.Fatal("no cases")
	}
	for _, c := range doc.Cases {
		t.Run(c.Name, func(t *testing.T) {
			id, err := ParseContract(c.Identity)
			if err != nil {
				t.Fatal(err)
			}
			var body registryContract
			if err := json.Unmarshal(c.Body, &body); err != nil {
				t.Fatal(err)
			}
			loaded, expected := "", ""
			if c.LoadedHash != nil {
				loaded = *c.LoadedHash
			}
			if c.ExpectedHash != nil {
				expected = *c.ExpectedHash
			}
			d := Decide(id, loaded, &body, expected)
			if string(d.Outcome) != c.Expect.Outcome {
				t.Fatalf("outcome = %s (%s), want %s", d.Outcome, d.Reason, c.Expect.Outcome)
			}
			if (d.Outcome == RefreshLoaded) != (d.Validator != nil) {
				t.Fatalf("validator set = %v for outcome %s", d.Validator != nil, d.Outcome)
			}
			if d.Outcome != RefreshLoaded && d.Outcome != RefreshUnchanged && d.Reason == "" {
				t.Fatal("a failing outcome needs an actionable reason")
			}
		})
	}
}

var (
	idOrder = ContractIdentity{Name: "shop.order", Version: "1.0"}
	hashA   = "sha256:" + strings.Repeat("a", 64)
	hashB   = "sha256:" + strings.Repeat("b", 64)
)

func bodyFor(id ContractIdentity, hash, schema string) *registryContract {
	return &registryContract{Name: id.Name, Version: id.Version, SchemaType: "json-schema", SchemaVersion: "2020-12", Hash: hash, Schema: json.RawMessage(schema)}
}

func newTestStore() *contractStore { return newContractStore(slog.New(slog.DiscardHandler)) }

func TestRefreshLoadsThenReportsUnchangedThenConflict(t *testing.T) {
	s := newTestStore()
	schema := `{"type":"object","required":["id"]}`
	fetch := func(hash string) fetchFunc {
		return func(context.Context, ContractIdentity) (*registryContract, error) {
			return bodyFor(idOrder, hash, schema), nil
		}
	}
	if r := s.refresh(context.Background(), idOrder, fetch(hashA), ""); r.Outcome != RefreshLoaded {
		t.Fatalf("first = %+v", r)
	}
	first := s.get(idOrder)
	if r := s.refresh(context.Background(), idOrder, fetch(hashA), ""); r.Outcome != RefreshUnchanged {
		t.Fatalf("second = %+v", r)
	}
	r := s.refresh(context.Background(), idOrder, fetch(hashB), "")
	if r.Outcome != RefreshConflict || !strings.Contains(r.Reason, "immutable") {
		t.Fatalf("third = %+v", r)
	}
	if s.get(idOrder) != first || s.get(idOrder).Hash != hashA {
		t.Fatal("a conflict must leave the loaded contract untouched")
	}
	stats := s.statsCopy()
	if stats["loaded"] != 1 || stats["unchanged"] != 1 || stats["conflict"] != 1 {
		t.Fatalf("stats = %v", stats)
	}
}

func TestRefreshFailuresKeepTheLoadedSet(t *testing.T) {
	cases := map[string]struct {
		err  error
		body *registryContract
		want RefreshOutcome
	}{
		"not found":      {err: &StartupError{Message: "gone", NotFound: true}, want: RefreshNotFound},
		"rejected":       {err: &StartupError{Message: "bad", Rejected: true}, want: RefreshRejected},
		"unavailable":    {err: &StartupError{Message: "down", Transient: true}, want: RefreshUnavailable},
		"plain error":    {err: errors.New("boom"), want: RefreshUnavailable},
		"invalid schema": {body: bodyFor(idOrder, hashA, `{"type":"nonsense"}`), want: RefreshInvalidSchema},
		"wrong identity": {body: bodyFor(ContractIdentity{Name: "other", Version: "1.0"}, hashA, `{}`), want: RefreshRejected},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			s := newTestStore()
			r := s.refresh(context.Background(), idOrder, func(context.Context, ContractIdentity) (*registryContract, error) { return c.body, c.err }, "")
			if r.Outcome != c.want {
				t.Fatalf("outcome = %+v, want %s", r, c.want)
			}
			if r.Reason == "" {
				t.Fatal("reason is empty")
			}
			if s.get(idOrder) != nil || s.count() != 0 {
				t.Fatal("nothing may be loaded")
			}
		})
	}
}

func TestConcurrentRefreshesShareOneFetchButKeepTheirOwnHashCheck(t *testing.T) {
	s := newTestStore()
	var calls atomic.Int32
	release := make(chan struct{})
	fetch := func(context.Context, ContractIdentity) (*registryContract, error) {
		calls.Add(1)
		<-release
		return bodyFor(idOrder, hashA, `{"type":"object"}`), nil
	}
	var wg sync.WaitGroup
	results := make([]RefreshResult, 2)
	for i, expected := range []string{"", hashB} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = s.refresh(context.Background(), idOrder, fetch, expected)
		}()
		time.Sleep(50 * time.Millisecond) // the first caller is inside the fetch before the second arrives
	}
	close(release)
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("fetches = %d, want 1", calls.Load())
	}
	if results[0].Outcome != RefreshLoaded {
		t.Fatalf("plain caller = %+v", results[0])
	}
	if results[1].Outcome != RefreshRejected || !strings.Contains(results[1].Reason, "notification") {
		t.Fatalf("caller that expected another hash = %+v", results[1])
	}
}

func TestHandlersKeepTheContractTheyStartedWith(t *testing.T) {
	s := newTestStore()
	s.add(&Contract{Identity: idOrder, Hash: hashA, Validator: NewAcceptAnyValidator()})
	held := s.get(idOrder)
	r := s.refresh(context.Background(), idOrder, func(context.Context, ContractIdentity) (*registryContract, error) {
		return bodyFor(idOrder, hashB, `{"type":"object"}`), nil
	}, "")
	if r.Outcome != RefreshConflict || held.Hash != hashA || s.get(idOrder) != held {
		t.Fatalf("held contract changed: %+v", r)
	}
}

func TestSnapshotReadersRaceWithRefreshes(t *testing.T) {
	s := newTestStore()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		id := ContractIdentity{Name: "c", Version: string(rune('a' + i))}
		go func() {
			defer wg.Done()
			s.refresh(context.Background(), id, func(context.Context, ContractIdentity) (*registryContract, error) {
				return bodyFor(id, hashA, `{}`), nil
			}, "")
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				s.get(idOrder)
				s.count()
			}
		}()
	}
	wg.Wait()
	if s.count() != 8 {
		t.Fatalf("count = %d", s.count())
	}
}

func TestMessagingRefreshRejectsContractsItDoesNotValidate(t *testing.T) {
	m, err := New(Config{ApplicationName: "refresh-test", RegistryURL: "http://127.0.0.1:1", AMQPURL: "amqp://x"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.RefreshContract(context.Background(), idOrder); err == nil || !strings.Contains(err.Error(), "not configured") {
		t.Fatalf("undeclared = %v", err)
	}
	if err := m.Publishes(idOrder.String(), Unvalidated()); err != nil {
		t.Fatal(err)
	}
	if _, err := m.RefreshContract(context.Background(), idOrder); err == nil || !strings.Contains(err.Error(), "Unvalidated") {
		t.Fatalf("unvalidated = %v", err)
	}
	if res, err := m.ReconcileContracts(context.Background()); err != nil || len(res) != 0 {
		t.Fatalf("reconcile with nothing to check = %v %v", res, err)
	}
}

func TestRefreshHonoursTheCallersContextAndSurvivesAPanic(t *testing.T) {
	s := newTestStore()
	block := make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	r := s.refresh(ctx, idOrder, func(context.Context, ContractIdentity) (*registryContract, error) {
		<-block
		return nil, errors.New("late")
	}, "")
	if r.Outcome != RefreshUnavailable {
		t.Fatalf("cancelled caller = %+v", r)
	}
	close(block)
	s.mu.RLock()
	_ = s.inflight // the detached fetch finishes and clears itself
	s.mu.RUnlock()

	p := newTestStore()
	r = p.refresh(context.Background(), idOrder, func(context.Context, ContractIdentity) (*registryContract, error) { panic("token func exploded") }, "")
	if r.Outcome != RefreshUnavailable || !strings.Contains(r.Reason, "exploded") {
		t.Fatalf("panic = %+v", r)
	}
	if r := p.refresh(context.Background(), idOrder, func(context.Context, ContractIdentity) (*registryContract, error) {
		return bodyFor(idOrder, hashA, `{}`), nil
	}, ""); r.Outcome != RefreshLoaded {
		t.Fatalf("after a panic the identity must be refreshable again: %+v", r)
	}
}
