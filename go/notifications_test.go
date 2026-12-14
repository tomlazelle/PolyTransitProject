package polytransit

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseNotificationMatchesSharedFixtures(t *testing.T) {
	raw, err := os.ReadFile("../conformance/notifications/parse.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Cases []struct {
			Name   string          `json:"name"`
			Body   json.RawMessage `json:"body"`
			Expect struct {
				Result         string `json:"result"`
				ReasonContains string `json:"reasonContains"`
				Event          *struct {
					EventID string `json:"eventId"`
					Name    string `json:"name"`
					Version string `json:"version"`
					Hash    string `json:"hash"`
				} `json:"event"`
			} `json:"expect"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Cases) < 10 {
		t.Fatalf("only %d cases", len(doc.Cases))
	}
	for _, c := range doc.Cases {
		t.Run(c.Name, func(t *testing.T) {
			ev, result, err := ParseNotification(c.Body)
			if string(result) != c.Expect.Result {
				t.Fatalf("result = %s (%v), want %s", result, err, c.Expect.Result)
			}
			if result == NotificationInvalid {
				if err == nil || !strings.Contains(err.Error(), c.Expect.ReasonContains) {
					t.Fatalf("reason %v should contain %q", err, c.Expect.ReasonContains)
				}
			}
			if e := c.Expect.Event; e != nil && (ev.EventID != e.EventID || ev.Name != e.Name || ev.Version != e.Version || ev.Hash != e.Hash) {
				t.Fatalf("event = %+v", ev)
			}
		})
	}
}

func TestParseNotificationRejectsTrailingDataAndAcceptsALowerCaseZ(t *testing.T) {
	good := string(notificationBody(ContractIdentity{Name: "a.b", Version: "1.0"}, hashA, 1))
	if _, r, _ := ParseNotification([]byte(good + " garbage")); r != NotificationInvalid {
		t.Fatalf("trailing data: %s", r)
	}
	if _, r, _ := ParseNotification([]byte(good + good)); r != NotificationInvalid {
		t.Fatalf("two objects: %s", r)
	}
	if _, r, err := ParseNotification([]byte(strings.Replace(good, "10:00:00Z", "10:00:00z", 1))); r != NotificationEvent {
		t.Fatalf("lower-case z: %s %v", r, err)
	}
}

func TestANotificationThatArrivesBeforeTheRegistryShowsItIsRetried(t *testing.T) {
	notificationRetryDelay = 10 * time.Millisecond
	defer func() { notificationRetryDelay = 250 * time.Millisecond }()
	reg := newFakeRegistry(t)
	id := ContractIdentity{Name: "shop.order", Version: "1.0"}
	reg.put(id, hashA)
	m, tr := startedWith(t, reg, true, id)
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer m.Stop(context.Background())
	go func() { // the registry replica catches up
		time.Sleep(15 * time.Millisecond)
		reg.put(id, hashB)
	}()
	// The loaded hash is A; the notification announces B, which the registry shows only after a moment: the result is a conflict
	// (immutable), not a rejection, once B is visible. Before that it is retried instead of being dropped for good.
	tr.Notify(context.Background(), notificationBody(id, hashB, 9))
	if got := m.RefreshStats()["conflict"]; got != 1 {
		t.Fatalf("stats %v", m.RefreshStats())
	}
}

func TestDeduperMatchesSharedSequences(t *testing.T) {
	raw, err := os.ReadFile("../conformance/notifications/sequence.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Cases []struct {
			Name       string `json:"name"`
			Capacity   int    `json:"capacity"`
			Deliveries []struct {
				EventID string `json:"eventId"`
			} `json:"deliveries"`
			Delivered []string `json:"delivered"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	for _, c := range doc.Cases {
		t.Run(c.Name, func(t *testing.T) {
			d := newNotificationDeduper(c.Capacity)
			var got []string
			for _, del := range c.Deliveries {
				if d.tryAdd(del.EventID) {
					got = append(got, del.EventID)
				}
			}
			if strings.Join(got, ",") != strings.Join(c.Delivered, ",") {
				t.Fatalf("delivered %v, want %v", got, c.Delivered)
			}
		})
	}
}

func notificationBody(id ContractIdentity, hash string, n int) []byte {
	return []byte(fmt.Sprintf(`{"eventId":"11111111-1111-4111-8111-%012d","type":"contract.published","name":%q,"version":%q,"hash":%q,"publishedAt":"2026-12-10T10:00:00Z"}`,
		n, id.Name, id.Version, hash))
}

// fakeRegistry serves one contract per identity and counts requests.
type fakeRegistry struct {
	srv  *httptest.Server
	hits atomic.Int32
	mu   sync.Mutex
	docs map[string]*registryContract
}

func newFakeRegistry(t *testing.T) *fakeRegistry {
	f := &fakeRegistry{docs: map[string]*registryContract{}}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.hits.Add(1)
		f.mu.Lock()
		doc := f.docs[strings.TrimPrefix(r.URL.Path, "/contracts/")]
		f.mu.Unlock()
		if doc == nil {
			w.WriteHeader(404)
			return
		}
		_ = json.NewEncoder(w).Encode(doc)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeRegistry) put(id ContractIdentity, hash string) {
	f.mu.Lock()
	f.docs[id.Name+"/"+id.Version] = bodyFor(id, hash, `{"type":"object"}`)
	f.mu.Unlock()
}

func startedWith(t *testing.T, reg *fakeRegistry, refresh bool, declare ...ContractIdentity) (*Messaging, *InMemoryTransport) {
	t.Helper()
	tr := NewInMemoryTransport("notify-test")
	m, err := New(Config{ApplicationName: "notify-test", Transport: tr, RegistryURL: reg.srv.URL, RefreshOnNotification: refresh})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range declare {
		if err := m.Publishes(id.String()); err != nil {
			t.Fatal(err)
		}
	}
	return m, tr
}

func TestNotificationRefreshesOnlyConfiguredContractsAndChecksTheHash(t *testing.T) {
	notificationRetryDelay = time.Millisecond
	defer func() { notificationRetryDelay = 250 * time.Millisecond }()
	reg := newFakeRegistry(t)
	configured := ContractIdentity{Name: "shop.order", Version: "1.0"}
	other := ContractIdentity{Name: "shop.other", Version: "1.0"}
	reg.put(configured, hashA)
	reg.put(other, hashA)
	m, tr := startedWith(t, reg, true, configured)
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer m.Stop(context.Background())
	startHits := reg.hits.Load()

	// A notification for a contract this application never configured must not make it fetch anything.
	tr.Notify(context.Background(), notificationBody(other, hashA, 1))
	if reg.hits.Load() != startHits {
		t.Fatal("an unconfigured contract was fetched")
	}

	// The hash announced differs from the registry's: rejected, nothing changes.
	tr.Notify(context.Background(), notificationBody(configured, hashB, 2))
	if got := m.RefreshStats()["rejected"]; got != notificationRetries {
		t.Fatalf("rejected = %d, stats %v", got, m.RefreshStats())
	}
	// The matching hash agrees with what is loaded.
	before := m.RefreshStats()["unchanged"] // the fetch behind the rejected call found the registry unchanged too
	tr.Notify(context.Background(), notificationBody(configured, hashA, 3))
	if got := m.RefreshStats()["unchanged"]; got != before+1 {
		t.Fatalf("unchanged = %d, stats %v", got, m.RefreshStats())
	}
}

func TestNotificationDropsDuplicatesAndMalformedBodiesAndSurvivesAPanickingHandler(t *testing.T) {
	reg := newFakeRegistry(t)
	m, tr := startedWith(t, reg, false)
	var got []ContractPublished
	if err := m.OnContractPublished(func(_ context.Context, e ContractPublished) {
		got = append(got, e)
		panic("handler bug")
	}, nil); err != nil {
		t.Fatal(err)
	}
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer m.Stop(context.Background())
	id := ContractIdentity{Name: "shop.order", Version: "2.0"}
	tr.Notify(context.Background(), notificationBody(id, hashA, 1))
	tr.Notify(context.Background(), notificationBody(id, hashA, 1)) // duplicate
	tr.Notify(context.Background(), []byte(`not json`))
	tr.Notify(context.Background(), []byte(`{"type":"something.else"}`))
	tr.Notify(context.Background(), notificationBody(id, hashB, 2))
	if len(got) != 2 || got[0].Hash != hashA || got[1].Hash != hashB {
		t.Fatalf("handler saw %+v", got)
	}
	if got[0].PublishedAt.Location() != time.UTC {
		t.Fatal("timestamps are UTC")
	}
	if reg.hits.Load() != 0 {
		t.Fatal("without RefreshOnNotification a notification must not fetch")
	}
}

func TestReconnectReconcilesMissedNotificationsThenResyncs(t *testing.T) {
	reg := newFakeRegistry(t)
	id := ContractIdentity{Name: "shop.order", Version: "1.0"}
	reg.put(id, hashA)
	m, tr := startedWith(t, reg, true, id)
	var resynced atomic.Int32
	if err := m.OnContractPublished(func(context.Context, ContractPublished) {}, func(context.Context) { resynced.Add(1) }); err != nil {
		t.Fatal(err)
	}
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer m.Stop(context.Background())
	tr.SimulateReconnect(context.Background())
	if resynced.Load() != 1 || m.RefreshStats()["unchanged"] != 1 {
		t.Fatalf("resynced %d, stats %v", resynced.Load(), m.RefreshStats())
	}
}

type noNotifications struct{ *InMemoryTransport }

func (noNotifications) Capabilities() Capabilities { return CapEvents | CapConsuming }

func TestNotificationsNeedTheCapability(t *testing.T) {
	tr := noNotifications{NewInMemoryTransport("")}
	m, err := New(Config{ApplicationName: "x", Transport: tr})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.OnContractPublished(func(context.Context, ContractPublished) {}, nil); err == nil || !strings.Contains(err.Error(), "Notifications") {
		t.Fatalf("err = %v", err)
	}
	if _, err := New(Config{ApplicationName: "x", Transport: tr, RegistryURL: "http://r", RefreshOnNotification: true}); err == nil {
		t.Fatal("RefreshOnNotification without the capability must fail at New")
	}
	if _, err := New(Config{ApplicationName: "x", Transport: NewInMemoryTransport(""), RefreshOnNotification: true}); err == nil {
		t.Fatal("RefreshOnNotification without a registry must fail at New")
	}
}
