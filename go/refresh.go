package polytransit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sort"
	"sync"
	"time"
)

// RefreshOutcome says what a contract refresh did (docs: Runtime contract refresh).
type RefreshOutcome string

const (
	RefreshLoaded        RefreshOutcome = "loaded"        // a new entry was added
	RefreshUnchanged     RefreshOutcome = "unchanged"     // the registry agrees with what is loaded
	RefreshConflict      RefreshOutcome = "conflict"      // a loaded (immutable) version has different content in the registry: kept as it was
	RefreshRejected      RefreshOutcome = "rejected"      // wrong identity, schema type or hash
	RefreshInvalidSchema RefreshOutcome = "invalidSchema" // the schema does not compile
	RefreshNotFound      RefreshOutcome = "notFound"      // the registry has no such contract (yet)
	RefreshUnavailable   RefreshOutcome = "unavailable"   // the registry could not be asked, or refused to answer
)

// RefreshResult is the outcome of refreshing one contract. A registry problem is an outcome, never a returned error, and on any
// outcome other than RefreshLoaded the loaded set is exactly as it was.
type RefreshResult struct {
	Identity ContractIdentity
	Outcome  RefreshOutcome
	Reason   string
	Hash     string
}

var hashRE = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// Decision is the pure result of checking one fetched contract. Validator is set only when Outcome is RefreshLoaded.
type Decision struct {
	Outcome   RefreshOutcome
	Reason    string
	Validator *SchemaValidator
}

// Decide is the pure decision for one fetched contract (conformance/refresh/decisions.json). loadedHash is "" when the version is not
// loaded; expectedHash is "" when no hash was announced.
func Decide(identity ContractIdentity, loadedHash string, body *registryContract, expectedHash string) Decision {
	reject := func(format string, a ...any) Decision {
		return Decision{Outcome: RefreshRejected, Reason: fmt.Sprintf(format, a...)}
	}
	if body.Name != identity.Name {
		return reject("The registry answered with name '%s' for %s.", body.Name, identity)
	}
	if body.Version != identity.Version {
		return reject("The registry answered with version '%s' for %s.", body.Version, identity)
	}
	if body.SchemaType != "json-schema" || body.SchemaVersion != "2020-12" {
		return reject("%s uses an unsupported schema %s/%s.", identity, body.SchemaType, body.SchemaVersion)
	}
	if !hashRE.MatchString(body.Hash) {
		return reject("The registry returned no valid hash for %s.", identity)
	}
	if expectedHash != "" && body.Hash != expectedHash {
		return reject("The hash for %s differs from the one in the notification (notification %s, registry %s).", identity, expectedHash, body.Hash)
	}
	if loadedHash != "" {
		if body.Hash == loadedHash {
			return Decision{Outcome: RefreshUnchanged}
		}
		return Decision{Outcome: RefreshConflict,
			Reason: fmt.Sprintf("%s is immutable but the registry now has different content (loaded %s, registry %s); keeping what is loaded.", identity, loadedHash, body.Hash)}
	}
	v, err := NewSchemaValidator(body.Schema)
	if err != nil {
		return Decision{Outcome: RefreshInvalidSchema, Reason: fmt.Sprintf("%s has a schema that does not compile: %v", identity, err)}
	}
	return Decision{Outcome: RefreshLoaded, Validator: v}
}

// refreshFetchTimeout bounds one shared registry fetch, including the token lookup.
const refreshFetchTimeout = 30 * time.Second

type fetchFunc func(ctx context.Context, id ContractIdentity) (*registryContract, error)

type inflightRefresh struct {
	done   chan struct{}
	result RefreshResult
}

// contractStore holds the loaded contracts. Readers get a whole immutable snapshot; a refresh replaces it in one step, so nothing
// half-built is ever visible. A Contract, once published, is never modified.
type contractStore struct {
	log *slog.Logger

	mu       sync.RWMutex
	snapshot map[ContractIdentity]*Contract
	inflight map[ContractIdentity]*inflightRefresh
	stats    map[RefreshOutcome]int
}

func newContractStore(log *slog.Logger) *contractStore {
	return &contractStore{log: log, snapshot: map[ContractIdentity]*Contract{}, inflight: map[ContractIdentity]*inflightRefresh{}, stats: map[RefreshOutcome]int{}}
}

func (s *contractStore) get(id ContractIdentity) *Contract {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshot[id]
}

func (s *contractStore) count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.snapshot)
}

// add publishes one contract by replacing the snapshot map.
func (s *contractStore) add(c *Contract) {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := make(map[ContractIdentity]*Contract, len(s.snapshot)+1)
	for k, v := range s.snapshot {
		next[k] = v
	}
	next[c.Identity] = c
	s.snapshot = next
}

func (s *contractStore) statsCopy() map[string]int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]int, len(s.stats))
	for k, v := range s.stats {
		out[string(k)] = v
	}
	return out
}

// refresh fetches, checks and adds id. Concurrent calls for one identity share a single fetch.
func (s *contractStore) refresh(ctx context.Context, id ContractIdentity, fetch fetchFunc, expectedHash string) RefreshResult {
	s.mu.Lock()
	call, running := s.inflight[id]
	if !running {
		call = &inflightRefresh{done: make(chan struct{})}
		s.inflight[id] = call
	}
	s.mu.Unlock()

	if !running {
		// The fetch runs detached from the first caller's context, so that caller giving up cannot fail the others sharing it, and
		// has its own bound: every caller, this one included, waits on done or on its own ctx.
		go func() {
			defer func() {
				if p := recover(); p != nil {
					call.result = s.record(RefreshResult{Identity: id, Outcome: RefreshUnavailable, Reason: fmt.Sprintf("the refresh failed unexpectedly: %v", p)})
				}
				s.mu.Lock()
				delete(s.inflight, id)
				s.mu.Unlock()
				close(call.done)
			}()
			fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), refreshFetchTimeout)
			defer cancel()
			call.result = s.run(fctx, id, fetch)
		}()
	}
	select {
	case <-call.done:
	case <-ctx.Done():
		return s.record(RefreshResult{Identity: id, Outcome: RefreshUnavailable, Reason: ctx.Err().Error()})
	}
	r := call.result
	// The fetch is shared, but each caller keeps its own check: a notification that announced hash X must not get a success for a
	// registry answer with hash Y just because a reconcile fetched it first.
	if expectedHash != "" && (r.Outcome == RefreshLoaded || r.Outcome == RefreshUnchanged) && r.Hash != expectedHash {
		return s.record(RefreshResult{Identity: id, Outcome: RefreshRejected, Hash: r.Hash,
			Reason: fmt.Sprintf("The hash for %s differs from the one in the notification (notification %s, registry %s).", id, expectedHash, r.Hash)})
	}
	return r
}

func (s *contractStore) run(ctx context.Context, id ContractIdentity, fetch fetchFunc) RefreshResult {
	body, err := fetch(ctx, id)
	if err != nil {
		outcome := RefreshUnavailable
		var se *StartupError
		if errors.As(err, &se) {
			switch {
			case se.NotFound:
				outcome = RefreshNotFound
			case se.Rejected:
				outcome = RefreshRejected
			}
		}
		return s.record(RefreshResult{Identity: id, Outcome: outcome, Reason: err.Error()})
	}
	loadedHash := ""
	if c := s.get(id); c != nil {
		loadedHash = c.Hash
	}
	d := Decide(id, loadedHash, body, "")
	if d.Outcome == RefreshLoaded {
		s.add(&Contract{Identity: id, Hash: body.Hash, Validator: d.Validator}) // the single publishing step
	}
	return s.record(RefreshResult{Identity: id, Outcome: d.Outcome, Reason: d.Reason, Hash: body.Hash})
}

func (s *contractStore) record(r RefreshResult) RefreshResult {
	s.mu.Lock()
	s.stats[r.Outcome]++
	s.mu.Unlock()
	msg := "contract refresh"
	args := []any{"contract", r.Identity.String(), "outcome", string(r.Outcome)}
	if r.Reason != "" {
		args = append(args, "reason", r.Reason)
	}
	switch r.Outcome {
	case RefreshLoaded, RefreshUnchanged:
		s.log.Info(msg, args...)
	case RefreshNotFound, RefreshUnavailable:
		s.log.Warn(msg, args...)
	default:
		s.log.Error(msg, args...)
	}
	return r
}

// -- Messaging API ----------------------------------------------------------------------------------------------------------

// RefreshContract fetches id from the registry again and loads it if it is not loaded yet. id must be a contract this application
// uses with validation (declared without Unvalidated); anything else is an error. A registry problem is reported in the result, and
// on any outcome other than RefreshLoaded what is loaded is exactly as before. A loaded version is never changed: different content
// in the registry is RefreshConflict. Handlers already running keep the contract they started with.
func (m *Messaging) RefreshContract(ctx context.Context, id ContractIdentity) (RefreshResult, error) {
	if !m.strictWanted(id) {
		hint := ""
		if m.isWanted(id) {
			hint = " It is declared Unvalidated(), so it has no registry version to refresh."
		}
		return RefreshResult{}, fmt.Errorf("%s is not configured for this application (publishes, sends, consumes, requests or responds).%s", id, hint)
	}
	if m.cfg.RegistryURL == "" {
		return RefreshResult{}, errors.New("RegistryURL is required to refresh contracts")
	}
	return m.contracts.refresh(ctx, id, m.registryFetch(), ""), nil
}

// refreshExpecting is RefreshContract for a notification: the registry's answer must carry the hash that was announced.
func (m *Messaging) refreshExpecting(ctx context.Context, id ContractIdentity, hash string) RefreshResult {
	return m.contracts.refresh(ctx, id, m.registryFetch(), hash)
}

// ReconcileContracts checks every contract this application validates against the registry: it loads the missing ones and flags any
// that differ from what is loaded. Results are ordered by contract name and version.
func (m *Messaging) ReconcileContracts(ctx context.Context) ([]RefreshResult, error) {
	m.mu.RLock()
	wanted := m.refreshable()
	m.mu.RUnlock()
	var ids []ContractIdentity
	for _, id := range wanted {
		if m.strictWanted(id) {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	if m.cfg.RegistryURL == "" {
		return nil, errors.New("RegistryURL is required to refresh contracts")
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i].String() < ids[j].String() })
	fetch := m.registryFetch()
	results := make([]RefreshResult, len(ids))
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = m.contracts.refresh(ctx, id, fetch, "")
		}()
	}
	wg.Wait()
	return results, nil
}

// RefreshStats returns the refresh outcomes counted since New, by outcome name ("loaded", "unchanged", "conflict", ...).
func (m *Messaging) RefreshStats() map[string]int { return m.contracts.statsCopy() }

// registryClient is built once so refreshes reuse connections.
func (m *Messaging) registryClient() *registryClient {
	m.registryOnce.Do(func() { m.registry = newRegistryClient(m.cfg.RegistryURL, m.tokenFunc()) })
	return m.registry
}

func (m *Messaging) registryFetch() fetchFunc {
	return m.registryClient().get
}

// isWanted and strictWanted read the declarations, which are only written under m.mu before Start.
func (m *Messaging) isWanted(id ContractIdentity) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, w := range m.refreshable() {
		if w == id {
			return true
		}
	}
	return false
}

func (m *Messaging) strictWanted(id ContractIdentity) bool {
	m.mu.RLock()
	strict := m.strict[id] || m.acceptedSet[id]
	m.mu.RUnlock()
	return strict && m.isWanted(id)
}

// refreshable is every contract the registry is asked about at run time: the declared ones and the accepted versions. Call with m.mu held.
func (m *Messaging) refreshable() []ContractIdentity {
	out := m.wanted()
	have := make(map[ContractIdentity]bool, len(out))
	for _, id := range out {
		have[id] = true
	}
	for id := range m.acceptedSet {
		if !have[id] {
			out = append(out, id)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}

// loadAccepted loads the accepted versions that exist in the registry. A missing one is not an error: the senders may not have
// registered it yet, and the periodic refresh or a message that needs it loads it later.
func (m *Messaging) loadAccepted(ctx context.Context) {
	if m.cfg.RegistryURL == "" {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second) // optional versions never hold Start for long; the timer and the nudge load them later
	defer cancel()
	var wg sync.WaitGroup
	for id := range m.acceptedSet {
		if m.contracts.get(id) != nil {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r := m.contracts.refresh(ctx, id, m.registryFetch(), ""); r.Outcome != RefreshLoaded {
				m.log.Info("accepted contract version not loaded yet", "contract", id.String(), "outcome", string(r.Outcome))
			}
		}()
	}
	wg.Wait()
}

// acceptedHooks give a pipeline its extra accepted versions.
type acceptedHooks struct {
	lookup     func(ContractIdentity) *Contract
	configured func(ContractIdentity) bool
	nudge      func(ContractIdentity)
}

func (m *Messaging) acceptedLookup(ids []ContractIdentity) *acceptedHooks {
	set := make(map[ContractIdentity]bool, len(ids))
	for _, id := range ids {
		set[id] = true
	}
	return &acceptedHooks{
		lookup: func(id ContractIdentity) *Contract {
			if !set[id] {
				return nil // loaded for another reason (published, or accepted by another handler): not this consumer's version
			}
			return m.contracts.get(id)
		},
		configured: func(id ContractIdentity) bool { return set[id] },
		nudge:      m.nudgeRefresh,
	}
}

// nudgeMinInterval keeps a burst of messages for a not-yet-loaded version from becoming a burst of registry requests.
const nudgeMinInterval = 5 * time.Second

// nudgeRefresh starts a background refresh of id, at most once per nudgeMinInterval.
func (m *Messaging) nudgeRefresh(id ContractIdentity) {
	if m.cfg.RegistryURL == "" {
		return
	}
	m.nudgeMu.Lock()
	if t, ok := m.nudged[id]; ok && time.Since(t) < nudgeMinInterval {
		m.nudgeMu.Unlock()
		return
	}
	m.nudged[id] = time.Now()
	m.nudgeMu.Unlock()
	go m.contracts.refresh(context.Background(), id, m.registryFetch(), "")
}

// startRefreshLoop reconciles the contracts every ContractRefreshInterval until Stop.
func (m *Messaging) startRefreshLoop(stopping <-chan struct{}) {
	if m.cfg.ContractRefreshInterval <= 0 {
		return
	}
	go func() {
		t := time.NewTicker(m.cfg.ContractRefreshInterval)
		defer t.Stop()
		for {
			select {
			case <-stopping:
				return
			case <-t.C:
				ctx, cancel := context.WithTimeout(context.Background(), refreshFetchTimeout)
				if _, err := m.ReconcileContracts(ctx); err != nil {
					m.log.Warn("periodic contract refresh failed", "error", err.Error())
				}
				cancel()
			}
		}
	}()
}
