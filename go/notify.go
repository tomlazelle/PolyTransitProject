package polytransit

import (
	"context"
	"time"
)

// ContractPublishedHandler is called for each valid, new "contract published" notification.
type ContractPublishedHandler func(ctx context.Context, event ContractPublished)

// OnContractPublished hears "contract published" notifications from the registry; call it before Start. It needs a transport with
// the Notifications capability, and returns an error if there is none.
//
// Each running instance receives every notification. They are hints, never schema bytes: fetch the authoritative contract from the
// registry (set Config.RefreshOnNotification to have that done for contracts this application validates). Duplicates and malformed
// bodies are dropped; delayed, reordered or lost ones are possible, so onResync runs after every broker reconnect for you to
// reconcile with the registry. onResync may be nil.
//
// With Config.RefreshOnNotification the handler runs after the refresh attempt (look at RefreshStats or call RefreshContract for the
// outcome); notifications are handled one at a time, in arrival order, so a handler needs no locking against itself.
func (m *Messaging) OnContractPublished(handler ContractPublishedHandler, onResync func(ctx context.Context)) error {
	if err := requireCapability(m.transport, CapNotifications, "Registry notifications are delivered over the broker."); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkNotStarted(); err != nil {
		return err
	}
	m.notifyHandler, m.notifyResync = handler, onResync
	return nil
}

func (m *Messaging) configureNotifications() error {
	m.mu.RLock()
	handler, resync := m.notifyHandler, m.notifyResync
	m.mu.RUnlock()
	if handler == nil && resync == nil && !m.cfg.RefreshOnNotification {
		return nil
	}
	nt, ok := m.transport.(NotificationTransport)
	if !ok {
		return &StartupError{Message: "the '" + m.transport.Provider() + "' transport cannot receive notifications"}
	}
	nt.ConsumeNotifications(m.ProcessNotification, func(ctx context.Context) {
		if m.cfg.RefreshOnNotification { // notifications may have been missed while disconnected
			if _, err := m.ReconcileContracts(ctx); err != nil {
				m.log.Error("contract reconcile after reconnect failed", "error", err)
			}
		}
		if resync != nil {
			resync(ctx)
		}
	})
	return nil
}

// ProcessNotification handles one received body: parse, drop malformed ones and duplicates, refresh if configured, call the handler.
// Transports call it; it is public so tests can feed bodies. It never returns an error: a notification is best effort.
func (m *Messaging) ProcessNotification(ctx context.Context, body []byte) {
	event, result, err := ParseNotification(body)
	if result == NotificationInvalid {
		m.log.Warn("ignored a malformed contract notification", "reason", err.Error())
		return
	}
	m.mu.RLock()
	handler := m.notifyHandler
	m.mu.RUnlock()
	if result == NotificationIgnored || (handler == nil && !m.cfg.RefreshOnNotification) {
		return
	}
	if !m.deduper.tryAdd(event.EventID) {
		return
	}
	if m.cfg.RefreshOnNotification {
		m.refreshHint(ctx, event)
	}
	if handler == nil {
		return
	}
	func() {
		defer func() {
			if r := recover(); r != nil {
				m.log.Error("the contract notification handler panicked", "contract", event.Identity().String(), "panic", r)
			}
		}()
		handler(ctx, event)
	}()
}

// refreshHint refreshes only a contract this application validates: a notification naming anything else is ignored, so the registry
// (or anyone who can publish to the exchange) cannot make an application fetch contracts it never configured.
func (m *Messaging) refreshHint(ctx context.Context, event ContractPublished) {
	id := event.Identity()
	if !m.strictWanted(id) {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			m.log.Error("refresh after a notification panicked", "contract", id.String(), "panic", r)
		}
	}()
	if m.cfg.RegistryURL == "" {
		m.log.Error("cannot refresh after a notification: RegistryURL is not set", "contract", id.String())
		return
	}
	// The refresh may have joined a fetch that started before this publish, or hit a registry replica that is behind: the notification
	// is then the only signal there will be, so try a few times with a fresh fetch each time before giving up.
	delay := notificationRetryDelay
	for attempt := 1; ; attempt++ {
		r := m.refreshExpecting(ctx, id, event.Hash) // the outcome is logged by the store
		stale := r.Outcome == RefreshRejected && r.Hash != "" && r.Hash != event.Hash
		if !(stale || r.Outcome == RefreshUnavailable || r.Outcome == RefreshNotFound) || attempt >= notificationRetries {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay *= 2
	}
}

// notificationRetries and notificationRetryDelay bound how long one notification waits for the registry to show what it announced.
var (
	notificationRetries    = 4
	notificationRetryDelay = 250 * time.Millisecond
)
