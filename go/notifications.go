package polytransit

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"
)

// Contract-change notifications from the registry (docs: Contract notifications).
//
// A notification is a reference only ("name:version with this hash was published"), never schema bytes. It is best effort: it can be
// duplicated (dropped here), delayed, reordered or lost, so treat it as a hint to fetch the authoritative contract from the registry.

// NotificationExchange is the fanout exchange the registry publishes notifications to.
const NotificationExchange = "polytransit.contracts"

const notificationEventType = "contract.published"

// ContractPublished is a "contract published" notification.
type ContractPublished struct {
	EventID     string
	Name        string
	Version     string
	Hash        string
	PublishedAt time.Time
}

// Identity is the contract the notification names.
func (e ContractPublished) Identity() ContractIdentity {
	return ContractIdentity{Name: e.Name, Version: e.Version}
}

// NotificationParseResult says what a notification body is.
type NotificationParseResult string

const (
	NotificationEvent   NotificationParseResult = "event"   // a valid contract.published notification
	NotificationIgnored NotificationParseResult = "ignored" // an unknown type (forward compatibility), not an error
	NotificationInvalid NotificationParseResult = "invalid" // malformed
)

var (
	notifyUUIDRE = regexp.MustCompile(`^(?i)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	// RFC 3339 date-time: an explicit offset is required, so the instant never depends on the reader's time zone.
	dateTimeRE = regexp.MustCompile(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?([Zz]|[+-]\d\d:\d\d)$`)
)

// ParseNotification classifies a notification body. Unknown extra fields are ignored and an embedded schema is never used. The error
// is set only for NotificationInvalid and says which field is wrong.
func ParseNotification(body []byte) (ContractPublished, NotificationParseResult, error) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(body, &doc); err != nil {
		if _, isType := err.(*json.UnmarshalTypeError); isType {
			return ContractPublished{}, NotificationInvalid, fmt.Errorf("the body must be a JSON object")
		}
		return ContractPublished{}, NotificationInvalid, fmt.Errorf("the body is not valid JSON: %v", err)
	}
	if doc == nil {
		return ContractPublished{}, NotificationInvalid, fmt.Errorf("the body must be a JSON object")
	}
	text := func(k string) (string, bool) {
		raw, ok := doc[k]
		if !ok {
			return "", false
		}
		var s string
		if json.Unmarshal(raw, &s) != nil {
			return "", false
		}
		return s, true
	}
	typ, ok := text("type")
	if !ok {
		return ContractPublished{}, NotificationInvalid, fmt.Errorf("type is required")
	}
	if typ != notificationEventType {
		return ContractPublished{}, NotificationIgnored, nil
	}
	invalid := func(msg string) (ContractPublished, NotificationParseResult, error) {
		return ContractPublished{}, NotificationInvalid, fmt.Errorf("%s", msg)
	}
	eventID, ok := text("eventId")
	if !ok || !notifyUUIDRE.MatchString(eventID) {
		return invalid("eventId must be a UUID string")
	}
	name, _ := text("name")
	if _, err := ParseContract(name + ":1.0"); err != nil || name == "" {
		return invalid("name must be a valid contract name")
	}
	version, _ := text("version")
	if _, err := ParseContract("a.b:" + version); err != nil || version == "" {
		return invalid("version must be dotted numeric, such as 1.0")
	}
	hash, ok := text("hash")
	if !ok || !hashRE.MatchString(hash) {
		return invalid("hash must be sha256: followed by 64 lowercase hex digits")
	}
	published, _ := text("publishedAt")
	at, err := time.Parse(time.RFC3339Nano, strings.TrimSuffix(published, "z")+map[bool]string{true: "Z", false: ""}[strings.HasSuffix(published, "z")])
	if !dateTimeRE.MatchString(published) || err != nil {
		return invalid("publishedAt must be an RFC 3339 date-time")
	}
	return ContractPublished{EventID: eventID, Name: name, Version: version, Hash: hash, PublishedAt: at.UTC()}, NotificationEvent, nil
}

// notificationDeduper remembers the most recent distinct event ids. A repeat does not refresh its position.
type notificationDeduper struct {
	mu       sync.Mutex
	capacity int
	seen     map[string]bool
	order    []string
}

func newNotificationDeduper(capacity int) *notificationDeduper {
	return &notificationDeduper{capacity: capacity, seen: map[string]bool{}}
}

// tryAdd reports whether eventID is new.
func (d *notificationDeduper) tryAdd(eventID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.seen[eventID] {
		return false
	}
	d.seen[eventID] = true
	d.order = append(d.order, eventID)
	for len(d.order) > d.capacity {
		delete(d.seen, d.order[0])
		d.order = d.order[1:]
	}
	return true
}
