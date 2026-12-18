package polytransit

// The normalized failed-message record every transport reports (docs/failed-messages-design.md), the same shape as the .NET
// FailedMessageRecord and the Python and TypeScript ones. The Azure Service Bus and AWS SNS/SQS adapter modules produce these;
// this file imports no cloud SDK.
//
// Absent means "the broker does not give this", never a default: a pointer field a message does not carry is nil. The payload is
// only present when it was explicitly asked for.

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// FailureStage says where in the delivery a message failed. A nil stage on a record means the broker moved the message without telling why.
type FailureStage string

const (
	StagePublishToSubscription FailureStage = "publish-to-subscription" // the broker could not deliver it to a subscription
	StageConsumerProcessing    FailureStage = "consumer-processing"     // consumer processing failed and its attempts were exhausted
	StageValidation            FailureStage = "validation"              // the message broke its contract
	StageForwarding            FailureStage = "forwarding"              // the broker moved it between entities (a transfer dead-letter queue)
)

// FailedMessageRecord is one failed message as an operator sees it. Pointer fields are nil when the broker does not give the value.
type FailedMessageRecord struct {
	MessageID           *string
	Contract            *string
	ContractVersion     *string
	SourceApplication   *string
	ConsumerApplication *string
	OriginalDestination string
	FailureStage        *FailureStage
	Provider            string
	NativeAddress       string
	FirstFailedAt       *string // UTC, yyyy-MM-ddTHH:mm:ss.fffZ
	LastFailedAt        *string
	Attempts            *int
	NativeReason        *string
	NativeDescription   *string
	Diagnostics         *string
	CorrelationID       *string
	CausationID         *string
	Traceparent         *string
	ReplayCount         int
	LastReplayedAt      *string
	ReplayedFrom        *string
	PayloadRetrievable  bool
	SizeBytes           int
	Payload             *string // only when the payload was asked for
}

// FailedMessageCount is how many failed messages an entity holds. Exact is false when counting stopped at a scan limit (the true
// number is at least Count) or the broker only estimates; Method says where the number came from ("management-api", "peek", "sqs-approximate").
type FailedMessageCount struct {
	Count  int
	Exact  bool
	Method string
}

// MaxFailedMessageLimit is the most messages one inspect or replay call handles.
const MaxFailedMessageLimit = 1000

// Str returns a pointer to s, or nil when s is empty.
func Str(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// ParseCount reads a non-negative integer written with ASCII digits; anything else is unknown (a header a foreign writer garbled is not an error).
func ParseCount(text string) (int, bool) {
	if text == "" {
		return 0, false
	}
	for _, r := range text {
		if r < '0' || r > '9' {
			return 0, false
		}
	}
	n, err := strconv.Atoi(text)
	return n, err == nil
}

// UTCText formats a timestamp as UTC yyyy-MM-ddTHH:mm:ss.fffZ, or nil when the text is not one (nothing is guessed).
func UTCText(value string) *string {
	t := strings.TrimSpace(value)
	if len(t) < 16 || t[4] != '-' || t[7] != '-' || t[10] != 'T' {
		return nil
	}
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05.999999999", "2006-01-02T15:04"} {
		if parsed, err := time.Parse(layout, t); err == nil {
			s := parsed.UTC().Format("2006-01-02T15:04:05.000Z")
			return &s
		}
	}
	return nil
}

// InvalidDiagnostics: the validation text can quote payload values, so unless the payload was asked for only the failing paths are shown.
func InvalidDiagnostics(raw string, showPayload bool) *string {
	if raw == "" {
		return nil
	}
	if showPayload {
		return &raw
	}
	var errs []map[string]any
	if json.Unmarshal([]byte(raw), &errs) != nil {
		return nil
	}
	paths := make([]map[string]string, 0, len(errs))
	for _, e := range errs {
		if p, ok := e["path"].(string); ok {
			paths = append(paths, map[string]string{"path": p})
		}
	}
	out, _ := json.Marshal(paths)
	s := string(out)
	return &s
}

// CheckFailedMessageLimit validates a limit (1 to 1000); what names it in the message.
func CheckFailedMessageLimit(limit int, what string) error {
	if limit < 1 || limit > MaxFailedMessageLimit {
		return fmt.Errorf("%s must be between 1 and %d", what, MaxFailedMessageLimit)
	}
	return nil
}
