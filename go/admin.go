package polytransit

// Operator tools: inspect and replay the "._error" and "._invalid" queues (protocol section 6.4, wiki: Operations).
// AMQP only; there is deliberately no HTTP endpoint. Use a RabbitMQ user that may read "*._error" / "*._invalid" and publish to
// the default exchange, nothing more: the authorization is the broker's, and this code never needs configure rights.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	hReplayCount  = "x-replay-count"
	hReplayedAt   = "x-replayed-at"
	hReplayedFrom = "x-replayed-from"

	// MaxAdminBatch is the most messages one inspect or replay command may handle.
	MaxAdminBatch = 1000
	// MaxAdminScan is how many messages one replay looks at before it reports the search as incomplete.
	MaxAdminScan = 10_000
)

// AdminError is a usage error: a bad queue name, limit or URL. The broker's own errors are returned as they are.
type AdminError struct{ Message string }

func (e *AdminError) Error() string { return e.Message }

// FailedKind is the kind of failure queue.
type FailedKind string

const (
	FailedError   FailedKind = "error"
	FailedInvalid FailedKind = "invalid"
)

// KindOf says which failure queue name this is, or returns an *AdminError.
func KindOf(queue string) (FailedKind, error) {
	switch {
	case strings.HasSuffix(queue, "._error"):
		return FailedError, nil
	case strings.HasSuffix(queue, "._invalid"):
		return FailedInvalid, nil
	}
	return "", &AdminError{fmt.Sprintf("'%s' is not an error or invalid queue (expected a name ending in ._error or ._invalid)", queue)}
}

var failureSuffixRE = regexp.MustCompile(`\._(error|invalid)$`)

// TargetQueue is where a failed message goes back to: its x-original-queue, else the failure queue's name without the suffix.
func TargetQueue(queue string, headers amqp.Table) string {
	if original := headerText(headers[hOriginalQueue]); original != "" {
		return original
	}
	return failureSuffixRE.ReplaceAllString(queue, "")
}

func headerText(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	}
	return fmt.Sprint(v)
}

func headerInt(v any) int {
	n, err := strconv.Atoi(strings.TrimSpace(headerText(v)))
	if err != nil {
		return 0
	}
	return n
}

// FailedMessage describes one failed message. The payload is only filled in when asked for: it may hold sensitive data.
type FailedMessage struct {
	MessageID       string `json:"messageId"`
	Kind            string `json:"kind"`
	Queue           string `json:"queue"`
	OriginalQueue   string `json:"originalQueue"`
	Contract        string `json:"contract,omitempty"`
	ContractVersion string `json:"contractVersion,omitempty"`
	Reason          string `json:"reason,omitempty"`
	FailedAt        string `json:"failedAt,omitempty"`
	Consumer        string `json:"consumer,omitempty"`
	RetryCount      int    `json:"retryCount"`
	ReplayCount     int    `json:"replayCount"`
	SizeBytes       int    `json:"sizeBytes"`
	// Errors lists, for an invalid message, the failing paths only; with ShowPayload the validation text too (it can quote payload values).
	Errors  []map[string]any `json:"errors,omitempty"`
	Payload string           `json:"payload,omitempty"`
}

// DescribeFailed summarizes a message from a failure queue.
func DescribeFailed(queue string, d amqp.Delivery, showPayload bool) (FailedMessage, error) {
	kind, err := KindOf(queue)
	if err != nil {
		return FailedMessage{}, err
	}
	h := d.Headers
	id := d.MessageId
	if id == "" {
		id = headerText(h[hMessageID])
	}
	k := string(kind)
	out := FailedMessage{
		MessageID: id, Kind: k, Queue: queue, OriginalQueue: TargetQueue(queue, h),
		Contract: headerText(h["x-message-type"]), ContractVersion: headerText(h["x-contract-version"]),
		Reason: headerText(h["x-"+k+"-reason"]), FailedAt: headerText(h["x-"+k+"-timestamp"]), Consumer: headerText(h["x-"+k+"-consumer"]),
		RetryCount: headerInt(h[hRetryCount]), ReplayCount: headerInt(h[hReplayCount]), SizeBytes: len(d.Body),
	}
	if kind == FailedInvalid {
		var parsed []map[string]any
		if raw := headerText(h[hInvalidErrors]); raw != "" {
			_ = json.Unmarshal([]byte(raw), &parsed)
		}
		for _, e := range parsed {
			if showPayload {
				out.Errors = append(out.Errors, e)
			} else { // the validation text can quote payload values: by default only say where it failed
				out.Errors = append(out.Errors, map[string]any{"path": e["path"]})
			}
		}
	}
	if showPayload {
		out.Payload = string(d.Body)
	}
	return out, nil
}

// ReplayHeaders are the headers of the replayed copy: failure and retry metadata dropped (full attempts again), x-replay-* recorded
// (the time in UTC), the rest untouched, so the canonical message id, source, correlation and trace context survive.
func ReplayHeaders(queue string, headers amqp.Table, now time.Time) amqp.Table {
	out := amqp.Table{}
	for k, v := range headers {
		if !isFailureHeader(k) {
			out[k] = v
		}
	}
	out[hOriginalQueue] = TargetQueue(queue, headers)
	out[hReplayCount] = strconv.Itoa(headerInt(headers[hReplayCount]) + 1)
	out[hReplayedAt] = now.UTC().Format("2006-01-02T15:04:05.000Z")
	out[hReplayedFrom] = queue
	return out
}

func isFailureHeader(k string) bool {
	for _, p := range []string{"x-error-", "x-invalid-", "x-retry-", "x-death", "x-first-death-"} {
		if strings.HasPrefix(k, p) {
			return true
		}
	}
	return false
}

// ReplayedMessage is a replayed (or, in a dry run, a would-be replayed) message.
type ReplayedMessage struct {
	FailedMessage
	Target string `json:"target"`
}

// ReplayFailure is the message whose republish failed; it stays where it was and the run stopped.
type ReplayFailure struct {
	MessageID string `json:"messageId"`
	Target    string `json:"target"`
	Error     string `json:"error"`
}

// ReplayReport is the outcome of Replay.
type ReplayReport struct {
	DryRun    bool              `json:"dryRun"`
	Replayed  []ReplayedMessage `json:"replayed"`
	NotFound  []string          `json:"notFound"`
	Failed    *ReplayFailure    `json:"failed"`
	Cancelled bool              `json:"cancelled"`
	// Incomplete: the scan limit was reached before the whole queue was searched.
	Incomplete bool `json:"incomplete"`
}

// OK reports whether the run finished cleanly (nothing failed, the search was complete and it was not cancelled).
func (r *ReplayReport) OK() bool { return r.Failed == nil && !r.Incomplete && !r.Cancelled }

// AdminOptions tunes Inspect and Replay.
type AdminOptions struct {
	// Limit bounds the batch: 1 to MaxAdminBatch. Default 20 for Inspect, 10 for Replay.
	Limit int
	// ShowPayload includes payloads and validation text in Inspect.
	ShowPayload bool
	// IDs selects messages by id (Replay); empty means the first Limit messages.
	IDs []string
	// DryRun reports what a replay would do and leaves every message where it is.
	DryRun bool
}

func checkLimit(limit int) error {
	if limit < 1 || limit > MaxAdminBatch {
		return &AdminError{fmt.Sprintf("limit must be between 1 and %d", MaxAdminBatch)}
	}
	return nil
}

func adminChannel(ctx context.Context, url string) (*amqp.Connection, *amqp.Channel, error) {
	if url == "" {
		return nil, nil, &AdminError{"an AMQP URL is required"}
	}
	dialer := &net.Dialer{Timeout: 15 * time.Second}
	conn, err := amqp.DialConfig(url, amqp.Config{Heartbeat: 10 * time.Second, Locale: "en_US",
		Dial:       func(network, addr string) (net.Conn, error) { return dialer.DialContext(ctx, network, addr) }, // Ctrl+C interrupts a dial
		Properties: amqp.Table{"connection_name": "polytransit-admin"}})
	if err != nil {
		return nil, nil, fmt.Errorf("RabbitMQ unavailable: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, nil, err
	}
	return conn, ch, nil
}

// checkQueue fails when the queue does not exist or the user may not read it. A failed passive declare closes the channel, so it
// runs on a channel of its own.
func checkQueue(conn *amqp.Connection, queue string) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if _, err = ch.QueueDeclarePassive(queue, true, false, false, false, nil); err != nil {
		return fmt.Errorf("queue '%s' cannot be used (it does not exist, or this user may not read it): %w", queue, err)
	}
	return nil
}

// InspectFailed peeks at up to Limit messages of an error or invalid queue. They are put back (requeued) afterwards; nothing is consumed.
func InspectFailed(ctx context.Context, amqpURL, queue string, opts AdminOptions) ([]FailedMessage, error) {
	if _, err := KindOf(queue); err != nil {
		return nil, err
	}
	limit := opts.Limit
	if limit == 0 {
		limit = 20
	}
	if err := checkLimit(limit); err != nil {
		return nil, err
	}
	conn, ch, err := adminChannel(ctx, amqpURL)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if err = checkQueue(conn, queue); err != nil {
		return nil, err
	}
	var taken []amqp.Delivery
	for i := 0; i < limit; i++ {
		if ctx.Err() != nil {
			break
		}
		d, ok, err := ch.Get(queue, false)
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		taken = append(taken, d)
	}
	cancelled := ctx.Err() != nil
	out := make([]FailedMessage, 0, len(taken))
	for _, d := range taken {
		m, _ := DescribeFailed(queue, d, opts.ShowPayload)
		out = append(out, m)
	}
	// Give them back in one step: requeueing everything up to the last tag keeps the original order.
	if len(taken) > 0 {
		if err := ch.Nack(taken[len(taken)-1].DeliveryTag, true, true); err != nil {
			return nil, err
		}
	}
	if cancelled {
		return out, ctx.Err() // a short list must not look like a complete one
	}
	return out, nil
}

// ReplayFailed moves failed messages back to the queue they came from. Each message is republished (confirmed, mandatory) before the
// original is acknowledged, so a failure never loses it; a replay killed in between delivers twice, never zero times. A message id
// is replayed at most once per run, even if a running consumer sends it straight back. Cancelling ctx stops between messages.
func ReplayFailed(ctx context.Context, amqpURL, queue string, opts AdminOptions) (*ReplayReport, error) {
	if _, err := KindOf(queue); err != nil {
		return nil, err
	}
	limit := opts.Limit
	if limit == 0 {
		limit = 10
	}
	if err := checkLimit(limit); err != nil {
		return nil, err
	}
	var wanted map[string]bool
	if len(opts.IDs) > 0 {
		wanted = map[string]bool{}
		for _, id := range opts.IDs {
			wanted[id] = true
		}
	}
	report := &ReplayReport{DryRun: opts.DryRun, Replayed: []ReplayedMessage{}, NotFound: []string{}}
	conn, ch, err := adminChannel(ctx, amqpURL)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if err = checkQueue(conn, queue); err != nil {
		return nil, err
	}
	pub, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	if err = pub.Confirm(false); err != nil {
		return nil, err
	}
	returns := pub.NotifyReturn(make(chan amqp.Return, 16))

	var held []uint64 // delivery tags still unsettled; given back at the end
	seen := map[string]bool{}
	exhausted := false
	budget := limit
	for scanned := 0; budget > 0; scanned++ {
		if scanned >= MaxAdminScan {
			report.Incomplete = true
			break
		}
		if ctx.Err() != nil {
			report.Cancelled = true
			break
		}
		d, ok, err := ch.Get(queue, false)
		if err != nil {
			return report, err
		}
		if !ok {
			exhausted = true
			break
		}
		held = append(held, d.DeliveryTag)
		id := d.MessageId
		if id == "" {
			id = headerText(d.Headers[hMessageID])
		}
		if (wanted != nil && !wanted[id]) || (id != "" && seen[id]) { // seen: a running consumer bounced it straight back
			continue
		}
		budget--
		if id != "" {
			seen[id] = true
		}
		summary, _ := DescribeFailed(queue, d, false)
		target := TargetQueue(queue, d.Headers)
		if opts.DryRun {
			report.Replayed = append(report.Replayed, ReplayedMessage{summary, target})
			continue
		}
		if err := replayOne(ctx, pub, returns, queue, target, d); err != nil {
			if ctx.Err() != nil { // Ctrl+C between the check and the publish: a clean stop, not a failure
				report.Cancelled = true
				break
			}
			report.Failed = &ReplayFailure{MessageID: id, Target: target, Error: err.Error()}
			break
		}
		if err := ch.Ack(d.DeliveryTag, false); err != nil {
			// The copy is on the target queue but the original could not be acknowledged: it will be redelivered, so a duplicate follows.
			report.Failed = &ReplayFailure{MessageID: id, Target: target,
				Error: "the copy was delivered but the original could not be acknowledged, so it stays in the queue and a duplicate will exist: " + err.Error()}
			break
		}
		held = removeTag(held, d.DeliveryTag)
		report.Replayed = append(report.Replayed, ReplayedMessage{summary, target})
	}
	if wanted != nil && exhausted {
		for id := range wanted {
			if !seen[id] {
				report.NotFound = append(report.NotFound, id)
			}
		}
		sort.Strings(report.NotFound)
	}
	for _, tag := range held { // whatever was looked at but not replayed goes back
		_ = ch.Nack(tag, false, true)
	}
	return report, nil
}

func removeTag(tags []uint64, tag uint64) []uint64 {
	for i, t := range tags {
		if t == tag {
			return append(tags[:i], tags[i+1:]...)
		}
	}
	return tags
}

// replayOne publishes a confirmed, mandatory copy to the default exchange: a missing target queue fails (the original stays), never drops.
func replayOne(ctx context.Context, pub *amqp.Channel, returns <-chan amqp.Return, queue, target string, d amqp.Delivery) error {
	dc, err := pub.PublishWithDeferredConfirmWithContext(ctx, "", target, true, false, amqp.Publishing{
		ContentType: d.ContentType, ContentEncoding: d.ContentEncoding, MessageId: d.MessageId, DeliveryMode: amqp.Persistent,
		Headers: ReplayHeaders(queue, d.Headers, time.Now()), Body: d.Body,
	})
	if err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	acked, err := dc.WaitContext(cctx)
	if err != nil {
		return fmt.Errorf("the broker did not confirm the copy: %w", err)
	}
	if !acked {
		return errors.New("the broker refused the copy")
	}
	select { // the broker sends basic.return before the confirm, so a returned message is already here
	case <-returns:
		return fmt.Errorf("queue '%s' does not exist (message returned)", target)
	default:
	}
	return nil
}
