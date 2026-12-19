package azureservicebus

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

// Request/response (docs/request-response-cloud-design.md). The emulator has the session-enabled reply queues azapp1._reply and azapp2._reply
// and four of the eight command queues azapp1/conf.cmd0.. conf.cmd7 are used here (the other tests use the rest).

const sessionA = "0123456789abcdef0123456789abcdef"

func TestNamesTheReplyQueueAndAddressLikeTheDotNetAdapter(t *testing.T) {
	q, err := ReplyQueueFor("billing")
	if err != nil || q != "billing._reply" {
		t.Fatalf("%q, %v", q, err)
	}
	q, s, err := ReplyTargetFor("billing._reply." + sessionA)
	if err != nil || q != "billing._reply" || s != sessionA {
		t.Fatalf("%q %q %v", q, s, err)
	}
	for _, bad := range []string{"", "billing._reply", "billing._reply.XYZ", "amq.x._reply." + sessionA, "bill ing._reply." + sessionA, "billing._reply." + sessionA + "0"} {
		if _, _, err := ReplyTargetFor(bad); err == nil {
			t.Errorf("%q was accepted as a reply address", bad)
		}
	}
	tr, _ := New("app", Options{ConnectionString: "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=v;"})
	if tr.ValidateReplyOwner("bad name") == nil || tr.ValidateReplyOwner("app") != nil {
		t.Error("reply owner validation")
	}
	if tr.ReplyAddress() != "" {
		t.Error("an address before start")
	}
}

func requestPair(t *testing.T, contract string, handler polytransit.ResponseHandler) (responder, caller *polytransit.Messaging) {
	t.Helper()
	responder, _ = cmdBus(t, "azapp1", contract, nil, false, nil)
	must(t, responder.Responds(contract+":1.0", contract+".answer:1.0", handler, polytransit.Unvalidated()))
	caller, _ = cmdBus(t, "azapp2", contract, nil, false, nil)
	must(t, caller.Requests(contract+":1.0", contract+".answer:1.0", polytransit.Unvalidated()))
	return responder, caller
}

func TestARequestGetsItsResponseThroughTheSessionAndAFailureIsReported(t *testing.T) {
	needEmulator(t)
	contract := nextCommand(t)
	responder, caller := requestPair(t, contract, func(_ context.Context, m *polytransit.Message) (any, error) {
		var in map[string]int
		if err := m.Decode(&in); err != nil {
			return nil, err
		}
		if in["n"] < 0 {
			f, _ := polytransit.NewRequestFailure("negative", "no negatives")
			return nil, f
		}
		return map[string]int{"doubled": in["n"] * 2}, nil
	})
	start(t, responder, caller)
	out, err := caller.Request(context.Background(), contract, "azapp1", map[string]int{"n": 21}, 20*time.Second)
	if err != nil || string(out) != `{"doubled":42}` {
		t.Fatalf("response %s (%v)", out, err)
	}
	_, err = caller.Request(context.Background(), contract, "azapp1", map[string]int{"n": -1}, 20*time.Second)
	var rf *polytransit.RequestFailedError
	if !errors.As(err, &rf) || rf.Code != "negative" {
		t.Fatalf("want a failed response, got %v", err)
	}
}

func TestARequestToNobodyTimesOutAndALateReplyIsHarmless(t *testing.T) {
	needEmulator(t)
	contract := nextCommand(t)
	responder, caller := requestPair(t, contract, func(context.Context, *polytransit.Message) (any, error) {
		time.Sleep(4 * time.Second)
		return map[string]int{"late": 1}, nil
	})
	start(t, responder, caller)
	_, err := caller.Request(context.Background(), contract, "azapp1", map[string]int{"n": 1}, 2*time.Second)
	if !errors.Is(err, polytransit.ErrRequestTimeout) {
		t.Fatalf("want a timeout, got %v", err)
	}
	time.Sleep(3 * time.Second) // the late response arrives in the session and is ignored
	out, err := caller.Request(context.Background(), contract, "azapp1", map[string]int{"n": 2}, 20*time.Second)
	if err != nil || string(out) != `{"late":1}` {
		t.Fatalf("the next request: %s (%v)", out, err)
	}
}

func TestARequestingApplicationWithoutAReplyQueueFailsStartupNamingIt(t *testing.T) {
	needEmulator(t)
	contract := "conf.cmdnone"                                  // never reaches a queue: the caller fails at startup, and the emulator's command queues are few
	caller, _ := cmdBus(t, "azapp3", contract, nil, false, nil) // the emulator has no azapp3._reply
	must(t, caller.Requests(contract+":1.0", contract+".answer:1.0", polytransit.Unvalidated()))
	err := caller.Start(context.Background())
	_ = caller.Stop(context.Background())
	var missing *polytransit.ResourceMissingError
	if !errors.As(err, &missing) || missing.Resource != "azapp3._reply" {
		t.Fatalf("want a missing reply queue, got %v", err)
	}
}

// A request written the way the .NET transport writes one is answered into the session its x-reply-to names, with the response headers the
// .NET caller reads.
func TestAnswersARawRequestIntoTheCallersSessionLikeTheDotNetAdapter(t *testing.T) {
	needEmulator(t)
	contract := nextCommand(t)
	responder, _ := cmdBus(t, "azapp1", contract, nil, false, nil)
	must(t, responder.Responds(contract+":1.0", contract+".answer:1.0", func(context.Context, *polytransit.Message) (any, error) {
		return map[string]string{"text": "from go"}, nil
	}, polytransit.Unvalidated()))
	start(t, responder)

	client, err := azservicebus.NewClientFromConnectionString(emulatorCS, nil)
	must(t, err)
	defer client.Close(context.Background())
	sessionID := "feedfacefeedfacefeedfacefeedfa01"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rx, err := client.AcceptSessionForQueue(ctx, "azapp2._reply", sessionID, &azservicebus.SessionReceiverOptions{ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete})
	must(t, err)
	defer rx.Close(context.Background())

	reqID := "6f1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a11"
	envelope, _ := json.Marshal(map[string]any{"messageId": reqID, "messageType": contract, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z",
		"source": "azapp2", "correlationId": "req-corr", "payload": map[string]int{"n": 1}})
	s, err := client.NewSender("azapp1/"+contract+"._command", nil)
	must(t, err)
	ct, corr, ttl := "application/json", "req-corr", time.Minute
	must(t, s.SendMessage(ctx, &azservicebus.Message{Body: envelope, ContentType: &ct, MessageID: &reqID, CorrelationID: &corr, TimeToLive: &ttl, ApplicationProperties: map[string]any{
		"x-message-id": reqID, "x-message-type": contract, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "azapp2", "x-correlation-id": "req-corr",
		"x-message-kind": "request", "x-reply-to": "azapp2._reply." + sessionID, "x-expires-at": time.Now().Add(time.Minute).UTC().Format("2006-01-02T15:04:05.000Z")}}, nil))
	_ = s.Close(context.Background())

	msgs, err := rx.ReceiveMessages(ctx, 1, nil)
	must(t, err)
	props := headersOf(msgs[0].ApplicationProperties)
	if props["x-message-kind"] != "response" || props["x-reply-status"] != "ok" || strings.ToLower(props["x-in-reply-to"]) != reqID || props["x-causation-id"] != reqID || props["x-correlation-id"] != "req-corr" {
		t.Errorf("response headers %v", props)
	}
	if msgs[0].SessionID == nil || *msgs[0].SessionID != sessionID || msgs[0].MessageID != props["x-message-id"] {
		t.Errorf("session %v, broker id %q", msgs[0].SessionID, msgs[0].MessageID)
	}
	var env struct{ Payload map[string]string }
	must(t, json.Unmarshal(msgs[0].Body, &env))
	if env.Payload["text"] != "from go" {
		t.Errorf("body %s", msgs[0].Body)
	}
}

// A raw responder (the .NET transport's wire) answers a Go request: the request carries its reply address, its kind and a TTL, and the response
// is matched by x-in-reply-to.
func TestTheCallerReadsAResponseWrittenLikeTheDotNetAdapterAndSendsTheRequestWithItsTimeout(t *testing.T) {
	needEmulator(t)
	contract := nextCommand(t)
	_, caller := requestPair(t, contract, func(context.Context, *polytransit.Message) (any, error) { return nil, nil })
	start(t, caller) // the responder side is the raw peer below

	client, err := azservicebus.NewClientFromConnectionString(emulatorCS, nil)
	must(t, err)
	defer client.Close(context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	done := make(chan error, 1)
	var out json.RawMessage
	go func() {
		var e error
		out, e = caller.Request(ctx, contract, "azapp1", map[string]int{"n": 5}, 20*time.Second)
		done <- e
	}()

	rq, err := client.NewReceiverForQueue("azapp1/"+contract+"._command", nil)
	must(t, err)
	defer rq.Close(context.Background())
	msgs, err := rq.ReceiveMessages(ctx, 1, nil)
	must(t, err)
	req := msgs[0]
	must(t, rq.CompleteMessage(ctx, req, nil))
	props := headersOf(req.ApplicationProperties)
	if props["x-message-kind"] != "request" || props["x-expires-at"] == "" || !strings.HasPrefix(props["x-reply-to"], "azapp2._reply.") {
		t.Fatalf("request headers %v", props)
	}
	if req.TimeToLive == nil || *req.TimeToLive <= 0 || *req.TimeToLive > 20*time.Second {
		t.Errorf("request time to live %v: it must carry the caller's timeout", req.TimeToLive)
	}
	replyQueue, session, err := ReplyTargetFor(props["x-reply-to"])
	must(t, err)
	respID := "0b1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a22"
	reqID := props["x-message-id"]
	body, _ := json.Marshal(map[string]any{"messageId": respID, "messageType": contract + ".answer", "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z",
		"source": "azapp1", "correlationId": props["x-correlation-id"], "causationId": reqID, "payload": map[string]int{"doubled": 10}})
	s, err := client.NewSender(replyQueue, nil)
	must(t, err)
	ct, rttl := "application/json", time.Minute
	must(t, s.SendMessage(ctx, &azservicebus.Message{Body: body, ContentType: &ct, MessageID: &respID, SessionID: &session, TimeToLive: &rttl, ApplicationProperties: map[string]any{
		"x-message-id": respID, "x-message-type": contract + ".answer", "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "azapp1",
		"x-correlation-id": props["x-correlation-id"], "x-causation-id": reqID, "x-message-kind": "response", "x-in-reply-to": reqID, "x-reply-status": "ok"}}, nil))
	_ = s.Close(context.Background())
	if err := <-done; err != nil || string(out) != `{"doubled":10}` {
		t.Fatalf("response %s (%v)", out, err)
	}
}
