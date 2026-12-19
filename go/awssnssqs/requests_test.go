package awssnssqs

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

// Request/response (docs/request-response-cloud-design.md): a short-lived reply queue per process, created by the first request.

const hexA = "0123456789abcdef0123456789abcdef"

func TestNamesTheReplyQueueAndAddressLikeTheDotNetAdapter(t *testing.T) {
	q, err := ReplyQueueFor("pt-", "billing._reply."+hexA)
	if err != nil || q != "pt-billing__reply__"+hexA {
		t.Fatalf("%q, %v", q, err)
	}
	q, err = ReplyQueueFor("pt-", "my.app_x._reply."+hexA)
	if err != nil || q != "pt-my_papp_ux__reply__"+hexA {
		t.Fatalf("escaped: %q, %v", q, err)
	}
	for _, bad := range []string{"", "billing._reply", "billing._reply.XYZ", "amq.x._reply." + hexA, "billing._reply." + hexA + "0"} {
		if _, err := ReplyQueueFor("pt-", bad); err == nil {
			t.Errorf("%q was accepted as a reply address", bad)
		}
	}
	if ReplyQueuePrefixFor("pt-", "billing") != "pt-billing__reply__" {
		t.Error("reply queue prefix")
	}
	tr, _ := New("app", Options{})
	if tr.ReplyAddress() != "" {
		t.Error("an address before start")
	}
}

func requestPair(t *testing.T, responderApp, callerApp, contract string, handler polytransit.ResponseHandler, tune func(*polytransit.Config, *Options)) (responder, caller *polytransit.Messaging, callerTransport *Transport) {
	t.Helper()
	responder, _ = cmdBus(t, responderApp, contract, nil, false, tune)
	must(t, responder.Responds(contract+":1.0", contract+".answer:1.0", handler, polytransit.Unvalidated()))
	caller, callerTransport = cmdBus(t, callerApp, contract, nil, false, tune)
	must(t, caller.Requests(contract+":1.0", contract+".answer:1.0", polytransit.Unvalidated()))
	return responder, caller, callerTransport
}

func queueExists(t *testing.T, name string) bool {
	t.Helper()
	_, sqsc := rawClients(t)
	_, err := sqsc.GetQueueUrl(context.Background(), &sqs.GetQueueUrlInput{QueueName: aws.String(name)})
	if err != nil && !noQueueCodes[codeOf(err)] {
		t.Fatal(err)
	}
	return err == nil
}

func TestARequestGetsItsResponseAndTheReplyQueueIsCreatedByTheFirstRequestAndDeletedAtStop(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	responder, caller, tr := requestPair(t, "awapp1", "awcaller1", contract, func(_ context.Context, m *polytransit.Message) (any, error) {
		var in map[string]int
		if err := m.Decode(&in); err != nil {
			return nil, err
		}
		if in["n"] < 0 {
			f, _ := polytransit.NewRequestFailure("negative", "no negatives")
			return nil, f
		}
		return map[string]int{"doubled": in["n"] * 2}, nil
	}, nil)
	start(t, responder, caller)
	address := tr.ReplyAddress()
	queue, err := ReplyQueueFor("pt-", address)
	must(t, err)
	if queueExists(t, queue) {
		t.Fatal("the reply queue exists before the first request")
	}
	out, err := caller.Request(context.Background(), contract, "awapp1", map[string]int{"n": 21}, 20*time.Second)
	if err != nil || string(out) != `{"doubled":42}` {
		t.Fatalf("response %s (%v)", out, err)
	}
	if !queueExists(t, queue) {
		t.Fatal("the first request did not create the reply queue")
	}
	_, err = caller.Request(context.Background(), contract, "awapp1", map[string]int{"n": -1}, 20*time.Second)
	var rf *polytransit.RequestFailedError
	if !errors.As(err, &rf) || rf.Code != "negative" {
		t.Fatalf("want a failed response, got %v", err)
	}
	must(t, caller.Stop(context.Background()))
	if queueExists(t, queue) {
		t.Error("the reply queue survived a graceful stop")
	}
}

func TestARequestToAnEndpointWithoutAWorkerTimesOutAndALateReplyIsHarmless(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	responder, caller, _ := requestPair(t, "awapp1", "awcaller2", contract, func(context.Context, *polytransit.Message) (any, error) {
		time.Sleep(4 * time.Second)
		return map[string]int{"late": 1}, nil
	}, nil)
	start(t, responder, caller)
	_, err := caller.Request(context.Background(), contract, "awapp1", map[string]int{"n": 1}, 2*time.Second)
	if !errors.Is(err, polytransit.ErrRequestTimeout) {
		t.Fatalf("want a timeout, got %v", err)
	}
	time.Sleep(3 * time.Second) // the late response lands on the queue, nobody is pending, and the next request must not mistake it for its own
	out, err := caller.Request(context.Background(), contract, "awapp1", map[string]int{"n": 2}, 20*time.Second)
	if err != nil || string(out) != `{"late":1}` {
		t.Fatalf("the next request: %s (%v)", out, err)
	}
}

func TestARequestToAMissingEndpointIsUnroutableAndLeavesNothingPending(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	caller, _ := cmdBus(t, "awcaller3", contract, nil, false, nil)
	must(t, caller.Requests(contract+":1.0", contract+".answer:1.0", polytransit.Unvalidated()))
	start(t, caller)
	_, err := caller.Request(context.Background(), contract, "nobody", map[string]int{"n": 1}, 5*time.Second)
	var enf *polytransit.EndpointNotFoundError
	if !errors.As(err, &enf) {
		t.Fatalf("want EndpointNotFoundError, got %v", err)
	}
}

// A request written the way the .NET transport writes one is answered to the queue its x-reply-to names, with the response headers the .NET
// caller reads.
func TestAnswersARawRequestToTheCallersReplyQueueLikeTheDotNetAdapter(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	responder, _ := cmdBus(t, "awapp1", contract, nil, false, nil)
	must(t, responder.Responds(contract+":1.0", contract+".answer:1.0", func(context.Context, *polytransit.Message) (any, error) {
		return map[string]string{"text": "from go"}, nil
	}, polytransit.Unvalidated()))
	start(t, responder)
	_, sqsc := rawClients(t)
	ctx := context.Background()
	replyAddress := "awraw._reply." + hexA
	replyQueue, err := ReplyQueueFor("pt-", replyAddress)
	must(t, err)
	rq, err := sqsc.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(replyQueue)})
	must(t, err)
	defer sqsc.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: rq.QueueUrl})
	cmdQueue, _ := CommandQueueFor("pt-", "awapp1", contract)
	cq, err := sqsc.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(cmdQueue)})
	must(t, err)

	reqID := "6f1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a31"
	envelope, _ := json.Marshal(map[string]any{"messageId": reqID, "messageType": contract, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z",
		"source": "awraw", "correlationId": "req-corr", "payload": map[string]int{"n": 1}})
	h, _ := json.Marshal(map[string]string{"x-message-id": reqID, "x-message-type": contract, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "awraw",
		"x-correlation-id": "req-corr", "x-message-kind": "request", "x-reply-to": replyAddress, "x-expires-at": time.Now().Add(time.Minute).UTC().Format("2006-01-02T15:04:05.000Z")})
	_, err = sqsc.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: cq.QueueUrl, MessageBody: aws.String(string(envelope)),
		MessageAttributes: map[string]sqstypes.MessageAttributeValue{HeadersAttribute: sqsStringAttr(string(h))}})
	must(t, err)

	var raw sqstypes.Message
	until(t, "the response", 30*time.Second, func() bool {
		r, err := sqsc.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: rq.QueueUrl, WaitTimeSeconds: 1, MessageAttributeNames: []string{"All"}})
		if err == nil && len(r.Messages) > 0 {
			raw = r.Messages[0]
			return true
		}
		return false
	})
	var headers map[string]string
	must(t, json.Unmarshal([]byte(aws.ToString(raw.MessageAttributes[HeadersAttribute].StringValue)), &headers))
	if headers["x-message-kind"] != "response" || headers["x-reply-status"] != "ok" || strings.ToLower(headers["x-in-reply-to"]) != reqID || headers["x-causation-id"] != reqID || headers["x-correlation-id"] != "req-corr" {
		t.Errorf("response headers %v", headers)
	}
	var env struct{ Payload map[string]string }
	must(t, json.Unmarshal([]byte(aws.ToString(raw.Body)), &env))
	if env.Payload["text"] != "from go" {
		t.Errorf("body %s", aws.ToString(raw.Body))
	}
}

// A raw responder (the .NET transport's wire) answers a Go request: the request carries its reply address and kind, and the response is matched
// by x-in-reply-to.
func TestTheCallerReadsAResponseWrittenLikeTheDotNetAdapter(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	caller, _ := cmdBus(t, "awcaller4", contract, nil, false, nil)
	must(t, caller.Requests(contract+":1.0", contract+".answer:1.0", polytransit.Unvalidated()))
	// The endpoint's queue is created by the raw peer: the .NET responder would have provisioned it.
	_, sqsc := rawClients(t)
	ctx := context.Background()
	cmdQueue, _ := CommandQueueFor("pt-", "awraw", contract)
	cq, err := sqsc.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(cmdQueue)})
	must(t, err)
	start(t, caller)

	done := make(chan error, 1)
	var out json.RawMessage
	go func() {
		var e error
		out, e = caller.Request(ctx, contract, "awraw", map[string]int{"n": 5}, 30*time.Second)
		done <- e
	}()
	var req sqstypes.Message
	until(t, "the request", 30*time.Second, func() bool {
		r, err := sqsc.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: cq.QueueUrl, WaitTimeSeconds: 1, MessageAttributeNames: []string{"All"}})
		if err == nil && len(r.Messages) > 0 {
			req = r.Messages[0]
			return true
		}
		return false
	})
	var props map[string]string
	must(t, json.Unmarshal([]byte(aws.ToString(req.MessageAttributes[HeadersAttribute].StringValue)), &props))
	if props["x-message-kind"] != "request" || props["x-expires-at"] == "" || !strings.HasPrefix(props["x-reply-to"], "awcaller4._reply.") {
		t.Fatalf("request headers %v", props)
	}
	replyQueue, err := ReplyQueueFor("pt-", props["x-reply-to"])
	must(t, err)
	ru, err := sqsc.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(replyQueue)})
	must(t, err)
	respID, reqID := "0b1d7c1e-3c3a-4b6e-9a55-0d2f7b1c9a32", props["x-message-id"]
	body, _ := json.Marshal(map[string]any{"messageId": respID, "messageType": contract + ".answer", "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z",
		"source": "awraw", "correlationId": props["x-correlation-id"], "causationId": reqID, "payload": map[string]int{"doubled": 10}})
	h, _ := json.Marshal(map[string]string{"x-message-id": respID, "x-message-type": contract + ".answer", "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "awraw",
		"x-correlation-id": props["x-correlation-id"], "x-causation-id": reqID, "x-message-kind": "response", "x-in-reply-to": reqID, "x-reply-status": "ok"})
	_, err = sqsc.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: ru.QueueUrl, MessageBody: aws.String(string(body)),
		MessageAttributes: map[string]sqstypes.MessageAttributeValue{HeadersAttribute: sqsStringAttr(string(h))}})
	must(t, err)
	if err := <-done; err != nil || string(out) != `{"doubled":10}` {
		t.Fatalf("response %s (%v)", out, err)
	}
}

func TestAStartDoesNotSweepAFreshReplyQueueOfTheSameApplication(t *testing.T) {
	needLocalStack(t)
	contract := contractName()
	_, sqsc := rawClients(t)
	sibling := "pt-awcaller5__reply__" + hexA
	u, err := sqsc.CreateQueue(context.Background(), &sqs.CreateQueueInput{QueueName: aws.String(sibling)})
	must(t, err)
	defer sqsc.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: u.QueueUrl})
	caller, _ := cmdBus(t, "awcaller5", contract, nil, false, nil)
	must(t, caller.Requests(contract+":1.0", contract+".answer:1.0", polytransit.Unvalidated()))
	start(t, caller)
	if !queueExists(t, sibling) {
		t.Error("a fresh reply queue of a sibling instance was deleted as abandoned")
	}
}
