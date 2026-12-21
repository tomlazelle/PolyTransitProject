// Request/response on a real AWS account (#402, #295, docs/live-cloud.md, docs/request-response-cloud-design.md): the Go twin of python/tests/test_requests_live.py.
// Gated by POLYTRANSIT_AWS_REAL=1; the requesting process creates its own short-lived reply queue and deletes it at a graceful stop.
package awssnssqs

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func TestRealAWSARequestGetsItsAnswerAndTheReplyQueueLivesOnlyWhileTheProcessRuns(t *testing.T) {
	r := newRealRig(t)
	contract := liveContract("req")
	server, caller := fmt.Sprintf("goreqsrv%d", rand.Int31()), fmt.Sprintf("goreqcal%d", rand.Int31())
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
	commandQueue, err := CommandQueueFor(realPrefix, server, contract)
	must(t, err)
	r.queues = append(r.queues, commandQueue, ParkingQueueFor(commandQueue))
	asker := r.bus(caller, contract, nil, false, false, false, 1)
	must(t, asker.Requests(contract+":1.0", contract+".answer:1.0", polytransit.Unvalidated()))
	_, sqsc := r.clients()
	ctx := context.Background()
	replyPrefix := ReplyQueuePrefixFor(realPrefix, caller)
	// No listing before the first request: a ListQueues by a prefix that matches nothing yet keeps answering empty for over a minute on a real account.
	replyQueues := func() int {
		out, err := sqsc.ListQueues(ctx, &sqs.ListQueuesInput{QueueNamePrefix: aws.String(realPrefix + caller)})
		must(t, err)
		n := 0
		for _, u := range out.QueueUrls {
			if strings.HasPrefix(u[strings.LastIndex(u, "/")+1:], replyPrefix) {
				n++
			}
		}
		return n
	}
	stopped := false
	defer func() {
		if !stopped {
			asker.Stop(ctx)
			responder.Stop(ctx)
		}
	}()
	must(t, responder.Start(ctx))
	must(t, asker.Start(ctx))
	var out []byte
	deadline := time.Now().Add(90 * time.Second)
	for {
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
	seen := 0
	for i := 0; i < 40 && seen != 1; i++ { // listings are eventually consistent
		if seen = replyQueues(); seen != 1 {
			time.Sleep(time.Second)
		}
	}
	if seen != 1 {
		t.Fatalf("%d reply queues, want 1", seen)
	}
	_, err = asker.Request(ctx, contract, server, map[string]int{"n": -1}, 30*time.Second)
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
	if _, err := asker.Request(ctx, contract, "nobodyhome", map[string]int{"n": 1}, 5*time.Second); !errors.Is(err, polytransit.ErrEndpointNotFound) { // reported, never created
		t.Fatalf("want EndpointNotFound, got %v", err)
	}
	asker.Stop(ctx)
	responder.Stop(ctx)
	stopped = true
	left := -1
	for i := 0; i < 40; i++ { // SQS keeps listing a deleted queue for up to a minute
		if left = replyQueues(); left == 0 {
			break
		}
		time.Sleep(3 * time.Second)
	}
	if left != 0 {
		t.Fatalf("%d reply queues left after a graceful stop", left)
	}
}
