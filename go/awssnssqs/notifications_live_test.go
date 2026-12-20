// Contract notifications on a real AWS account (#295, docs/live-cloud.md): a queue and an SNS subscription per process. Gated by POLYTRANSIT_AWS_REAL=1
// with the default credential chain and AWS_REGION.
package awssnssqs

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func TestRealAWSEveryProcessGetsItsOwnNotificationQueueAndRemovesItAtStop(t *testing.T) {
	if os.Getenv("POLYTRANSIT_AWS_REAL") == "" {
		t.Skip("needs a disposable AWS account (POLYTRANSIT_AWS_REAL=1)")
	}
	ctx := context.Background()
	region := os.Getenv("AWS_REGION")
	if region == "" {
		region = os.Getenv("AWS_DEFAULT_REGION")
	}
	if region == "" {
		region = "us-east-2"
	}
	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(region))
	must(t, err)
	raw := notifyRaw{sns.NewFromConfig(cfg), sqs.NewFromConfig(cfg), t}
	prefix := fmt.Sprintf("ptsmoke-go%06x-", rand.Uint32()&0xffffff) // its own topic and queues: jobs of every SDK run side by side, and the sweep prefix still matches
	arn := raw.topic(prefix)
	defer raw.sns.DeleteTopic(ctx, &sns.DeleteTopicInput{TopicArn: aws.String(arn)})
	newTransport := func() *Transport {
		tr, err := New("smoke-notify", Options{Region: region, NamePrefix: prefix, ProvisioningMode: polytransit.CreateIfMissing, WaitTime: 2 * time.Second})
		must(t, err)
		return tr
	}
	first, second := newTransport(), newTransport()
	var a, b bodies
	resynced := make(chan struct{}, 4)
	first.ConsumeNotifications(func(_ context.Context, body []byte) { a.add(body) }, func(context.Context) { resynced <- struct{}{} })
	second.ConsumeNotifications(func(_ context.Context, body []byte) { b.add(body) }, nil)
	stopped := false
	defer func() {
		if !stopped {
			first.Stop(ctx)
			second.Stop(ctx)
		}
	}()
	must(t, first.Start(ctx))
	must(t, second.Start(ctx))
	own := NotificationQueuePrefixFor(prefix, "smoke-notify")
	for i := 0; i < 40 && len(raw.queues(own)) != 2; i++ { // a just-created queue can take a moment to be listed
		time.Sleep(time.Second)
	}
	if n := len(raw.queues(own)); n != 2 {
		t.Fatalf("%d notification queues, want 2", n)
	}
	if n := raw.subscriptions(arn); n != 2 {
		t.Fatalf("%d subscriptions, want 2", n)
	}
	body := notificationBody("1.1")
	raw.publish(arn, body)
	until(t, "both processes to hear the announcement", 60*time.Second, func() bool { return a.has(body) && b.has(body) })
	select {
	case <-resynced:
	case <-time.After(30 * time.Second):
		t.Fatal("the resync callback never ran")
	}
	first.Stop(ctx)
	second.Stop(ctx)
	stopped = true
	left := -1
	for i := 0; i < 40; i++ { // SQS keeps listing a deleted queue for up to a minute
		if left = len(raw.queues(own)); left == 0 {
			break
		}
		time.Sleep(3 * time.Second)
	}
	if left != 0 {
		t.Fatalf("%d notification queues left after stop", left)
	}
	if n := raw.subscriptions(arn); n != 0 {
		t.Fatalf("%d subscriptions left after stop", n)
	}
}
