// Failed-message scenarios on a real AWS account (#404, #295, docs/live-cloud.md): the Go twin of python/tests/test_failed_messages_live.py.
// Gated by POLYTRANSIT_AWS_REAL=1 with the default credential chain and AWS_REGION; names start with realPrefix ("ptsmoke-") and the rig deletes them.
package awssnssqs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func liveAdminOptions() Options {
	return Options{Region: os.Getenv("AWS_REGION"), NamePrefix: realPrefix, ProvisioningMode: polytransit.CreateIfMissing}
}

func liveAdmin(t *testing.T) *FailedMessageAdmin {
	t.Helper()
	a, err := NewFailedMessageAdmin(context.Background(), liveAdminOptions(), nil)
	must(t, err)
	return a
}

func liveContract(stem string) string {
	return fmt.Sprintf("smoke.%s%d", stem, rand.Int63n(1_000_000_000_000))
}

func queueDepth(t *testing.T, c *sqs.Client, name string) int {
	t.Helper()
	u, err := c.GetQueueUrl(context.Background(), &sqs.GetQueueUrlInput{QueueName: aws.String(name)})
	must(t, err)
	a, err := c.GetQueueAttributes(context.Background(), &sqs.GetQueueAttributesInput{QueueUrl: u.QueueUrl,
		AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameApproximateNumberOfMessages, sqstypes.QueueAttributeNameApproximateNumberOfMessagesNotVisible}})
	must(t, err)
	n1, _ := strconv.Atoi(a.Attributes["ApproximateNumberOfMessages"])
	n2, _ := strconv.Atoi(a.Attributes["ApproximateNumberOfMessagesNotVisible"])
	return n1 + n2
}

func TestRealAWSAFaultingCommandIsParkedCountedInspectedAndReplayed(t *testing.T) {
	r := newRealRig(t)
	contract, endpoint := liveContract("park"), fmt.Sprintf("gorecv%d", rand.Int31())
	var calls atomic.Int32
	receiver := r.bus(endpoint, contract, func(_ context.Context, _ *polytransit.Message) error {
		if calls.Add(1) == 1 {
			return errors.New("first delivery fails")
		}
		return nil
	}, false, true, false, 1)
	sender := r.bus("gosender", contract, nil, false, false, true, 0)
	start(t, receiver, sender)
	var sent string
	deadline := time.Now().Add(60 * time.Second)
	for {
		id, err := sender.Send(context.Background(), contract, endpoint, map[string]string{"text": "doomed"})
		if err == nil {
			sent = id
			break
		}
		if !errors.Is(err, polytransit.ErrEndpointNotFound) || time.Now().After(deadline) {
			t.Fatalf("send: %v", err)
		}
		time.Sleep(time.Second)
	}
	a := liveAdmin(t)
	ctx := context.Background()
	var count polytransit.FailedMessageCount
	until(t, "the parked command to be counted", 90*time.Second, func() bool {
		c, err := a.CountCommands(ctx, endpoint, contract)
		count = c
		return err == nil && c.Count == 1
	})
	if count.Method != "sqs-approximate" {
		t.Fatalf("count %+v", count)
	}
	var records []polytransit.FailedMessageRecord
	until(t, "the parked command to be inspected", 90*time.Second, func() bool {
		var err error
		records, err = a.InspectCommands(ctx, endpoint, contract, InspectOptions{})
		return err == nil && len(records) == 1
	})
	if records[0].MessageID == nil || *records[0].MessageID != sent || records[0].NativeReason == nil || *records[0].NativeReason != "fault" ||
		records[0].FailureStage == nil || *records[0].FailureStage != polytransit.StageConsumerProcessing || records[0].Attempts != nil {
		t.Fatalf("record %+v", records[0])
	}
	var report ReplayReport
	for i := 0; i < 30 && len(report.MessageIDs) == 0; i++ { // the inspect released it: invisible until its visibility timeout ends
		var err error
		report, err = a.ReplayCommands(ctx, endpoint, contract, ReplayOptions{MessageIDs: []string{sent}})
		must(t, err)
		if len(report.MessageIDs) == 0 {
			time.Sleep(3 * time.Second)
		}
	}
	if len(report.MessageIDs) != 1 || report.MessageIDs[0] != sent || report.Failure != "" {
		t.Fatalf("report %+v", report)
	}
	until(t, "the replayed command to be handled", 90*time.Second, func() bool { return calls.Load() == 2 })
}

func TestRealAWSSQSRedrivesAMessageReceivedMaxReceiveCountTimesAndTheAdminSeesItWithNoReason(t *testing.T) {
	r := newRealRig(t)
	contract, app := liveContract("redrive"), fmt.Sprintf("goredrive%d", rand.Int31())
	tr, err := New(app, Options{Region: os.Getenv("AWS_REGION"), NamePrefix: realPrefix, ProvisioningMode: polytransit.CreateIfMissing, MaxReceiveCount: 2})
	must(t, err)
	consumer, err := polytransit.New(polytransit.Config{ApplicationName: app, Transport: tr, MaxConsumerAttempts: 1})
	must(t, err)
	must(t, consumer.Consumes(contract+":1.0", func(context.Context, *polytransit.Message) error { return nil }, polytransit.Unvalidated()))
	queue, err := QueueFor(realPrefix, app, contract)
	must(t, err)
	topic, err := TopicFor(realPrefix, contract)
	must(t, err)
	r.queues, r.topics = append(r.queues, queue, ParkingQueueFor(queue)), append(r.topics, topic)
	must(t, consumer.Start(context.Background())) // creates the topic, the queue (redrive after 2 receives), the parking queue and the subscription
	must(t, consumer.Stop(context.Background()))
	snsc, sqsc := r.clients()
	ctx := context.Background()
	url, err := sqsc.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(queue)})
	must(t, err)
	arn, err := snsc.CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String(topic)})
	must(t, err)
	headers, _ := json.Marshal(map[string]string{"x-message-id": "redrive-1", "x-message-type": contract, "x-contract-version": "1.0"})
	_, err = snsc.Publish(ctx, &sns.PublishInput{TopicArn: arn.TopicArn, Message: aws.String(`{"payload":{"text":"x"}}`), MessageAttributes: map[string]snstypes.MessageAttributeValue{"polytransit-headers": {DataType: aws.String("String"), StringValue: aws.String(string(headers))}}})
	must(t, err)
	for i := 0; i < 2; i++ { // received twice and never deleted
		var got []sqstypes.Message
		for end := time.Now().Add(60 * time.Second); len(got) == 0 && time.Now().Before(end); {
			out, err := sqsc.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: url.QueueUrl, MaxNumberOfMessages: 1, WaitTimeSeconds: 5, VisibilityTimeout: 1})
			must(t, err)
			got = out.Messages
		}
		if len(got) == 0 {
			t.Fatal("the message never arrived")
		}
		time.Sleep(2 * time.Second)
	}
	out, err := sqsc.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: url.QueueUrl, MaxNumberOfMessages: 1, WaitTimeSeconds: 2, VisibilityTimeout: 1}) // the receive past the limit moves it
	must(t, err)
	if len(out.Messages) != 0 {
		t.Fatal("a third receive should move the message to the parking queue")
	}
	until(t, "the message to reach the parking queue", 120*time.Second, func() bool { return queueDepth(t, sqsc, ParkingQueueFor(queue)) == 1 })
	a := liveAdmin(t)
	var records []polytransit.FailedMessageRecord
	until(t, "the redriven message to be inspected", 60*time.Second, func() bool {
		records, err = a.InspectEvents(ctx, contract, app, InspectOptions{})
		return err == nil && len(records) == 1
	})
	if records[0].NativeReason != nil || records[0].MessageID == nil || *records[0].MessageID != "redrive-1" || records[0].Provider != "aws-sns-sqs" {
		t.Fatalf("record %+v", records[0])
	}
}

func TestRealAWSSNSDeliversAnUndeliverableMessageToTheSubscriptionDeadLetterQueue(t *testing.T) {
	r := newRealRig(t)
	contract, app := liveContract("sdl"), fmt.Sprintf("gosdl%d", rand.Int31())
	queue, err := QueueFor(realPrefix, app, contract)
	must(t, err)
	sdl := SubscriptionDeadLetterQueueFor(queue)
	topic, err := TopicFor(realPrefix, contract)
	must(t, err)
	r.queues, r.topics = append(r.queues, queue, sdl), append(r.topics, topic)
	snsc, sqsc := r.clients()
	ctx := context.Background()
	arn, err := snsc.CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String(topic)})
	must(t, err)
	sdlURL, err := sqsc.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(sdl)})
	must(t, err)
	sdlAttrs, err := sqsc.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: sdlURL.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
	must(t, err)
	sdlArn := sdlAttrs.Attributes["QueueArn"]
	policy, _ := json.Marshal(map[string]any{"Version": "2012-10-17", "Statement": []any{map[string]any{"Effect": "Allow", "Principal": map[string]string{"Service": "sns.amazonaws.com"}, "Action": "sqs:SendMessage", "Resource": sdlArn,
		"Condition": map[string]any{"ArnEquals": map[string]string{"aws:SourceArn": aws.ToString(arn.TopicArn)}}}}})
	_, err = sqsc.SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{QueueUrl: sdlURL.QueueUrl, Attributes: map[string]string{"Policy": string(policy)}}) // SNS may write to the dead-letter queue...
	must(t, err)
	badURL, err := sqsc.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(queue)}) // ...but the consumer queue has no policy at all
	must(t, err)
	badAttrs, err := sqsc.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: badURL.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
	must(t, err)
	redrive, _ := json.Marshal(map[string]string{"deadLetterTargetArn": sdlArn})
	_, err = snsc.Subscribe(ctx, &sns.SubscribeInput{TopicArn: arn.TopicArn, Protocol: aws.String("sqs"), Endpoint: aws.String(badAttrs.Attributes["QueueArn"]), ReturnSubscriptionArn: true,
		Attributes: map[string]string{"RawMessageDelivery": "true", "RedrivePolicy": string(redrive)}})
	must(t, err)
	mid := fmt.Sprintf("%08x-0000-4000-8000-%012x", rand.Uint32(), rand.Uint64()&0xffffffffffff)
	headers, _ := json.Marshal(map[string]string{"x-message-id": mid, "x-message-type": contract, "x-contract-version": "1.0"})
	_, err = snsc.Publish(ctx, &sns.PublishInput{TopicArn: arn.TopicArn, Message: aws.String(`{"payload":{"text":"x"}}`), MessageAttributes: map[string]snstypes.MessageAttributeValue{"polytransit-headers": {DataType: aws.String("String"), StringValue: aws.String(string(headers))}}})
	must(t, err)
	a := liveAdmin(t)
	var records []polytransit.FailedMessageRecord
	until(t, "SNS to move the undeliverable message to the subscription dead-letter queue", 180*time.Second, func() bool {
		records, err = a.InspectSubscriptionFailures(ctx, contract, app, InspectOptions{})
		return err == nil && len(records) == 1
	})
	// A real SNS gives no reason: it adds no ERROR_CODE/ERROR_MESSAGE (an emulator does), so the record says nothing rather than inventing one.
	rec := records[0]
	if rec.FailureStage == nil || *rec.FailureStage != polytransit.StagePublishToSubscription || rec.MessageID == nil || *rec.MessageID != mid || rec.NativeAddress != sdl || rec.NativeReason != nil || rec.NativeDescription != nil {
		t.Fatalf("record %+v", rec)
	}
	until(t, "the approximate count to show the message", 120*time.Second, func() bool { // SQS counts lag behind what a receive finds
		c, err := a.CountSubscriptionFailures(ctx, contract, app)
		return err == nil && c.Count == 1
	})
}
