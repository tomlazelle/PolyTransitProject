// A Go scheduling client against a gateway that dispatches to AWS SNS/SQS (Gateway:Transport=awssnssqs), here on LocalStack.
//
//	docker run -d --name localstack -p 4566:4566 -e SERVICES=sns,sqs,sts localstack/localstack:4.4
//	# then the registry and the gateway (docs/scheduling-gateway.md, "Try it on AWS SNS/SQS"), and:
//	POLYTRANSIT_SCHEDULING_GATEWAY_URL=http://localhost:5052 POLYTRANSIT_REGISTRY_URL=http://localhost:5050 \
//	  POLYTRANSIT_AWS_ENDPOINT_URL=http://localhost:4566 go test -run SchedulingGateway ./...
//
// The test creates the topic and a subscribed queue itself (infrastructure code does that in production). Without the variables these tests are skipped.
package awssnssqs

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/google/uuid"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

const (
	gwContract = "orders.order-cancelled"
	gwTopic    = "pt-orders_porder-cancelled"
	gwQueue    = "pt-gwapp1__orders_porder-cancelled"
)

func gatewayScheduler(t *testing.T, expectedTransport string) *polytransit.Scheduler {
	t.Helper()
	url, registry := os.Getenv("POLYTRANSIT_SCHEDULING_GATEWAY_URL"), os.Getenv("POLYTRANSIT_REGISTRY_URL")
	if url == "" || registry == "" || endpoint == "" {
		t.Skip("needs an AWS-backed scheduling gateway, the registry and LocalStack (POLYTRANSIT_SCHEDULING_GATEWAY_URL, POLYTRANSIT_REGISTRY_URL, POLYTRANSIT_AWS_ENDPOINT_URL)")
	}
	provider, err := polytransit.NewGatewayScheduleProvider(polytransit.GatewayConfig{BaseURL: url, Token: os.Getenv("POLYTRANSIT_SCHEDULING_TOKEN"), ExpectedTransport: expectedTransport})
	if err != nil {
		t.Fatal(err)
	}
	s, err := polytransit.NewScheduler(polytransit.SchedulerConfig{Provider: provider, RegistryURL: registry})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Events(gwContract + ":1.0"); err != nil {
		t.Fatal(err)
	}
	return s
}

type gwOrderCancelled struct {
	OrderID     string `json:"orderId"`
	Reason      string `json:"reason"`
	CancelledAt string `json:"cancelledAt"`
}

// gwProvision creates the topic and a queue subscribed with raw delivery, as infrastructure code would.
func gwProvision(t *testing.T) (*sqs.Client, string) {
	t.Helper()
	ctx := context.Background()
	snsClient, sqsClient := rawClients(t)
	topic, err := snsClient.CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String(gwTopic)})
	must(t, err)
	queue, err := sqsClient.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(gwQueue)})
	must(t, err)
	attrs, err := sqsClient.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: queue.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{"QueueArn"}})
	must(t, err)
	_, err = snsClient.Subscribe(ctx, &sns.SubscribeInput{TopicArn: topic.TopicArn, Protocol: aws.String("sqs"), Endpoint: aws.String(attrs.Attributes["QueueArn"]), Attributes: map[string]string{"RawMessageDelivery": "true"}})
	must(t, err)
	return sqsClient, aws.ToString(queue.QueueUrl)
}

// gwReceive returns the headers of the message that mentions orderID, or nil.
func gwReceive(t *testing.T, client *sqs.Client, url, orderID string, timeout time.Duration) map[string]string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out, err := client.ReceiveMessage(context.Background(), &sqs.ReceiveMessageInput{QueueUrl: aws.String(url), MaxNumberOfMessages: 10, WaitTimeSeconds: 2, MessageAttributeNames: []string{"All"}})
		must(t, err)
		for _, m := range out.Messages {
			_, _ = client.DeleteMessage(context.Background(), &sqs.DeleteMessageInput{QueueUrl: aws.String(url), ReceiptHandle: m.ReceiptHandle})
			if !strings.Contains(aws.ToString(m.Body), orderID) {
				continue
			}
			headers := map[string]string{}
			if a, ok := m.MessageAttributes["polytransit-headers"]; ok {
				_ = json.Unmarshal([]byte(aws.ToString(a.StringValue)), &headers)
			}
			return headers
		}
	}
	return nil
}

func TestSchedulingGatewayOnAwsDeliversTheScheduledMessageAndCancelPublishesNothing(t *testing.T) {
	s := gatewayScheduler(t, "awssnssqs")
	client, url := gwProvision(t)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close(ctx)
	if c := s.Capabilities(); !c.Cancel || !c.Reschedule {
		t.Fatalf("capabilities: %+v", c)
	}

	order := uuid.NewString()
	result, err := s.ScheduleEvent(ctx, gwContract, gwOrderCancelled{OrderID: order, Reason: "payment window expired", CancelledAt: "2031-01-01T00:00:00Z"},
		time.Now().Add(3*time.Second), polytransit.WithIdempotencyKey(uuid.NewString()))
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != polytransit.CreateCreated {
		t.Fatalf("outcome %q", result.Outcome)
	}
	headers := gwReceive(t, client, url, order, 60*time.Second)
	if headers == nil {
		t.Fatal("the scheduled event never arrived on the subscribed queue")
	}
	if headers["x-message-id"] != result.MessageID {
		t.Fatalf("message id %q, scheduled %q", headers["x-message-id"], result.MessageID)
	}

	cancelled := uuid.NewString()
	later, err := s.ScheduleEvent(ctx, gwContract, gwOrderCancelled{OrderID: cancelled, Reason: "x", CancelledAt: "2031-01-01T00:00:00Z"}, time.Now().Add(15*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if out, err := s.Cancel(ctx, string(later.ID)); err != nil || out != polytransit.CancelCancelled {
		t.Fatalf("cancel: %v %v", out, err)
	}
	if gwReceive(t, client, url, cancelled, 20*time.Second) != nil {
		t.Fatal("a cancelled schedule was published")
	}
}

func TestSchedulingGatewayOnAwsRefusesAClientExpectingAnotherTransport(t *testing.T) {
	s := gatewayScheduler(t, "azureservicebus")
	defer s.Close(context.Background())
	if err := s.Start(context.Background()); !errors.Is(err, polytransit.ErrSchedulerTransportMismatch) {
		t.Fatalf("want a transport mismatch, got %v", err)
	}
}
