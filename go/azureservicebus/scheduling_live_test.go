// A Go scheduling client against a gateway that dispatches to Azure Service Bus (Gateway:Transport=azureservicebus).
//
//	POLYTRANSIT_ASB_CONFIG=./conformance/servicebus/gateway-emulator-config.json POLYTRANSIT_ASB_AMQP_PORT=5673 \
//	  docker compose -f docker-compose.servicebus.yml up -d --wait
//	# then the registry and the gateway (docs/scheduling-gateway.md, "Try it on Azure Service Bus"), and:
//	POLYTRANSIT_SCHEDULING_GATEWAY_URL=http://localhost:5052 POLYTRANSIT_REGISTRY_URL=http://localhost:5050 \
//	  POLYTRANSIT_ASB_CONNECTION_STRING="Endpoint=sb://localhost:5673;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;" \
//	  go test -run SchedulingGateway ./...
//
// The gateway fronts the entities of conformance/servicebus/gateway-emulator-config.json, not those of the adapter tests: run only these tests against that emulator.
// Without the variables these tests are skipped.
package azureservicebus

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/google/uuid"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

const (
	gwTopic        = "orders.order-cancelled"
	gwSubscription = "gwapp1"
)

func gatewayScheduler(t *testing.T, expectedTransport string) *polytransit.Scheduler {
	t.Helper()
	url, registry := os.Getenv("POLYTRANSIT_SCHEDULING_GATEWAY_URL"), os.Getenv("POLYTRANSIT_REGISTRY_URL")
	if url == "" || registry == "" || emulatorCS == "" {
		t.Skip("needs an Azure-backed scheduling gateway, the registry and the emulator (POLYTRANSIT_SCHEDULING_GATEWAY_URL, POLYTRANSIT_REGISTRY_URL, POLYTRANSIT_ASB_CONNECTION_STRING)")
	}
	provider, err := polytransit.NewGatewayScheduleProvider(polytransit.GatewayConfig{BaseURL: url, Token: os.Getenv("POLYTRANSIT_SCHEDULING_TOKEN"), ExpectedTransport: expectedTransport})
	if err != nil {
		t.Fatal(err)
	}
	s, err := polytransit.NewScheduler(polytransit.SchedulerConfig{Provider: provider, RegistryURL: registry})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Events(gwTopic + ":1.0"); err != nil {
		t.Fatal(err)
	}
	return s
}

type gwOrderCancelled struct {
	OrderID     string `json:"orderId"`
	Reason      string `json:"reason"`
	CancelledAt string `json:"cancelledAt"`
}

func gwReceive(t *testing.T, orderID string, timeout time.Duration) *azservicebus.ReceivedMessage {
	t.Helper()
	client, err := azservicebus.NewClientFromConnectionString(emulatorCS, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close(context.Background())
	receiver, err := client.NewReceiverForSubscription(gwTopic, gwSubscription, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close(context.Background())
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		messages, _ := receiver.ReceiveMessages(ctx, 10, nil)
		cancel()
		for _, m := range messages {
			_ = receiver.CompleteMessage(context.Background(), m, nil)
			if strings.Contains(string(m.Body), orderID) {
				return m
			}
		}
	}
	return nil
}

func TestSchedulingGatewayOnAzureDeliversTheScheduledMessageAndCancelPublishesNothing(t *testing.T) {
	s := gatewayScheduler(t, "azureservicebus")
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close(ctx)
	if c := s.Capabilities(); !c.Cancel || !c.Reschedule {
		t.Fatalf("capabilities: %+v", c)
	}

	order := uuid.NewString()
	result, err := s.ScheduleEvent(ctx, gwTopic, gwOrderCancelled{OrderID: order, Reason: "payment window expired", CancelledAt: "2031-01-01T00:00:00Z"},
		time.Now().Add(3*time.Second), polytransit.WithIdempotencyKey(uuid.NewString()))
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != polytransit.CreateCreated {
		t.Fatalf("outcome %q", result.Outcome)
	}
	m := gwReceive(t, order, 60*time.Second)
	if m == nil {
		t.Fatal("the scheduled event never arrived on the topic")
	}
	if m.MessageID != result.MessageID {
		t.Fatalf("message id %q, scheduled %q", m.MessageID, result.MessageID)
	}

	cancelled := uuid.NewString()
	later, err := s.ScheduleEvent(ctx, gwTopic, gwOrderCancelled{OrderID: cancelled, Reason: "x", CancelledAt: "2031-01-01T00:00:00Z"}, time.Now().Add(15*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if out, err := s.Cancel(ctx, string(later.ID)); err != nil || out != polytransit.CancelCancelled {
		t.Fatalf("cancel: %v %v", out, err)
	}
	if gwReceive(t, cancelled, 20*time.Second) != nil {
		t.Fatal("a cancelled schedule was published")
	}
}

func TestSchedulingGatewayOnAzureRefusesAClientExpectingAnotherTransport(t *testing.T) {
	s := gatewayScheduler(t, "rabbitmq")
	defer s.Close(context.Background())
	err := s.Start(context.Background())
	if !errors.Is(err, polytransit.ErrSchedulerTransportMismatch) {
		t.Fatalf("want a transport mismatch, got %v", err)
	}
}
