// Contract notifications on Azure Service Bus (docs/contract-notifications-cloud-design.md).
// The listener tests need an emulator of their own, because the shared one is at its 50-entity limit:
// `POLYTRANSIT_ASB_CONFIG=./conformance/servicebus/notifications-emulator-config.json POLYTRANSIT_ASB_AMQP_PORT=5674 docker compose -p ptnotify -f docker-compose.servicebus.yml up -d --wait`
// and POLYTRANSIT_ASB_NOTIFICATIONS_CONNECTION_STRING with that port. The emulator has no management API, so only a named subscription is exercised;
// creating a subscription per process needs a real namespace (#295).
package azureservicebus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

var notificationsCS = os.Getenv("POLYTRANSIT_ASB_NOTIFICATIONS_CONNECTION_STRING")

const notifySubscription = "listener1"

func needNotificationsEmulator(t *testing.T) {
	t.Helper()
	if notificationsCS == "" {
		t.Skip("POLYTRANSIT_ASB_NOTIFICATIONS_CONNECTION_STRING is not set (the notifications Service Bus emulator)")
	}
}

func notificationBody(version string) []byte {
	b, _ := json.Marshal(map[string]string{"eventId": fmt.Sprintf("%08x-0000-4000-8000-%012x", time.Now().UnixNano()&0xffffffff, time.Now().UnixNano()&0xffffffffffff),
		"type": "contract.published", "name": "orders.order-submitted", "version": version, "hash": "sha256:" + strings.Repeat("a", 64), "publishedAt": "2026-12-20T10:00:00Z"})
	return b
}

func notificationTransport(t *testing.T, o Options) *Transport {
	t.Helper()
	cs := notificationsCS
	if cs == "" {
		cs = "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=v;UseDevelopmentEmulator=true;"
	}
	o.ConnectionString, o.DisableManagementAPI = cs, true
	tr, err := New("notifyapp", o)
	must(t, err)
	return tr
}

func announce(t *testing.T, body []byte) {
	t.Helper()
	client, err := azservicebus.NewClientFromConnectionString(notificationsCS, nil)
	must(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	defer client.Close(ctx)
	sender, err := client.NewSender(NotificationTopic, nil)
	must(t, err)
	defer sender.Close(ctx)
	must(t, sender.SendMessage(ctx, &azservicebus.Message{Body: body}, nil))
}

func TestNotificationsAreDeclaredAndTheSubscriptionNameIsValidated(t *testing.T) {
	if notificationTransport(t, Options{}).Capabilities()&polytransit.CapNotifications == 0 {
		t.Fatal("the transport must declare the Notifications capability")
	}
	for _, bad := range []string{strings.Repeat("x", 51), "bad name"} {
		if _, err := New("app", Options{ConnectionString: "Endpoint=sb://x;SharedAccessKeyName=k;SharedAccessKey=v", NotificationSubscription: bad}); err == nil {
			t.Fatalf("NotificationSubscription %q must be refused", bad)
		}
	}
}

func TestWithoutANamedSubscriptionAndWithoutProvisioningTheStartSaysWhatIsNeeded(t *testing.T) {
	tr := notificationTransport(t, Options{})
	tr.ConsumeNotifications(func(context.Context, []byte) {}, nil)
	err := tr.Start(context.Background())
	var missing *polytransit.ResourceMissingError
	if !errors.As(err, &missing) || !strings.Contains(err.Error(), "NotificationSubscription") {
		t.Fatalf("got %v, want a ResourceMissingError naming NotificationSubscription", err)
	}
	_ = tr.Stop(context.Background())
}

func TestAnAnnouncementReachesTheHandlerAndTheResyncRunsAfterTheListenerStarts(t *testing.T) {
	needNotificationsEmulator(t)
	tr := notificationTransport(t, Options{NotificationSubscription: notifySubscription})
	var mu sync.Mutex
	var got [][]byte
	resynced := make(chan struct{}, 4)
	tr.ConsumeNotifications(func(_ context.Context, b []byte) { mu.Lock(); got = append(got, b); mu.Unlock() }, func(context.Context) { resynced <- struct{}{} })
	must(t, tr.Start(context.Background()))
	defer tr.Stop(context.Background())
	body := notificationBody("1.1")
	announce(t, body)
	until(t, "the announcement", 30*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, g := range got {
			if string(g) == string(body) {
				return true
			}
		}
		return false
	})
	select {
	case <-resynced: // anything announced while no listener existed is repaired by reconciling
	case <-time.After(30 * time.Second):
		t.Fatal("the resync callback never ran")
	}
}

func TestAMissingSubscriptionFailsStartupNamingIt(t *testing.T) {
	needNotificationsEmulator(t)
	tr := notificationTransport(t, Options{NotificationSubscription: "nosuchsubscription"})
	tr.ConsumeNotifications(func(context.Context, []byte) {}, nil)
	err := tr.Start(context.Background())
	var missing *polytransit.ResourceMissingError
	if !errors.As(err, &missing) || !strings.Contains(err.Error(), "nosuchsubscription") {
		t.Fatalf("got %v, want a ResourceMissingError naming the subscription", err)
	}
	_ = tr.Stop(context.Background())
}

func TestStoppingAndStartingAgainListensAgain(t *testing.T) {
	needNotificationsEmulator(t)
	tr := notificationTransport(t, Options{NotificationSubscription: notifySubscription})
	var mu sync.Mutex
	var got []string
	tr.ConsumeNotifications(func(_ context.Context, b []byte) { mu.Lock(); got = append(got, string(b)); mu.Unlock() }, nil)
	must(t, tr.Start(context.Background()))
	must(t, tr.Stop(context.Background()))
	must(t, tr.Start(context.Background()))
	defer tr.Stop(context.Background())
	body := notificationBody("1.2")
	announce(t, body)
	until(t, "the announcement after a restart", 30*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, g := range got {
			if g == string(body) {
				return true
			}
		}
		return false
	})
}
