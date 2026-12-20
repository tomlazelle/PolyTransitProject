// Contract notifications on a real Service Bus namespace (#295, docs/live-cloud.md): a subscription per process, which needs Manage on the
// topic and cannot be proven by the emulator. Gated by POLYTRANSIT_ASB_REAL_CONNECTION_STRING.
package azureservicebus

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

type liveBodies struct {
	mu   sync.Mutex
	list [][]byte
}

func (l *liveBodies) add(b []byte) { l.mu.Lock(); l.list = append(l.list, b); l.mu.Unlock() }
func (l *liveBodies) has(b []byte) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, x := range l.list {
		if bytes.Equal(x, b) {
			return true
		}
	}
	return false
}

func TestRealNamespaceEveryProcessGetsItsOwnNotificationSubscriptionAndRemovesItAtStop(t *testing.T) {
	cs := os.Getenv("POLYTRANSIT_ASB_REAL_CONNECTION_STRING")
	if cs == "" {
		t.Skip("needs a disposable real namespace (POLYTRANSIT_ASB_REAL_CONNECTION_STRING)")
	}
	ctx := context.Background()
	mgmt, err := admin.NewClientFromConnectionString(cs, nil)
	must(t, err)
	app := fmt.Sprintf("smoke-notify-go-%08x", rand.Uint32()) // jobs of every SDK share the topic: count only the subscriptions carrying this application name
	// Infrastructure code creates the topic (a listener never does). It is shared with other jobs, so it is never deleted here: it goes with the namespace.
	if _, err := mgmt.CreateTopic(ctx, NotificationTopic, nil); err != nil && !strings.Contains(err.Error(), "409") && !strings.Contains(strings.ToLower(err.Error()), "already exists") {
		t.Fatalf("creating the topic: %v", err)
	}
	ntf := func() int {
		n := 0
		pager := mgmt.NewListSubscriptionsPager(NotificationTopic, nil)
		for pager.More() {
			page, err := pager.NextPage(ctx)
			must(t, err)
			for _, s := range page.Subscriptions {
				if strings.HasPrefix(s.SubscriptionName, "ntf-") && s.UserMetadata != nil && *s.UserMetadata == app {
					n++
				}
			}
		}
		return n
	}
	var a, b liveBodies
	resynced := make(chan struct{}, 4)
	make1 := func() *Transport {
		tr, err := New(app, Options{ConnectionString: cs, ProvisioningMode: polytransit.CreateIfMissing})
		must(t, err)
		return tr
	}
	first, second := make1(), make1()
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
	if n := ntf(); n != 2 {
		t.Fatalf("%d ntf- subscriptions, want 2", n)
	}
	body := notificationBody("1.1")
	client, err := azservicebus.NewClientFromConnectionString(cs, nil)
	must(t, err)
	sender, err := client.NewSender(NotificationTopic, nil)
	must(t, err)
	must(t, sender.SendMessage(ctx, &azservicebus.Message{Body: body}, nil))
	sender.Close(ctx)
	client.Close(ctx)
	until(t, "both processes to hear the announcement", 60*time.Second, func() bool { return a.has(body) && b.has(body) })
	select {
	case <-resynced:
	case <-time.After(30 * time.Second):
		t.Fatal("the resync callback never ran")
	}
	first.Stop(ctx)
	second.Stop(ctx)
	stopped = true
	if n := ntf(); n != 0 {
		t.Fatalf("%d ntf- subscriptions left after stop", n)
	}
}
