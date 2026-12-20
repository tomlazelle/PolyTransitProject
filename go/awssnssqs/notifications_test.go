// Contract notifications on AWS SNS/SQS (docs/contract-notifications-cloud-design.md) against LocalStack (POLYTRANSIT_AWS_ENDPOINT_URL).
// LocalStack does not enforce IAM, so the refusal of a missing right is not exercised here; nothing runs on a real account yet (#295).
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
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

// notifyPrefix is a prefix per test: the topic and queues of one test never meet those of another.
func notifyPrefix() string { return fmt.Sprintf("n%08x-", rand.Uint32()) }

func notifyTransport(t *testing.T, prefix string, o Options) *Transport {
	t.Helper()
	base := localOptions()
	base.ProvisioningMode = polytransit.VerifyExisting
	base.NamePrefix = prefix
	base.NotificationQueue = o.NotificationQueue
	tr, err := New("notifyapp", base)
	must(t, err)
	return tr
}

func notificationBody(version string) string {
	return fmt.Sprintf(`{"eventId":"%08x-0000-4000-8000-%012x","type":"contract.published","name":"orders.order-submitted","version":"%s","hash":"sha256:%s","publishedAt":"2026-12-20T10:00:00Z"}`,
		rand.Uint32(), rand.Uint64()&0xffffffffffff, version, strings.Repeat("a", 64))
}

type notifyRaw struct {
	sns *sns.Client
	sqs *sqs.Client
	t   *testing.T
}

func (r notifyRaw) topic(prefix string) string {
	name, err := TopicFor(prefix, NotificationTopicName)
	must(r.t, err)
	out, err := r.sns.CreateTopic(context.Background(), &sns.CreateTopicInput{Name: aws.String(name)})
	must(r.t, err)
	return aws.ToString(out.TopicArn)
}

func (r notifyRaw) queues(prefix string) []string {
	out, err := r.sqs.ListQueues(context.Background(), &sqs.ListQueuesInput{QueueNamePrefix: aws.String(prefix)})
	must(r.t, err)
	return out.QueueUrls
}

func (r notifyRaw) subscriptions(arn string) int {
	out, err := r.sns.ListSubscriptionsByTopic(context.Background(), &sns.ListSubscriptionsByTopicInput{TopicArn: aws.String(arn)})
	must(r.t, err)
	return len(out.Subscriptions)
}

func (r notifyRaw) publish(arn, body string) {
	_, err := r.sns.Publish(context.Background(), &sns.PublishInput{TopicArn: aws.String(arn), Message: aws.String(body)})
	must(r.t, err)
}

type bodies struct {
	mu   sync.Mutex
	list []string
}

func (b *bodies) add(body []byte) { b.mu.Lock(); b.list = append(b.list, string(body)); b.mu.Unlock() }
func (b *bodies) has(s string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, x := range b.list {
		if x == s {
			return true
		}
	}
	return false
}

func TestNotificationsAreDeclaredAndNamesFollowTheNetAdapter(t *testing.T) {
	tr, err := New("app", Options{})
	must(t, err)
	if tr.Capabilities()&polytransit.CapNotifications == 0 {
		t.Fatal("the transport must declare the Notifications capability")
	}
	if got, _ := TopicFor("pt-", NotificationTopicName); got != "pt-polytransit_pcontracts" {
		t.Fatalf("topic %q", got)
	}
	if got := NotificationQueuePrefixFor("pt-", "my.app"); got != "pt-my_papp__contracts__" {
		t.Fatalf("queue prefix %q", got)
	}
	if _, err := New("app", Options{NotificationQueue: "bad name"}); err == nil {
		t.Fatal("NotificationQueue \"bad name\" must be refused")
	}
}

func TestEveryProcessGetsEveryAnnouncementOnItsOwnQueueAndRemovesItAtStop(t *testing.T) {
	needLocalStack(t)
	snsc, sqsc := rawClients(t)
	raw, prefix := notifyRaw{snsc, sqsc, t}, notifyPrefix()
	arn := raw.topic(prefix)
	first, second := notifyTransport(t, prefix, Options{}), notifyTransport(t, prefix, Options{})
	var a, b bodies
	resynced := make(chan struct{}, 4)
	first.ConsumeNotifications(func(_ context.Context, body []byte) { a.add(body) }, func(context.Context) { resynced <- struct{}{} })
	second.ConsumeNotifications(func(_ context.Context, body []byte) { b.add(body) }, nil)
	must(t, first.Start(context.Background()))
	must(t, second.Start(context.Background()))
	stopped := false
	defer func() {
		if !stopped {
			first.Stop(context.Background())
			second.Stop(context.Background())
		}
	}()
	own := NotificationQueuePrefixFor(prefix, "notifyapp")
	if n := len(raw.queues(own)); n != 2 {
		t.Fatalf("%d notification queues, want 2", n)
	}
	if n := raw.subscriptions(arn); n != 2 {
		t.Fatalf("%d subscriptions, want 2", n)
	}
	body := notificationBody("1.1")
	raw.publish(arn, body)
	until(t, "both processes to hear the announcement", 30*time.Second, func() bool { return a.has(body) && b.has(body) })
	select {
	case <-resynced:
	case <-time.After(30 * time.Second):
		t.Fatal("the resync callback never ran")
	}
	must(t, first.Stop(context.Background()))
	must(t, second.Stop(context.Background()))
	stopped = true
	if n := len(raw.queues(own)); n != 0 {
		t.Fatalf("%d notification queues left after stop", n)
	}
	if n := raw.subscriptions(arn); n != 0 {
		t.Fatalf("%d subscriptions left after stop", n)
	}
}

func TestANamedQueueIsListenedOnAndNothingIsCreatedOrDeleted(t *testing.T) {
	needLocalStack(t)
	snsc, sqsc := rawClients(t)
	raw, prefix := notifyRaw{snsc, sqsc, t}, notifyPrefix()
	arn := raw.topic(prefix)
	name := prefix + "mine"
	ctx := context.Background()
	created, err := sqsc.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(name)})
	must(t, err)
	url := aws.ToString(created.QueueUrl)
	attrs, err := sqsc.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: aws.String(url), AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
	must(t, err)
	queueARN := attrs.Attributes[string(sqstypes.QueueAttributeNameQueueArn)]
	_, err = sqsc.SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{QueueUrl: aws.String(url), Attributes: map[string]string{"Policy": queuePolicy(queueARN, arn)}})
	must(t, err)
	_, err = snsc.Subscribe(ctx, &sns.SubscribeInput{TopicArn: aws.String(arn), Protocol: aws.String("sqs"), Endpoint: aws.String(queueARN), Attributes: map[string]string{"RawMessageDelivery": "true"}})
	must(t, err)
	tr := notifyTransport(t, prefix, Options{NotificationQueue: name})
	var got bodies
	tr.ConsumeNotifications(func(_ context.Context, body []byte) { got.add(body) }, nil)
	must(t, tr.Start(ctx))
	body := notificationBody("1.1")
	raw.publish(arn, body)
	until(t, "the announcement on the named queue", 30*time.Second, func() bool { return got.has(body) })
	if n := len(raw.queues(NotificationQueuePrefixFor(prefix, "notifyapp"))); n != 0 {
		t.Fatalf("%d own queues were created next to the named one", n)
	}
	must(t, tr.Stop(ctx))
	if n := len(raw.queues(name)); n != 1 {
		t.Fatalf("the named queue must survive the stop, found %d", n)
	}
	if n := raw.subscriptions(arn); n != 1 {
		t.Fatalf("the named subscription must survive the stop, found %d", n)
	}
}

func TestAMissingTopicOrQueueFailsStartupNamingIt(t *testing.T) {
	needLocalStack(t)
	prefix := notifyPrefix()
	tr := notifyTransport(t, prefix, Options{})
	tr.ConsumeNotifications(func(context.Context, []byte) {}, nil)
	err := tr.Start(context.Background())
	var missing *polytransit.ResourceMissingError
	if !errors.As(err, &missing) || !strings.Contains(err.Error(), "polytransit_pcontracts") {
		t.Fatalf("got %v, want a ResourceMissingError naming the topic", err)
	}
	named := notifyTransport(t, prefix, Options{NotificationQueue: prefix + "absent"})
	named.ConsumeNotifications(func(context.Context, []byte) {}, nil)
	err = named.Start(context.Background())
	if !errors.As(err, &missing) || !strings.Contains(err.Error(), "absent") {
		t.Fatalf("got %v, want a ResourceMissingError naming the queue", err)
	}
}

func TestAQueueRemovedByAnotherInstanceIsCreatedAgain(t *testing.T) {
	needLocalStack(t)
	snsc, sqsc := rawClients(t)
	raw, prefix := notifyRaw{snsc, sqsc, t}, notifyPrefix()
	arn := raw.topic(prefix)
	tr := notifyTransport(t, prefix, Options{})
	var got bodies
	tr.ConsumeNotifications(func(_ context.Context, body []byte) { got.add(body) }, nil)
	must(t, tr.Start(context.Background()))
	defer tr.Stop(context.Background())
	urls := raw.queues(NotificationQueuePrefixFor(prefix, "notifyapp"))
	if len(urls) != 1 {
		t.Fatalf("%d notification queues, want 1", len(urls))
	}
	_, err := sqsc.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: aws.String(urls[0])}) // swept as abandoned by a sibling
	must(t, err)
	body := notificationBody("1.3")
	deadline := time.Now().Add(40 * time.Second)
	for !got.has(body) {
		if time.Now().After(deadline) {
			t.Fatal("the listener never recovered")
		}
		_, _ = snsc.Publish(context.Background(), &sns.PublishInput{TopicArn: aws.String(arn), Message: aws.String(body)})
		time.Sleep(1500 * time.Millisecond)
	}
}

func TestANamedQueueThatIsNotSubscribedFailsStartup(t *testing.T) {
	needLocalStack(t)
	snsc, sqsc := rawClients(t)
	raw, prefix := notifyRaw{snsc, sqsc, t}, notifyPrefix()
	raw.topic(prefix)
	name := prefix + "lonely"
	_, err := sqsc.CreateQueue(context.Background(), &sqs.CreateQueueInput{QueueName: aws.String(name)})
	must(t, err)
	tr := notifyTransport(t, prefix, Options{NotificationQueue: name})
	tr.ConsumeNotifications(func(context.Context, []byte) {}, nil)
	err = tr.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "not subscribed") {
		t.Fatalf("got %v, want a not-subscribed failure", err)
	}
}

func TestMessagingHandsAnAnnouncementToTheHandlerAndDropsARepeatedEventID(t *testing.T) {
	needLocalStack(t)
	snsc, sqsc := rawClients(t)
	raw, prefix := notifyRaw{snsc, sqsc, t}, notifyPrefix()
	arn := raw.topic(prefix)
	tr := notifyTransport(t, prefix, Options{})
	m, err := polytransit.New(polytransit.Config{ApplicationName: "notifyapp", Transport: tr, ShutdownTimeout: 5 * time.Second})
	must(t, err)
	var mu sync.Mutex
	var seen []string
	must(t, m.OnContractPublished(func(_ context.Context, event polytransit.ContractPublished) {
		mu.Lock()
		seen = append(seen, event.Version)
		mu.Unlock()
	}, nil))
	must(t, m.Start(context.Background()))
	defer m.Stop(context.Background())
	body := notificationBody("1.4")
	raw.publish(arn, body)
	raw.publish(arn, body) // the same event id twice (at-least-once delivery)
	until(t, "the handler", 30*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(seen) > 0 })
	time.Sleep(2500 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 1 || seen[0] != "1.4" {
		t.Fatalf("handler saw %v, want exactly [1.4]", seen)
	}
}
