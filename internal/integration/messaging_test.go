package integration

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MichalSalek/inventory-service-go/internal/contract"
	"github.com/MichalSalek/inventory-service-go/internal/messaging"
	"github.com/MichalSalek/inventory-service-go/internal/outbox"
	"github.com/MichalSalek/inventory-service-go/internal/postgres"
)

var errOutage = &net.OpError{Op: "dial", Err: errors.New("connection refused")}

func confirmed(t *testing.T) contract.Envelope {
	t.Helper()
	orderID := uuid.NewV4().String()
	event, err := contract.New(contract.OrderConfirmed, orderID, contract.OrderConfirmedPayload{OrderID: orderID})
	if err != nil {
		t.Fatal(err)
	}
	return event
}

func record(t *testing.T, topic string, partition int32, event contract.Envelope) *kgo.Record {
	t.Helper()
	value, err := encode(event)
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: topic, Partition: partition, Key: []byte(event.Key), Value: value}
}

func consume(t *testing.T, group string, config messaging.ConsumerConfig, handle messaging.Handler) *messaging.Consumer {
	t.Helper()
	config.Group = group
	config.IsTransient = postgres.IsTransient
	consumer, err := messaging.NewConsumer(kafka, newProducer(t), config, handle, quiet)
	if err != nil {
		t.Fatal(err)
	}
	consumer.Start(context.Background())
	t.Cleanup(sync.OnceFunc(consumer.Stop))
	return consumer
}

func TestBuriesAFailingMessageAfterTheLastAttemptAndGarbageAtOnce(t *testing.T) {
	topic := topicFor(t)
	event := confirmed(t)
	send(t, record(t, topic, 0, event), &kgo.Record{Topic: topic, Key: []byte("x"), Value: []byte("{not json")})
	var calls atomic.Int32
	consume(t, topic, messaging.ConsumerConfig{Topics: []string{topic}, MaxAttempts: 3, Backoff: time.Millisecond},
		func(context.Context, contract.Event) error {
			calls.Add(1)
			return errors.New("constraint violated")
		})
	dead := read(t, contract.DeadLetterTopic(topic), 2)
	if calls.Load() != 3 {
		t.Errorf("handled %d times, want 3", calls.Load())
	}
	for attempts, cause := range map[string]string{"3": "constraint violated", "1": "not JSON"} {
		i := slices.IndexFunc(dead, func(r *kgo.Record) bool { return header(r, "dlq-attempts") == attempts })
		if i < 0 {
			t.Errorf("no message buried after %s attempts", attempts)
			continue
		}
		if got := header(dead[i], "dlq-error"); !strings.Contains(got, cause) {
			t.Errorf("dlq-error %q does not say %q", got, cause)
		}
		if source := header(dead[i], "dlq-source"); !strings.HasPrefix(source, topic+"/0/") {
			t.Errorf("dlq-source %q", source)
		}
	}
}

func TestAnOutageDoesNotUseUpTheAttempts(t *testing.T) {
	topic := topicFor(t)
	event := confirmed(t)
	send(t, record(t, topic, 0, event))
	var calls atomic.Int32
	handled := make(chan string, 1)
	consume(t, topic, messaging.ConsumerConfig{Topics: []string{topic}, MaxAttempts: 2, Backoff: time.Millisecond},
		func(_ context.Context, event contract.Event) error {
			switch n := calls.Add(1); {
			case n <= 5:
				return errOutage
			case n == 6:
				return errors.New("constraint violated")
			}
			handled <- event.ID
			return nil
		})
	select {
	case id := <-handled:
		if id != event.ID || calls.Load() != 7 {
			t.Errorf("handled %s after %d calls", id, calls.Load())
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("not handled after %d calls", calls.Load())
	}
}

func TestAWaitingMessageBlocksOnlyItsOwnPartition(t *testing.T) {
	topic := topicFor(t)
	stuck, behind, other := confirmed(t), confirmed(t), confirmed(t)
	var outage atomic.Bool
	outage.Store(true)
	var mu sync.Mutex
	var handled []string
	seen := func(id string) bool {
		mu.Lock()
		defer mu.Unlock()
		return slices.Contains(handled, id)
	}
	handle := func(_ context.Context, event contract.Event) error {
		if event.ID == stuck.ID && outage.Load() {
			return errOutage
		}
		mu.Lock()
		defer mu.Unlock()
		handled = append(handled, event.ID)
		return nil
	}
	config := messaging.ConsumerConfig{Topics: []string{topic}, Backoff: 50 * time.Millisecond}
	first := consume(t, topic, config, handle)
	eventually(t, "the first member to join", first.Ready)
	send(t, record(t, topic, 0, stuck), record(t, topic, 0, behind))
	send(t, record(t, topic, 1, other))
	eventually(t, "the message on the other partition", func() bool { return seen(other.ID) })

	// A second member takes over half of the partitions while the message is still waiting.
	second := consume(t, topic, config, handle)
	eventually(t, "the second member to join", second.Ready)
	if seen(behind.ID) {
		t.Error("a message overtook the one before it")
	}
	outage.Store(false)
	eventually(t, "the message behind the stuck one", func() bool { return seen(behind.ID) })
	mu.Lock()
	defer mu.Unlock()
	if slices.Index(handled, stuck.ID) > slices.Index(handled, behind.ID) {
		t.Error("the order within the partition was lost")
	}
}

func TestContinuesWhereTheLastMemberStopped(t *testing.T) {
	topic := topicFor(t)
	var mu sync.Mutex
	counts := map[string]int{}
	handle := func(_ context.Context, event contract.Event) error {
		mu.Lock()
		defer mu.Unlock()
		counts[event.ID]++
		return nil
	}
	total := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(counts)
	}
	config := messaging.ConsumerConfig{Topics: []string{topic}}
	for round := range 2 {
		for range 50 {
			send(t, record(t, topic, int32(round), confirmed(t)))
		}
		consumer, err := messaging.NewConsumer(kafka, newProducer(t), messaging.ConsumerConfig{
			Group: topic, Topics: config.Topics, IsTransient: postgres.IsTransient,
		}, handle, quiet)
		if err != nil {
			t.Fatal(err)
		}
		consumer.Start(context.Background())
		eventually(t, "all messages of the round", func() bool { return total() == 50*(round+1) })
		consumer.Stop()
	}
	for id, n := range counts {
		if n != 1 {
			t.Errorf("message %s handled %d times: its offset was not committed on the way out", id, n)
		}
	}
}

type crashingPublisher struct {
	outbox.Publisher
	crash bool
}

func (p *crashingPublisher) Publish(ctx context.Context, messages []outbox.Message) error {
	err := p.Publisher.Publish(ctx, messages)
	if p.crash {
		p.crash = false
		return errors.New("killed after the broker accepted the batch")
	}
	return err
}
