package messaging

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/MichalSalek/inventory-service-go/internal/contract"
	"github.com/MichalSalek/inventory-service-go/internal/telemetry"
)

type Handler func(ctx context.Context, event contract.Event) error

type ConsumerConfig struct {
	Group  string
	Topics []string
	// IsTransient tells an outage from a message that cannot be handled.
	IsTransient func(error) bool
	MaxAttempts int           // default 5
	Backoff     time.Duration // first delay, doubled after every attempt; default 200 ms
}

const (
	maxBackoff = 5 * time.Second
	// For the last commit and for leaving the group each. A broker that is away must not use up the
	// time the platform gives a service to stop.
	goodbyeTimeout = 3 * time.Second
	// Records waiting for one partition before the client stops fetching more of it.
	highWater = 2_000
	lowWater  = 500
)

// Consumer handles partitions in parallel and the messages of one partition one after another,
// which keeps the events of an order in order.
//
// Every assigned partition has a goroutine of its own. A failing message is retried right there,
// after a pause, and blocks nothing but the messages behind it on the same partition: the others
// go on, and so does the client, which answers the group from goroutines of its own. A message that
// fails MaxAttempts times goes to the dead-letter topic. An outage does not count: it is retried
// until it passes, also by the next owner of the partition.
type Consumer struct {
	client   *kgo.Client
	dlq      *Producer
	config   ConsumerConfig
	handle   Handler
	log      *slog.Logger
	assigned atomic.Bool

	mu      sync.Mutex
	workers map[partition]*worker
	polling sync.WaitGroup
	cancel  context.CancelFunc
}

type partition struct {
	topic  string
	number int32
}

func NewConsumer(connection Connection, dlq *Producer, config ConsumerConfig, handle Handler, log *slog.Logger) (*Consumer, error) {
	if config.MaxAttempts == 0 {
		config.MaxAttempts = 5
	}
	if config.Backoff == 0 {
		config.Backoff = 200 * time.Millisecond
	}
	c := &Consumer{dlq: dlq, config: config, handle: handle, log: log, workers: map[partition]*worker{}}
	client, err := kgo.NewClient(append(connection.options(),
		kgo.ConsumerGroup(config.Group),
		kgo.ConsumeTopics(config.Topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// The balancers of librdkafka. A group accepts only members that share one, so the default
		// of this client (cooperative-sticky) could not join a group with a TypeScript instance.
		kgo.Balancers(kgo.RangeBalancer(), kgo.RoundRobinBalancer()),
		// A crashed member keeps its partitions until the session times out.
		kgo.SessionTimeout(10*time.Second),
		kgo.HeartbeatInterval(3*time.Second),
		// A partition can change hands only between a poll and the next one. Otherwise messages polled
		// before a rebalance could reach the worker started after it, ahead of older ones.
		kgo.BlockRebalanceOnPoll(),
		// Offsets are committed in the background, but only of messages that were handled.
		kgo.AutoCommitMarks(),
		kgo.OnPartitionsAssigned(c.onAssigned),
		kgo.OnPartitionsRevoked(c.onRevoked),
		kgo.OnPartitionsLost(c.onLost),
	)...)
	c.client = client
	return c, err
}

// Ready is true from the first assignment, also when the member got no partitions, until Stop.
func (c *Consumer) Ready() bool { return c.assigned.Load() }

func (c *Consumer) Start(ctx context.Context) {
	ctx, c.cancel = context.WithCancel(ctx)
	c.polling.Go(func() {
		defer c.client.AllowRebalance()
		for {
			c.client.AllowRebalance()
			fetches := c.client.PollFetches(ctx)
			if fetches.IsClientClosed() || ctx.Err() != nil {
				return
			}
			fetches.EachError(func(topic string, number int32, err error) {
				c.log.Error("fetch failed", "topic", topic, "partition", number, "error", err)
			})
			fetches.EachPartition(func(records kgo.FetchTopicPartition) {
				c.mu.Lock()
				w := c.workers[partition{records.Topic, records.Partition}]
				c.mu.Unlock()
				// No worker: the partition is not ours; its owner reads it.
				if w != nil {
					w.push(records.Records)
				}
			})
		}
	})
}

// Stop finishes the messages in hand, commits their offsets and leaves the group.
func (c *Consumer) Stop() {
	c.assigned.Store(false)
	c.cancel()
	c.polling.Wait()
	leaving, cancel := context.WithTimeout(context.Background(), goodbyeTimeout)
	defer cancel()
	if err := c.client.LeaveGroupContext(leaving); err != nil { // calls onRevoked
		c.log.Warn("left without a goodbye, the group waits for the session to time out", "error", err)
	}
	c.client.Close()
}

func (c *Consumer) onAssigned(ctx context.Context, client *kgo.Client, added map[string][]int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for topic, numbers := range added {
		for _, number := range numbers {
			c.workers[partition{topic, number}] = c.startWorker(context.WithoutCancel(ctx), client, topic, number)
		}
	}
	c.assigned.Store(true)
}

func (c *Consumer) onRevoked(ctx context.Context, client *kgo.Client, revoked map[string][]int32) {
	c.stopWorkers(revoked)
	ctx, cancel := context.WithTimeout(ctx, goodbyeTimeout)
	defer cancel()
	if err := client.CommitMarkedOffsets(ctx); err != nil {
		c.log.Warn("offsets not committed, the messages will come again", "error", err)
	}
}

func (c *Consumer) onLost(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
	c.stopWorkers(lost)
}

func (c *Consumer) stopWorkers(partitions map[string][]int32) {
	var stopping []*worker
	c.mu.Lock()
	for topic, numbers := range partitions {
		for _, number := range numbers {
			key := partition{topic, number}
			if w := c.workers[key]; w != nil {
				stopping = append(stopping, w)
				delete(c.workers, key)
			}
		}
	}
	c.mu.Unlock()
	for _, w := range stopping {
		w.stop()
	}
	for _, w := range stopping {
		<-w.done
	}
}

// process handles one message to its end: done, dead-lettered, or left for the next owner because
// the worker is stopping (false).
func (c *Consumer) process(ctx context.Context, record *kgo.Record, stopping <-chan struct{}) bool {
	event, err := contract.Parse(record.Value)
	if err != nil {
		return c.bury(ctx, record, "unknown", err, 1, stopping)
	}
	name := event.Kind().String()
	delay := c.config.Backoff
	failures := 0
	for attempt := 1; ; attempt++ {
		err := c.attempt(ctx, record, event, attempt)
		if err == nil {
			telemetry.Messages.WithLabelValues(record.Topic, name, "ok").Inc()
			return true
		}
		// Only permanent failures count, so a long outage does not use up the attempts.
		broken := errors.Is(err, contract.ErrContract)
		transient := !broken && c.config.IsTransient(err)
		if !transient {
			failures++
		}
		if broken || failures >= c.config.MaxAttempts {
			return c.bury(ctx, record, name, err, attempt, stopping)
		}
		telemetry.Messages.WithLabelValues(record.Topic, name, "retry").Inc()
		c.log.Warn("message failed", "event", name, "id", event.ID, "attempt", attempt, "transient", transient, "retry_in", delay, "error", err)
		if !sleep(delay, stopping) {
			return false
		}
		delay = min(2*delay, maxBackoff)
	}
}

func (c *Consumer) attempt(ctx context.Context, record *kgo.Record, event contract.Event, attempt int) (err error) {
	parent := event.Traceparent
	for _, header := range record.Headers {
		if header.Key == "traceparent" {
			parent = string(header.Value)
		}
	}
	name := event.Kind().String()
	ctx, span := telemetry.Tracer().Start(telemetry.Continue(ctx, parent), "process "+record.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.operation.type", "process"),
			attribute.String("messaging.destination.name", record.Topic),
			attribute.Int("messaging.destination.partition.id", int(record.Partition)),
			attribute.Int64("messaging.kafka.offset", record.Offset),
			attribute.String("messaging.message.id", event.ID),
			attribute.String("messaging.consumer.group.name", c.config.Group),
			attribute.String("eop.event", name),
			attribute.Int("eop.attempt", attempt),
		))
	started := time.Now()
	defer func() {
		telemetry.MessageDuration.WithLabelValues(record.Topic, name).Observe(time.Since(started).Seconds())
		telemetry.End(span, err)
	}()
	return c.handle(ctx, event)
}

// bury moves a message to the dead-letter topic. When that topic cannot be written either, the
// message waits and comes again rather than getting lost.
func (c *Consumer) bury(ctx context.Context, record *kgo.Record, event string, cause error, attempts int, stopping <-chan struct{}) bool {
	log := c.log.With("topic", record.Topic, "partition", record.Partition, "offset", record.Offset)
	for {
		err := c.dlq.deadLetter(ctx, c.config.Group, record, cause, attempts)
		if err == nil {
			log.Error("message dead-lettered", "attempts", attempts, "cause", cause)
			telemetry.Messages.WithLabelValues(record.Topic, event, "dead_letter").Inc()
			return true
		}
		log.Error("dead-letter topic not writable", "retry_in", maxBackoff, "error", err)
		if !sleep(maxBackoff, stopping) {
			return false
		}
	}
}

func sleep(d time.Duration, stopping <-chan struct{}) bool {
	select {
	case <-time.After(d):
		return true
	case <-stopping:
		return false
	}
}
