package messaging

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/MichalSalek/inventory-service-go/internal/contract"
	"github.com/MichalSalek/inventory-service-go/internal/outbox"
	"github.com/MichalSalek/inventory-service-go/internal/telemetry"
)

// Producer writes to Kafka. The client is idempotent by default: the broker drops a batch it has
// already written, so its own network retries can neither duplicate nor reorder messages.
type Producer struct{ client *kgo.Client }

func NewProducer(connection Connection) (*Producer, error) {
	client, err := kgo.NewClient(append(connection.options(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Without this the client waits for a broker that has gone quiet for as long as it takes,
		// whatever the context says, and the relay would hold the lock of all instances meanwhile.
		// The price is a second copy when the lost batch had arrived; the inbox drops it.
		kgo.AllowIdempotentProduceCancellation(),
		// The same key has to reach the same partition from every implementation of a service, or
		// two events of one order could end up in different partitions while both are running.
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	)...)
	return &Producer{client}, err
}

func (p *Producer) Close() { p.client.Close() }

// Publish sends the messages in order and waits until the broker has accepted all of them.
func (p *Producer) Publish(ctx context.Context, messages []outbox.Message) error {
	records := make([]*kgo.Record, len(messages))
	spans := make([]trace.Span, len(messages))
	for i, message := range messages {
		event := message.Event
		value, err := json.Marshal(event)
		if err != nil {
			return fmt.Errorf("encode event %s: %w", event.ID, err)
		}
		// One span per event, a child of the trace the event was written in.
		spanContext, span := telemetry.Tracer().Start(telemetry.Continue(ctx, event.Traceparent), "send "+message.Topic,
			trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(
				attribute.String("messaging.system", "kafka"),
				attribute.String("messaging.operation.type", "send"),
				attribute.String("messaging.destination.name", message.Topic),
				attribute.String("messaging.message.id", event.ID),
				attribute.String("messaging.kafka.message.key", event.Key),
			))
		spans[i] = span
		headers := []kgo.RecordHeader{
			{Key: "event-type", Value: []byte(event.Kind().String())},
			{Key: "event-id", Value: []byte(event.ID)},
		}
		if traceparent := telemetry.Traceparent(spanContext); traceparent != "" {
			headers = append(headers, kgo.RecordHeader{Key: "traceparent", Value: []byte(traceparent)})
		}
		records[i] = &kgo.Record{Topic: message.Topic, Key: []byte(event.Key), Value: value, Headers: headers}
	}
	results := p.client.ProduceSync(ctx, records...)
	for i, result := range results {
		telemetry.End(spans[i], result.Err)
	}
	return results.FirstErr()
}

const deadLetterTimeout = 5 * time.Second

// deadLetter keeps the message as it came and says why it could not be handled.
func (p *Producer) deadLetter(ctx context.Context, group string, record *kgo.Record, cause error, attempts int) error {
	ctx, cancel := context.WithTimeout(ctx, deadLetterTimeout)
	defer cancel()
	reason := []rune(cause.Error())
	return p.client.ProduceSync(ctx, &kgo.Record{
		Topic: contract.DeadLetterTopic(record.Topic),
		Key:   record.Key,
		Value: record.Value,
		Headers: []kgo.RecordHeader{
			{Key: "dlq-error", Value: []byte(string(reason[:min(len(reason), 1000)]))},
			{Key: "dlq-attempts", Value: fmt.Append(nil, attempts)},
			{Key: "dlq-source", Value: fmt.Appendf(nil, "%s/%d/%d", record.Topic, record.Partition, record.Offset)},
			{Key: "dlq-consumer", Value: []byte(group)},
		},
	}).FirstErr()
}
