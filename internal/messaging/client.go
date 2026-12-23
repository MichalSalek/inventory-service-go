// Package messaging moves events between Kafka and the service.
package messaging

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/MichalSalek/inventory-service-go/internal/contract"
)

// Connection says where Kafka is and, when it asks for one, the login (SCRAM-SHA-512).
type Connection struct {
	Brokers            []string
	Username, Password string
}

func (c Connection) options() []kgo.Opt {
	options := []kgo.Opt{kgo.SeedBrokers(c.Brokers...), kgo.ClientID("inventory")}
	if c.Username != "" {
		options = append(options, kgo.SASL(scram.Auth{User: c.Username, Pass: c.Password}.AsSha512Mechanism()))
	}
	return options
}

// EnsureTopics creates the topics of the platform and their dead-letter topics where they are
// missing. On Kubernetes the topics are resources of their own and this is switched off.
func EnsureTopics(ctx context.Context, connection Connection, topics []string) error {
	client, err := kgo.NewClient(connection.options()...)
	if err != nil {
		return err
	}
	defer client.Close()
	all := make([]string, 0, 2*len(topics))
	for _, topic := range topics {
		all = append(all, topic, contract.DeadLetterTopic(topic))
	}
	milliseconds := func(d time.Duration) *string { return new(strconv.FormatInt(d.Milliseconds(), 10)) }
	created, err := kadm.NewClient(client).CreateTopics(ctx, contract.Partitions, -1, map[string]*string{
		"retention.ms": milliseconds(contract.TopicRetention),
		"segment.ms":   milliseconds(contract.TopicSegment),
	}, all...)
	if err != nil {
		return fmt.Errorf("create topics: %w", err)
	}
	for _, topic := range created.Sorted() {
		if topic.Err != nil && !errors.Is(topic.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", topic.Topic, topic.Err)
		}
	}
	return nil
}
