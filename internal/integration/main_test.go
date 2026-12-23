// Package integration tests the service against a real PostgreSQL and a real Kafka, in containers
// started with the docker command. Skipped with go test -short.
package integration

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MichalSalek/inventory-service-go/internal/contract"
	"github.com/MichalSalek/inventory-service-go/internal/messaging"
	"github.com/MichalSalek/inventory-service-go/internal/postgres"
)

var (
	databaseURL string
	kafka       messaging.Connection
	pool        *pgxpool.Pool
	quiet       = slog.New(slog.DiscardHandler)
)

func TestMain(m *testing.M) {
	flag.Parse()
	if testing.Short() {
		return
	}
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx := context.Background()
	postgresPort, kafkaPort := freePort(), freePort()
	database := docker("run", "--rm", "--detach", "--publish", fmt.Sprintf("127.0.0.1:%d:5432", postgresPort),
		"--env", "POSTGRES_PASSWORD=test", "postgres:17.12")
	defer docker("rm", "--force", database)
	broker := docker("run", "--rm", "--detach", "--publish", fmt.Sprintf("127.0.0.1:%d:9094", kafkaPort),
		"--env", "KAFKA_NODE_ID=1",
		"--env", "KAFKA_PROCESS_ROLES=broker,controller",
		"--env", "KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:9094",
		"--env", fmt.Sprintf("KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092,EXTERNAL://localhost:%d", kafkaPort),
		"--env", "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT",
		"--env", "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
		"--env", "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
		"--env", "KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT",
		"--env", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
		"--env", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
		"--env", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
		"--env", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
		"--env", "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false",
		"apache/kafka:4.4.0")
	defer docker("rm", "--force", broker)

	databaseURL = fmt.Sprintf("postgres://postgres:test@127.0.0.1:%d/postgres", postgresPort)
	kafka = messaging.Connection{Brokers: []string{"localhost:" + strconv.Itoa(kafkaPort)}}
	var err error
	if pool, err = postgres.Open(ctx, databaseURL, 50); err != nil {
		panic(err)
	}
	defer pool.Close()
	until(2*time.Minute, "PostgreSQL to accept connections", func() bool { return pool.Ping(ctx) == nil })
	if _, err := postgres.Migrate(ctx, pool); err != nil {
		panic(err)
	}
	until(2*time.Minute, "Kafka to create the topics", func() bool {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return messaging.EnsureTopics(ctx, kafka, contract.Topics) == nil
	})
	return m.Run()
}

func docker(args ...string) string {
	output, err := exec.Command("docker", args...).Output()
	if err != nil {
		panic(fmt.Sprintf("docker %s: %v", args[0], err))
	}
	return strings.TrimSpace(string(output))
}

func freePort() int {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port
}

func until(limit time.Duration, what string, done func() bool) {
	for deadline := time.Now().Add(limit); !done(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			panic("waited too long for " + what)
		}
	}
}

func eventually(t *testing.T, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); !done(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("waited too long for %s", what)
		}
	}
}

func topicFor(t *testing.T) string {
	t.Helper()
	topic := strings.ToLower(strings.ReplaceAll(t.Name(), "/", "."))
	if err := messaging.EnsureTopics(t.Context(), kafka, []string{topic}); err != nil {
		t.Fatal(err)
	}
	// The broker confirms a topic a moment before it knows the leaders of its partitions.
	client, err := kgo.NewClient(kgo.SeedBrokers(kafka.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	eventually(t, "the leaders of "+topic, func() bool {
		found, err := kadm.NewClient(client).ListEndOffsets(t.Context(), topic, contract.DeadLetterTopic(topic))
		return err == nil && found.Error() == nil && len(found[topic]) == contract.Partitions
	})
	return topic
}

func newProducer(t *testing.T) *messaging.Producer {
	t.Helper()
	producer, err := messaging.NewProducer(kafka)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	return producer
}

// send writes raw records, to a chosen partition, past everything the producer does.
func send(t *testing.T, records ...*kgo.Record) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(kafka.Brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.ProduceSync(t.Context(), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

// read returns the first records of a topic, from the beginning.
func read(t *testing.T, topic string, count int) []*kgo.Record {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(kafka.Brokers...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var records []*kgo.Record
	for len(records) < count {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("read %d of %d records of %s", len(records), count, topic)
		}
		records = append(records, fetches.Records()...)
	}
	return records
}

func header(record *kgo.Record, key string) string {
	for _, h := range record.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}
