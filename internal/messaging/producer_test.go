package messaging

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/MichalSalek/inventory-service-go/internal/contract"
	"github.com/MichalSalek/inventory-service-go/internal/outbox"
)

// The relay publishes inside a transaction that holds the lock of all instances, so a broker that
// takes a request and never answers must not keep it there.
func TestPublishGivesUpOnABrokerThatGoesQuiet(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "quiet"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		return nil, errors.New("connection lost"), true
	})
	producer, err := NewProducer(Connection{Brokers: cluster.ListenAddrs()})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		event, _ := contract.New(contract.InventoryReleased, "order", contract.InventoryReleasedPayload{OrderID: "order"})
		done <- producer.Publish(ctx, []outbox.Message{{Topic: "quiet", Event: event}})
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Error("the message was reported as published")
		}
	case <-time.After(20 * time.Second):
		t.Error("still waiting long after the deadline")
	}
}
