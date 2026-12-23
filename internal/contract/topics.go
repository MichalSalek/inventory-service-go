package contract

import "time"

const (
	OrdersTopic    = "orders.events.v1"
	InventoryTopic = "inventory.events.v1"
	PaymentsTopic  = "payments.events.v1"

	Partitions = 6

	// Kafka deletes only closed segments, so a message can still be read for up to retention plus
	// segment. The inbox keeps its rows longer than that (internal/outbox/upkeep.go).
	TopicRetention = 7 * 24 * time.Hour
	TopicSegment   = 24 * time.Hour
)

// Topics lists every topic of the platform; whichever service starts first creates them.
var Topics = []string{OrdersTopic, InventoryTopic, PaymentsTopic}

func DeadLetterTopic(topic string) string { return topic + ".dlq" }
