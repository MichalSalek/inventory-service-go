// Package outbox keeps events and the change that caused them in one transaction, publishes them
// afterwards, and remembers which messages were already handled.
package outbox

import (
	"context"
	"encoding/json/v2"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/MichalSalek/inventory-service-go/internal/contract"
	"github.com/MichalSalek/inventory-service-go/internal/telemetry"
)

// Append writes an event in the transaction that changes the business state: both are committed or
// neither is. The event carries the caller's trace context, because the relay publishes it later
// from its own loop.
func Append(ctx context.Context, tx pgx.Tx, topic string, event contract.Envelope) error {
	event.Traceparent = telemetry.Traceparent(ctx)
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode event %s: %w", event.ID, err)
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox_event (id, topic, payload) VALUES ($1::uuid, $2, $3::jsonb)`,
		event.ID, topic, string(payload))
	return err
}

// Claim records a message id in the transaction of its effect and reports whether it is new. Kafka
// delivers at least once: a second delivery finds the row, and the handler does nothing.
func Claim(ctx context.Context, tx pgx.Tx, consumer, messageID string) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO inbox_message (consumer, message_id) VALUES ($1, $2::uuid)
		ON CONFLICT DO NOTHING`, consumer, messageID)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		telemetry.InboxDuplicates.WithLabelValues(consumer).Inc()
		return false, nil
	}
	return true, nil
}
