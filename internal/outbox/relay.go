package outbox

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MichalSalek/inventory-service-go/internal/contract"
	"github.com/MichalSalek/inventory-service-go/internal/postgres"
	"github.com/MichalSalek/inventory-service-go/internal/telemetry"
)

// Message is an event on its way to a topic.
type Message struct {
	Topic string
	Event contract.Envelope
}

// Publisher returns when the broker has accepted every message, in the given order.
type Publisher interface {
	Publish(ctx context.Context, messages []Message) error
}

// Every instance of the service takes the same transaction-scoped lock, whatever language it is
// written in, so one relay per database publishes at a time and in insert order. Several relays
// with SKIP LOCKED would be faster, but could publish two events of one order out of order.
const relayLock = 72_401

type Relay struct {
	pool      *pgxpool.Pool
	publisher Publisher
	batch     int
	// Poll is the pause between looks at the table when nobody calls Wake.
	Poll time.Duration
	wake chan struct{}
	log  *slog.Logger
}

func NewRelay(pool *pgxpool.Pool, publisher Publisher, log *slog.Logger) *Relay {
	return &Relay{pool: pool, publisher: publisher, batch: 100, Poll: 100 * time.Millisecond, wake: make(chan struct{}, 1), log: log}
}

// Wake makes the relay look at the table at once instead of after its pause. Call it after a commit
// that wrote an event. A relay in another instance may hold the lock at that moment, and a process
// may die right after the commit, so the polling stays; this only makes the common case fast.
func (r *Relay) Wake() {
	select {
	case r.wake <- struct{}{}:
	default: // one is waiting already, and the poll it starts will see this commit too
	}
}

// PublishBatch publishes one batch and marks it as sent in the same transaction. A crash between
// the two publishes the batch again after the restart: at least once, and the consumers' inbox
// absorbs the copy.
func (r *Relay) PublishBatch(ctx context.Context) (int, error) {
	var messages []Message
	err := postgres.InTransaction(ctx, r.pool, func(ctx context.Context, tx pgx.Tx) error {
		var mine bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1)`, relayLock).Scan(&mine); err != nil || !mine {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT seq, topic, payload::text FROM outbox_event
			WHERE published_at IS NULL ORDER BY seq LIMIT $1`, r.batch)
		if err != nil {
			return err
		}
		var sequences []int64
		var seq int64
		var topic, payload string
		_, err = pgx.ForEachRow(rows, []any{&seq, &topic, &payload}, func() error {
			var event contract.Envelope
			if err := json.Unmarshal([]byte(payload), &event); err != nil {
				return fmt.Errorf("outbox row %d: %w", seq, err)
			}
			sequences = append(sequences, seq)
			messages = append(messages, Message{Topic: topic, Event: event})
			return nil
		})
		if err != nil || len(messages) == 0 {
			return err
		}
		if err := r.publisher.Publish(ctx, messages); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE outbox_event SET published_at = now() WHERE seq = ANY($1)`, sequences)
		return err
	})
	if err != nil {
		return 0, err
	}
	for _, message := range messages {
		telemetry.OutboxPublished.WithLabelValues(message.Topic).Inc()
	}
	return len(messages), nil
}

// Run publishes until the context ends, without a pause while there is something to send.
func (r *Relay) Run(ctx context.Context) {
	for {
		// A batch in progress is finished even when the service is stopping.
		published, err := r.PublishBatch(context.WithoutCancel(ctx))
		wake, wait := r.wake, r.Poll
		switch {
		case err != nil:
			r.log.Error("relay failed", "error", err)
			wake = nil // with the broker away, every new event would otherwise start the next attempt
		case published > 0:
			wait = 0
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-time.After(wait):
		}
	}
}

// Flush publishes what is already committed, for as long as the context allows. What is left stays
// in the table for the next instance.
func (r *Relay) Flush(ctx context.Context) error {
	for {
		if published, err := r.PublishBatch(ctx); err != nil || published == 0 {
			return err
		}
	}
}
