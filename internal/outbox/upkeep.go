package outbox

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MichalSalek/inventory-service-go/internal/contract"
	"github.com/MichalSalek/inventory-service-go/internal/postgres"
	"github.com/MichalSalek/inventory-service-go/internal/telemetry"
)

const (
	// Not the relay's lock: pruning and publishing never wait for each other.
	pruneLock    = 72_402
	pruneBatch   = 5_000
	pruneBatches = 20

	// Published events stay for an hour to look at. Inbox rows have to outlive every copy Kafka
	// can still deliver, with a day to spare.
	outboxKeep = time.Hour
	inboxKeep  = contract.TopicRetention + contract.TopicSegment + 24*time.Hour
)

// Prune deletes old rows in batches, each in its own short transaction, unless another instance is
// already doing it.
func Prune(ctx context.Context, pool *pgxpool.Pool) (outbox, inbox int64, err error) {
	for range pruneBatches {
		var fromOutbox, fromInbox int64
		err := postgres.InTransaction(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
			var mine bool
			if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1)`, pruneLock).Scan(&mine); err != nil || !mine {
				return err
			}
			tag, err := tx.Exec(ctx, `DELETE FROM outbox_event WHERE seq IN (
				SELECT seq FROM outbox_event WHERE published_at < now() - make_interval(secs => $1)
				ORDER BY seq LIMIT $2)`, outboxKeep.Seconds(), pruneBatch)
			if err != nil {
				return err
			}
			fromOutbox = tag.RowsAffected()
			tag, err = tx.Exec(ctx, `DELETE FROM inbox_message WHERE (consumer, message_id) IN (
				SELECT consumer, message_id FROM inbox_message WHERE processed_at < now() - make_interval(secs => $1)
				LIMIT $2)`, inboxKeep.Seconds(), pruneBatch)
			fromInbox = tag.RowsAffected()
			return err
		})
		if err != nil {
			return outbox, inbox, err
		}
		outbox += fromOutbox
		inbox += fromInbox
		if fromOutbox < pruneBatch && fromInbox < pruneBatch {
			break
		}
	}
	return outbox, inbox, nil
}

// Measure sets the gauges of the backlog the relay has not published yet.
func Measure(ctx context.Context, pool *pgxpool.Pool) error {
	var pending int64
	var oldest float64
	err := pool.QueryRow(ctx, `SELECT count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::float8
		FROM outbox_event WHERE published_at IS NULL`).Scan(&pending, &oldest)
	if err != nil {
		return err
	}
	telemetry.OutboxPending.Set(float64(pending))
	telemetry.OutboxOldest.Set(oldest)
	return nil
}
