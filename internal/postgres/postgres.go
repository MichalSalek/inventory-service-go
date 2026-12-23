// Package postgres opens the database, runs transactions and tells an outage from a bad query.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Long enough for a burst of buyers queueing on one stock row, short enough to notice a stuck one.
const transactionTimeout = 15 * time.Second

func Open(ctx context.Context, url string, maxConns int32) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("DATABASE_URL: %w", err)
	}
	config.MaxConns = maxConns
	return pgxpool.NewWithConfig(ctx, config)
}

// InTransaction commits when fn returns nil and rolls back otherwise. The limit covers waiting for
// a free connection as well.
func InTransaction(ctx context.Context, pool *pgxpool.Pool, fn func(context.Context, pgx.Tx) error) error {
	ctx, cancel := context.WithTimeout(ctx, transactionTimeout)
	defer cancel()
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return fn(ctx, tx) })
}

// SQLSTATE: connection exceptions, a login or a database that is not there yet, operator
// intervention (shutdown, crash recovery), no disk, memory or connections left, a read-only server
// after a failover, serialization failure, deadlock.
var transientStates = regexp.MustCompile(`^(08...|28...|3D000|53...|57P0[1-3]|25006|40001|40P01)$`)

// IsTransient reports an error that says "the database is not there right now", as opposed to "this
// message cannot be handled". A transient error is retried until it passes: sending a compensation
// to the dead-letter topic because PostgreSQL restarted would leave an order half undone.
func IsTransient(err error) bool {
	if answer, ok := errors.AsType[*pgconn.PgError](err); ok {
		return transientStates.MatchString(answer.Code)
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return true
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return true
	}
	// The connection died before the server answered, so the outcome is unknown. The inbox makes a
	// second attempt safe.
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) ||
		errors.Is(err, pgconn.ErrConnClosed) || errors.Is(err, context.DeadlineExceeded) || pgconn.SafeToRetry(err)
}
