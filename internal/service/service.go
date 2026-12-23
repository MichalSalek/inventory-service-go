// Package service puts the parts together and decides in which order they start and stop.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MichalSalek/inventory-service-go/internal/config"
	"github.com/MichalSalek/inventory-service-go/internal/contract"
	"github.com/MichalSalek/inventory-service-go/internal/httpapi"
	"github.com/MichalSalek/inventory-service-go/internal/messaging"
	"github.com/MichalSalek/inventory-service-go/internal/outbox"
	"github.com/MichalSalek/inventory-service-go/internal/postgres"
	"github.com/MichalSalek/inventory-service-go/internal/reservation"
)

const (
	startTimeout = 30 * time.Second
	drainTimeout = 10 * time.Second
	flushTimeout = 5 * time.Second
	pruneEvery   = time.Minute
	measureEvery = 5 * time.Second
)

// Run serves until the context ends, then stops in the reverse order of the data flow: no new
// requests, no new messages, then the background jobs, and last the relay, which publishes what
// the others have committed. Whatever does not fit in the time stays in the outbox table.
func Run(ctx context.Context, c config.Config, log *slog.Logger) (err error) {
	pool, err := postgres.Open(ctx, c.DatabaseURL, c.DatabasePool)
	if err != nil {
		return err
	}
	defer pool.Close()

	if c.CreateTopics {
		starting, cancel := context.WithTimeout(ctx, startTimeout)
		err := messaging.EnsureTopics(starting, c.Kafka, contract.Topics)
		cancel()
		if err != nil {
			return err
		}
	}
	producer, err := messaging.NewProducer(c.Kafka)
	if err != nil {
		return err
	}
	defer producer.Close()
	relay := outbox.NewRelay(pool, producer, log)

	consumer, err := messaging.NewConsumer(c.Kafka, producer, messaging.ConsumerConfig{
		Group:       "inventory",
		Topics:      []string{contract.OrdersTopic},
		IsTransient: postgres.IsTransient,
	}, reservation.New(pool, relay.Wake).Handle, log)
	if err != nil {
		return err
	}

	listener, err := net.Listen("tcp", ":"+strconv.Itoa(c.Port))
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:           httpapi.New(pool, consumer, log),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}

	// The loops run on contexts of their own: a signal must not stop them before their turn.
	background := context.WithoutCancel(ctx)
	jobs, stopJobs := context.WithCancel(background)
	relaying, stopRelay := context.WithCancel(background)
	defer stopJobs()
	defer stopRelay()
	var jobsDone, relayDone sync.WaitGroup
	relayDone.Go(func() { relay.Run(relaying) })
	jobsDone.Go(func() { every(jobs, pruneEvery, func() { report(log, "prune", prune(background, pool)) }) })
	jobsDone.Go(func() { every(jobs, measureEvery, func() { report(log, "measure", outbox.Measure(background, pool)) }) })
	consumer.Start(background)

	failed := make(chan error, 1)
	go func() { failed <- server.Serve(listener) }()
	log.Info("inventory is listening", "address", listener.Addr().String())

	select {
	case <-ctx.Done():
	case err = <-failed:
	}
	log.Info("stopping")
	draining, cancel := context.WithTimeout(background, drainTimeout)
	defer cancel()
	if stopErr := server.Shutdown(draining); stopErr != nil {
		log.Warn("requests cut off", "error", stopErr)
	}
	consumer.Stop()
	stopJobs()
	jobsDone.Wait()
	stopRelay()
	relayDone.Wait()
	flushing, cancel := context.WithTimeout(background, flushTimeout)
	defer cancel()
	if flushErr := relay.Flush(flushing); flushErr != nil {
		log.Warn("outbox not empty, the rest is left for the next instance", "error", flushErr)
	}
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return err
}

func prune(ctx context.Context, pool *pgxpool.Pool) error {
	_, _, err := outbox.Prune(ctx, pool)
	return err
}

func every(ctx context.Context, interval time.Duration, do func()) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			do()
		}
	}
}

func report(log *slog.Logger, job string, err error) {
	if err != nil {
		log.Error(fmt.Sprintf("%s failed", job), "error", err)
	}
}
