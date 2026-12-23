// Command inventory reserves stock for the orders of ecommerce-order-platform.
//
//	inventory              serve
//	inventory migrate      create or update the schema and exit
//	inventory healthcheck  exit with 0 when the instance on this host is ready
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/MichalSalek/inventory-service-go/internal/config"
	"github.com/MichalSalek/inventory-service-go/internal/postgres"
	"github.com/MichalSalek/inventory-service-go/internal/service"
	"github.com/MichalSalek/inventory-service-go/internal/telemetry"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], log); err != nil {
		log.Error("inventory stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, log *slog.Logger) error {
	c, err := config.Load()
	if err != nil {
		return err
	}
	switch {
	case len(args) == 0:
		stopTracing, err := telemetry.StartTracing(ctx)
		if err != nil {
			return err
		}
		err = service.Run(ctx, c, log)
		// The last spans are worth a moment, not the grace period of the pod.
		flushing, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if traceErr := stopTracing(flushing); traceErr != nil {
			log.Warn("some spans were not exported", "error", traceErr)
		}
		return err
	case args[0] == "migrate":
		return migrate(ctx, c, log)
	case args[0] == "healthcheck":
		return healthcheck(ctx, c.Port)
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func migrate(ctx context.Context, c config.Config, log *slog.Logger) error {
	pool, err := postgres.Open(ctx, c.DatabaseURL, 1)
	if err != nil {
		return err
	}
	defer pool.Close()
	applied, err := postgres.Migrate(ctx, pool)
	if err == nil {
		log.Info("schema is up to date", "applied", applied)
	}
	return err
}

// The image has no shell and no curl, so the binary checks itself.
func healthcheck(ctx context.Context, port int) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:"+strconv.Itoa(port)+"/health", nil)
	if err != nil {
		return err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("not ready: %s", response.Status)
	}
	return nil
}
