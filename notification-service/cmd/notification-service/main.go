// Command notification-service runs the notification ingress, migration
// orchestration and read-only query API in one process.
//
// Wiring is selected by build tags:
//
//	go build                       -> in-memory buses (demo / local trial only)
//	go build -tags "amqp,jetstream" -> real RabbitMQ + NATS JetStream
//
// The database is always PostgreSQL for production builds; the memory ledger
// is used by tests through library-level construction instead.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ThreeDotsLabs/watermill"

	"github.com/example/notification-service/internal/config"
	"github.com/example/notification-service/internal/migrate"
	"github.com/example/notification-service/internal/query"
	"github.com/example/notification-service/internal/store"
)

func main() {
	configPath := flag.String("config", "config.json", "path to JSON configuration")
	addr := flag.String("addr", ":8080", "query/status HTTP listen address")
	flag.Parse()

	logger := watermill.NewStdLogger(false, false)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := config.LoadFile(*configPath)
	if err != nil {
		fatal(logger, err)
	}
	holder := config.NewHolder(cfg)

	ledger, err := store.NewPostgresStore(ctx, cfg.Postgres.URL)
	if err != nil {
		fatal(logger, err)
	}
	defer ledger.Close()

	legacyBus, newBus, err := buildBuses(cfg, logger)
	if err != nil {
		fatal(logger, err)
	}
	defer func() { _ = legacyBus.Close(); _ = newBus.Close() }()

	svc := migrate.New(holder, ledger, legacyBus, newBus, logger)
	if err := svc.Start(ctx); err != nil {
		fatal(logger, err)
	}

	server := &http.Server{
		Addr:              *addr,
		Handler:           query.NewAPI(ledger, svc),
		ReadHeaderTimeout: 5 * time.Second,
	}

	// SIGHUP = hot reload: parse and atomically swap the config, then the
	// service reconciles consumers without dropping in-flight messages.
	sighup := make(chan os.Signal, 1)
	signal.Notify(sighup, syscall.SIGHUP)
	go func() {
		for range sighup {
			mode, err := holder.ReloadFile(*configPath)
			if err != nil {
				logger.Error("config reload rejected, keeping previous mode", err, nil)
				continue
			}
			if err := svc.ReloadMode(mode); err != nil {
				logger.Error("reconcile after reload failed", err, nil)
				continue
			}
			logger.Info("configuration reloaded", watermill.LogFields{"mode": string(mode)})
		}
	}()

	go func() {
		logger.Info("query API listening", watermill.LogFields{"addr": *addr})
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server error", err, nil)
			stop()
		}
	}()

	<-ctx.Done()
	logger.Info("shutdown requested, draining in-flight notifications", nil)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("http shutdown error", err, nil)
	}
	if err := svc.Stop(); err != nil {
		logger.Error("service drain error", err, nil)
	}
}

// buildBuses is implemented per build tag in buses_real.go and buses_fake.go.
func fatal(logger watermill.LoggerAdapter, err error) {
	logger.Error("fatal", err, nil)
	_, _ = fmt.Fprintln(os.Stderr, "fatal:", err)
	os.Exit(1)
}
