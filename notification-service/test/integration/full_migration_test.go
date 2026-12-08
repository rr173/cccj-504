//go:build integration && amqp && jetstream

// Full migration exercise against real RabbitMQ and NATS JetStream:
//
//  1. start in legacy mode and confirm delivery/ack through RabbitMQ,
//  2. switch to dual mode and prove every notification is acked on both buses,
//  3. switch to new mode and prove JetStream alone ingests new notifications,
//  4. assert the PostgreSQL ledger is contiguous, gap-safe and exactly-once.
//
// Run with docker-compose up (deploy/docker-compose.yml) then:
//
//	go test -tags "integration amqp jetstream" ./test/integration/ -run TestFullMigration -v
package integration

import (
	"context"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/stretchr/testify/require"

	"github.com/example/notification-service/internal/bus/busamqp"
	"github.com/example/notification-service/internal/bus/busnats"
	"github.com/example/notification-service/internal/config"
	"github.com/example/notification-service/internal/migrate"
	"github.com/example/notification-service/internal/notify"
	"github.com/example/notification-service/internal/store"
)

func TestFullMigration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	pgURL := envOr("POSTGRES_URL", "postgres://notification:notification@localhost:5432/notifications?sslmode=disable")
	amqpURL := envOr("AMQP_URL", "amqp://guest:guest@localhost:5672/")
	natsURL := envOr("NATS_URL", "nats://localhost:4222")
	topic := "test.notifications." + uniqueCustomer("topic")

	ledger, err := store.NewPostgresStore(ctx, pgURL)
	require.NoError(t, err)
	defer ledger.Close()

	logger := watermill.NewStdLogger(true, true)
	legacy, err := busamqp.New(amqpURL, topic, "test-workers", logger)
	require.NoError(t, err)
	defer legacy.Close()
	newBus, err := busnats.New(natsURL, "TEST_NOTIFICATIONS", topic, "test-durable", "test-workers", logger)
	require.NoError(t, err)
	defer newBus.Close()

	cfg := &config.Config{
		Mode: config.ModeLegacy,
		AMQP: config.AMQPConfig{URL: amqpURL, Topic: topic, ConsumerGroup: "test-workers"},
		NATS: config.NATSConfig{URL: natsURL, Stream: "TEST_NOTIFICATIONS", Topic: topic,
			ConsumerGroup: "test-workers", Durable: "test-durable"},
		Postgres: config.PostgresConfig{URL: pgURL},
	}
	holder := config.NewHolder(cfg)
	svc := migrate.New(holder, ledger, legacy, newBus, logger)
	require.NoError(t, svc.Start(ctx))
	defer func() { _ = svc.Stop() }()
	producer := migrate.NewProducer(holder, legacy, newBus, logger)
	seqer := notify.NewMemorySequencer()
	customer := uniqueCustomer("e2e")

	publishOne := func() notify.Envelope {
		seq, err := seqer.Next(ctx, customer)
		require.NoError(t, err)
		env := notify.Envelope{CustomerID: customer, Seq: seq, Body: "e2e"}
		require.NoError(t, producer.Publish(ctx, env))
		return env
	}

	// Phase 1: legacy only.
	publishOne()
	waitDeliveredCount(t, ctx, ledger, customer, 1)
	require.Equal(t, config.ModeLegacy, svc.Status(ctx).Mode)

	// Phase 2: dual delivery, two notifications, both acked on both buses.
	require.NoError(t, svc.ReloadMode(config.ModeDual))
	env2 := publishOne()
	env3 := publishOne()
	waitDeliveredCount(t, ctx, ledger, customer, 3)
	waitOrigins(t, ctx, ledger, env2.Identity(), 2)
	waitOrigins(t, ctx, ledger, env3.Identity(), 2)

	// Phase 3: new bus independent.
	require.NoError(t, svc.ReloadMode(config.ModeNew))
	env4 := publishOne()
	waitDeliveredCount(t, ctx, ledger, customer, 4)
	origins, err := ledger.ArrivalOrigins(ctx, env4.Identity())
	require.NoError(t, err)
	require.Len(t, origins, 1)
	require.Equal(t, "nats-jetstream", string(origins[0]))

	// Final ledger: contiguous 1..4 exactly once.
	rows, err := ledger.Delivered(ctx, customer, 0)
	require.NoError(t, err)
	require.Len(t, rows, 4)
	for i, r := range rows {
		require.Equal(t, int64(i+1), r.Seq)
	}
}

func waitDeliveredCount(t *testing.T, ctx context.Context, ledger store.Ledger, customer string, want int) {
	t.Helper()
	require.Eventually(t, func() bool {
		rows, err := ledger.Delivered(ctx, customer, 0)
		return err == nil && len(rows) == want
	}, 20*time.Second, 50*time.Millisecond)
}

func waitOrigins(t *testing.T, ctx context.Context, ledger store.Ledger, key notify.Key, want int) {
	t.Helper()
	require.Eventually(t, func() bool {
		origins, err := ledger.ArrivalOrigins(ctx, key)
		return err == nil && len(origins) == want
	}, 20*time.Second, 50*time.Millisecond)
}
