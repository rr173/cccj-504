//go:build integration

// Integration tests against real infrastructure:
//
//	PostgreSQL  -> delivery ledger (store semantics, exactly-once SQL path)
//	RabbitMQ    -> legacy bus via Watermill AMQP adapter
//	NATS        -> new bus via Watermill JetStream adapter
//
// Bring the stack up with deploy/docker-compose.yml, then:
//
//	go test -tags integration ./test/integration/ -count=1 -v
//
// The in-memory fake suite (go test ./...) covers the same migration
// semantics deterministically without external processes; these tests exist to
// prove the production adapters and the real PostgreSQL transaction path
// behave identically.
package integration

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/example/notification-service/internal/bus"
	"github.com/example/notification-service/internal/notify"
	"github.com/example/notification-service/internal/store"
)

func TestPostgresLedger_GapAndContiguity(t *testing.T) {
	url := envOr("POSTGRES_URL", "postgres://notification:notification@localhost:5432/notifications?sslmode=disable")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	ledger, err := store.NewPostgresStore(ctx, url)
	require.NoError(t, err)
	defer ledger.Close()

	customer := uniqueCustomer("pg-gap")
	record := func(seq int64) {
		_, err := ledger.RecordArrival(ctx,
			notify.Envelope{CustomerID: customer, Seq: seq, Body: "b"}, bus.OriginLegacy)
		require.NoError(t, err)
	}

	record(1)
	record(3) // gap at 2

	rows, err := ledger.Delivered(ctx, customer, 0)
	require.NoError(t, err)
	require.Len(t, rows, 1, "gap blocks promotion past seq 1")

	progress, err := ledger.Progress(ctx, customer)
	require.NoError(t, err)
	assert.Equal(t, int64(1), progress.DeliveredUpTo)
	assert.Equal(t, []int64{3}, progress.Pending)

	record(2)
	rows, err = ledger.Delivered(ctx, customer, 0)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	for i, r := range rows {
		assert.Equal(t, int64(i+1), r.Seq)
	}
}

func TestPostgresLedger_DualBusIdempotency(t *testing.T) {
	url := envOr("POSTGRES_URL", "postgres://notification:notification@localhost:5432/notifications?sslmode=disable")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	ledger, err := store.NewPostgresStore(ctx, url)
	require.NoError(t, err)
	defer ledger.Close()

	customer := uniqueCustomer("pg-dual")
	env := notify.Envelope{CustomerID: customer, Seq: 1, Body: "once"}

	first, err := ledger.RecordArrival(ctx, env, bus.OriginLegacy)
	require.NoError(t, err)
	assert.True(t, first.Inserted)

	redel, err := ledger.RecordArrival(ctx, env, bus.OriginLegacy)
	require.NoError(t, err)
	assert.False(t, redel.Inserted, "redelivery is idempotent")

	dual, err := ledger.RecordArrival(ctx, env, bus.OriginNew)
	require.NoError(t, err)
	assert.False(t, dual.Inserted)
	assert.ElementsMatch(t, []bus.Origin{bus.OriginLegacy, bus.OriginNew}, dual.Origins)

	arrivals, delivered, err := ledger.Counts(ctx)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, arrivals, 1)
	rows, err := ledger.Delivered(ctx, customer, 0)
	require.NoError(t, err)
	require.Len(t, rows, 1, "exactly one delivery row despite three bus deliveries")
	_ = delivered
}
