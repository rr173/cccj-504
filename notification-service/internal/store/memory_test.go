package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/example/notification-service/internal/bus"
	"github.com/example/notification-service/internal/notify"
	"github.com/example/notification-service/internal/store"
)

func TestMemoryStore_SequentialNumberingAndGap(t *testing.T) {
	// Every customer's ledger starts at seq 1; a missing seq blocks that
	// customer only, while other customers keep flowing.
	ctx := context.Background()
	l := store.NewMemoryStore()

	// Customer A: 1 and 3 arrive (2 missing).
	record(t, ctx, l, "A", 1, bus.OriginLegacy)
	record(t, ctx, l, "A", 3, bus.OriginLegacy)
	// Customer B: complete 1..3 out of order to prove ordering is by seq.
	record(t, ctx, l, "B", 2, bus.OriginLegacy)
	record(t, ctx, l, "B", 1, bus.OriginLegacy)
	record(t, ctx, l, "B", 3, bus.OriginLegacy)

	rowsA, err := l.Delivered(ctx, "A", 0)
	require.NoError(t, err)
	require.Len(t, rowsA, 1, "A must stop at the gap before seq 2")
	assert.Equal(t, int64(1), rowsA[0].Seq)

	rowsB, err := l.Delivered(ctx, "B", 0)
	require.NoError(t, err)
	require.Len(t, rowsB, 3, "B is unaffected by A's gap")
	for i, r := range rowsB {
		assert.Equal(t, int64(i+1), r.Seq)
	}

	progressA, err := l.Progress(ctx, "A")
	require.NoError(t, err)
	assert.Equal(t, int64(1), progressA.DeliveredUpTo)
	assert.Equal(t, []int64{3}, progressA.Pending)
	assert.Equal(t, int64(2), progressA.NextExpectedSeq)

	// Filling the gap promotes 2 and 3 in one sweep, keeping visible seqs
	// contiguous: the query side never observes a hole.
	record(t, ctx, l, "A", 2, bus.OriginNew)
	rowsA, err = l.Delivered(ctx, "A", 0)
	require.NoError(t, err)
	require.Len(t, rowsA, 3)
	for i, r := range rowsA {
		assert.Equal(t, int64(i+1), r.Seq)
	}
}

func TestMemoryStore_ExactlyOnceAcrossRedeliveryAndBuses(t *testing.T) {
	ctx := context.Background()
	l := store.NewMemoryStore()
	env := notify.Envelope{CustomerID: "C", Seq: 1, Body: "hello"}

	first, err := l.RecordArrival(ctx, env, bus.OriginLegacy)
	require.NoError(t, err)
	assert.True(t, first.Inserted)

	// Same bus redelivers (crash before ack was observed by the broker).
	redel, err := l.RecordArrival(ctx, env, bus.OriginLegacy)
	require.NoError(t, err)
	assert.False(t, redel.Inserted, "redelivery must not create a second row")

	// Dual delivery: the other bus carries the same logical notification.
	dual, err := l.RecordArrival(ctx, env, bus.OriginNew)
	require.NoError(t, err)
	assert.False(t, dual.Inserted)
	assert.ElementsMatch(t, []bus.Origin{bus.OriginLegacy, bus.OriginNew}, dual.Origins)

	arrivals, delivered, err := l.Counts(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, arrivals, "one logical notification only")
	assert.Equal(t, 1, delivered, "booked exactly once")

	origins, err := l.ArrivalOrigins(ctx, env.Identity())
	require.NoError(t, err)
	assert.ElementsMatch(t, []bus.Origin{bus.OriginLegacy, bus.OriginNew}, origins)
}

func TestMemoryStore_IdenticalBrokerNumberingDoesNotMerge(t *testing.T) {
	// The two buses use their own delivery numbering. If both happen to use
	// broker delivery "1" for different notifications, the ledger keys on
	// (customer, seq) from the envelope and keeps both.
	ctx := context.Background()
	l := store.NewMemoryStore()
	record(t, ctx, l, "X", 1, bus.OriginLegacy)
	record(t, ctx, l, "Y", 1, bus.OriginNew)

	arrivals, _, err := l.Counts(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, arrivals)

	progress, err := l.AllProgress(ctx)
	require.NoError(t, err)
	require.Len(t, progress, 2)
}

func TestMemoryStore_PerCustomerSequencesIndependent(t *testing.T) {
	ctx := context.Background()
	l := store.NewMemoryStore()
	for _, customer := range []string{"p1", "p2"} {
		for seq := int64(1); seq <= 5; seq++ {
			record(t, ctx, l, customer, seq, bus.OriginNew)
		}
	}
	all, err := l.AllProgress(ctx)
	require.NoError(t, err)
	require.Len(t, all, 2)
	for _, p := range all {
		assert.Equal(t, int64(5), p.DeliveredUpTo)
		assert.Empty(t, p.Pending)
	}
}

func TestMemoryStore_RejectsInvalidEnvelope(t *testing.T) {
	ctx := context.Background()
	l := store.NewMemoryStore()
	_, err := l.RecordArrival(ctx, notify.Envelope{CustomerID: "Z", Seq: 0}, bus.OriginLegacy)
	assert.Error(t, err)
}

func record(t *testing.T, ctx context.Context, l store.Ledger, customer string, seq int64, origin bus.Origin) {
	t.Helper()
	_, err := l.RecordArrival(ctx, notify.Envelope{
		CustomerID: customer,
		Seq:        seq,
		Body:       "body",
	}, origin)
	require.NoError(t, err)
}
