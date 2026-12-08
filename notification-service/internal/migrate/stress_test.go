package migrate_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/example/notification-service/internal/bus"
	"github.com/example/notification-service/internal/config"
	"github.com/example/notification-service/internal/notify"
	"github.com/example/notification-service/internal/store"
)

// TestStress_AllConfirmedBookedExactlyOnce hammers the service from many
// goroutines on both buses, deliberately including a delayed seq per
// customer, then asserts the terminal property from the requirements:
// every confirmed notification is eventually booked by number, exactly once.
func TestStress_AllConfirmedBookedExactlyOnce(t *testing.T) {
	h := newHarness(t, config.ModeDual)
	ctx := context.Background()

	const customers = 4
	const maxSeq = 60

	var wg sync.WaitGroup
	// Two independent producer pools model overlapping in-flight requests
	// from both buses across at least two customer processes.
	for c := 0; c < customers; c++ {
		customerID := fmt.Sprintf("stress-%d", c)
		// Both shards skip the same seq: a real gap visible to both buses,
		// filled explicitly only after all other seqs have been published.
		heldSeq := int64(7 + c)
		for _, origin := range []bus.Origin{bus.OriginLegacy, bus.OriginNew} {
			wg.Add(1)
			go func(customer string, origin bus.Origin) {
				defer wg.Done()
				for seq := int64(1); seq <= maxSeq; seq++ {
					if seq == heldSeq {
						continue // gap held back by every shard
					}
					env := notify.Envelope{
						CustomerID: customer,
						Seq:        seq,
						Body:       fmt.Sprintf("%s/%d", customer, seq),
					}
					payload, err := env.Marshal()
					require.NoError(t, err)
					msg := messageWithOrigin(origin, payload)
					if origin == bus.OriginLegacy {
						require.NoError(t, h.legacy.Publish(topic, msg))
					} else {
						require.NoError(t, h.newBus.Publish(topic, msg))
					}
					// Tiny jitter so the two buses interleave heavily.
					if seq%9 == 0 {
						time.Sleep(2 * time.Millisecond)
					}
				}
			}(customerID, origin)
		}
	}
	wg.Wait()

	// Now fill every held gap.
	for c := 0; c < customers; c++ {
		customerID := fmt.Sprintf("stress-%d", c)
		heldSeq := int64(7 + c)
		h.publishRaw(ctx, customerID, heldSeq, bus.OriginNew)
	}

	// Terminal assertion: each customer ends with the full contiguous prefix.
	for c := 0; c < customers; c++ {
		customerID := fmt.Sprintf("stress-%d", c)
		rows := h.waitDelivered(customerID, maxSeq)
		require.Len(t, rows, maxSeq)
		seen := map[int64]bool{}
		for i, r := range rows {
			assert.Equal(t, int64(i+1), r.Seq, "ledger must stay contiguous")
			assert.False(t, seen[r.Seq], "seq %d booked more than once", r.Seq)
			seen[r.Seq] = true
		}
	}

	arrivals, delivered, err := h.ledger.Counts(ctx)
	require.NoError(t, err)
	assert.Equal(t, customers*maxSeq, arrivals, "one arrival row per logical notification")
	assert.Equal(t, customers*maxSeq, delivered, "one delivery row per confirmed notification")

	// Progress for every customer must show no remaining pending work.
	all, err := h.ledger.AllProgress(ctx)
	require.NoError(t, err)
	for _, p := range all {
		assert.Empty(t, p.Pending, "customer %s still has blocked seqs", p.CustomerID)
		assert.Equal(t, int64(maxSeq), p.DeliveredUpTo)
	}
}

// TestGapThenLateArrival_OrderingAcrossBuses proves that when the new bus
// already holds a later item, filling the gap from the old bus immediately
// promotes the whole blocked prefix without reordering or duplication.
func TestGapThenLateArrivalOrderingAcrossBuses(t *testing.T) {
	h := newHarness(t, config.ModeDual)
	ctx := context.Background()
	customer := "cross-bus"

	h.publishRaw(ctx, customer, 1, bus.OriginLegacy)
	h.publishRaw(ctx, customer, 2, bus.OriginNew)
	h.publishRaw(ctx, customer, 4, bus.OriginNew) // gap at 3
	h.waitDelivered(customer, 2)

	// seq 4 must stay blocked despite already being on the new bus.
	blocked, err := h.ledger.Delivered(ctx, customer, 0)
	require.NoError(t, err)
	require.Len(t, blocked, 2)

	// Gap arrives late on the old bus.
	h.publishRaw(ctx, customer, 3, bus.OriginLegacy)
	rows := h.waitDelivered(customer, 4)
	for i, r := range rows {
		assert.Equal(t, int64(i+1), r.Seq)
	}

	// Both origins visible across the customer's notifications.
	origins3, err := h.ledger.ArrivalOrigins(ctx, notify.Key{CustomerID: customer, Seq: 3})
	require.NoError(t, err)
	assert.Equal(t, []bus.Origin{bus.OriginLegacy}, origins3)
	origins4, err := h.ledger.ArrivalOrigins(ctx, notify.Key{CustomerID: customer, Seq: 4})
	require.NoError(t, err)
	assert.Equal(t, []bus.Origin{bus.OriginNew}, origins4)

	_, delivered, err := h.ledger.Counts(ctx)
	require.NoError(t, err)
	assert.Equal(t, 4, delivered)
}

var _ = store.CustomerProgress{}
