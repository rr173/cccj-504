package brokerfake_test

import (
	"context"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/stretchr/testify/require"

	"github.com/example/notification-service/internal/brokerfake"
	"github.com/example/notification-service/internal/bus"
)

func newBusFor(t *testing.T) *brokerfake.FakeBus {
	t.Helper()
	fb := brokerfake.New(bus.OriginLegacy, "t")
	t.Cleanup(func() { _ = fb.Close() })
	return fb
}

// TestFakeBus_RetainsMessagesBeforeAnyConsumer models notifications that were
// broker-confirmed before the migration: they sit durably on the queue with
// no consumer and must remain deliverable once a consumer attaches later.
func TestFakeBus_RetainsMessagesBeforeAnyConsumer(t *testing.T) {
	fb := newBusFor(t)

	// Publish with no subscriber at all, like a pre-migration backlog.
	for _, uuid := range []string{"old-1", "old-2", "old-3"} {
		require.NoError(t, fb.Publish("t", message.NewMessage(uuid, []byte("{}"))))
	}
	require.Equal(t, 3, fb.PendingCount())

	// A consumer appears much later (the service starts / re-attaches).
	ch, err := fb.Subscribe(context.Background(), "late-group")
	require.NoError(t, err)
	got := map[string]bool{}
	for i := 0; i < 3; i++ {
		m := recv(t, ch)
		got[m.UUID] = true
		require.True(t, m.Ack())
	}
	require.Equal(t, map[string]bool{"old-1": true, "old-2": true, "old-3": true}, got)
	require.Eventually(t, func() bool { return fb.PendingCount() == 0 }, time.Second, 10*time.Millisecond)
}

// TestFakeBus_CloseIsIdempotentAndKeepsAckHistory ensures shutdown does not
// erase the evidence operators check after the legacy bus responsibility ends.
func TestFakeBus_CloseIsIdempotentAndKeepsAckHistory(t *testing.T) {
	fb := newBusFor(t)
	require.NoError(t, fb.Publish("t", message.NewMessage("keep", []byte("{}"))))
	ch, err := fb.Subscribe(context.Background(), "g")
	require.NoError(t, err)
	m := recv(t, ch)
	require.True(t, m.Ack())
	require.Eventually(t, func() bool { return fb.Acked("keep") }, time.Second, 10*time.Millisecond)

	require.NoError(t, fb.Close())
	require.NoError(t, fb.Close(), "double close must not error")
	require.True(t, fb.Acked("keep"), "ack history survives close")
}

// TestFakeBus_PublishAfterCloseFailsCleanly verifies no silent message loss:
// writing to a retired bus returns an explicit error instead of succeeding.
func TestFakeBus_PublishAfterCloseFailsCleanly(t *testing.T) {
	fb := newBusFor(t)
	require.NoError(t, fb.Close())
	err := fb.Publish("t", message.NewMessage("x", []byte("{}")))
	require.ErrorIs(t, err, brokerfake.ErrBusClosed)
}
