package brokerfake_test

import (
	"context"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/example/notification-service/internal/brokerfake"
	"github.com/example/notification-service/internal/bus"
)

func TestFakeBus_IndependentBusesDoNotShareState(t *testing.T) {
	legacy := brokerfake.New(bus.OriginLegacy, "notifications")
	newBus := brokerfake.New(bus.OriginNew, "notifications")
	defer legacy.Close()
	defer newBus.Close()

	ctx := context.Background()
	// Same Watermill UUID on both buses models identical broker numbering:
	// each bus must track its own ack lifecycle independently.
	msg := message.NewMessage("broker-delivery-1", []byte(`{"customer_id":"c","seq":1,"body":"x"}`))
	require.NoError(t, legacy.Publish("notifications", msg))
	require.NoError(t, newBus.Publish("notifications", msg))

	lch, err := brokerfake.NewGrouped(legacy, "g").Subscribe(ctx, "notifications")
	require.NoError(t, err)
	nch, err := brokerfake.NewGrouped(newBus, "g").Subscribe(ctx, "notifications")
	require.NoError(t, err)

	gotLegacy := recv(t, lch)
	gotNew := recv(t, nch)
	require.Equal(t, "broker-delivery-1", gotLegacy.UUID)
	require.Equal(t, "broker-delivery-1", gotNew.UUID)

	// Ack only the legacy copy: the new copy must remain unacked.
	require.True(t, gotLegacy.Ack())
	require.Eventually(t, func() bool { return legacy.Acked("broker-delivery-1") }, time.Second, 10*time.Millisecond)
	assert.False(t, newBus.Acked("broker-delivery-1"), "buses must not share ack state")
	assert.Equal(t, 1, newBus.PendingCount(), "the new bus still holds its own copy")
}

func TestFakeBus_NackRequeuesAtHeadPreservingOrder(t *testing.T) {
	fb := brokerfake.New(bus.OriginLegacy, "t")
	defer fb.Close()

	for _, uuid := range []string{"m1", "m2", "m3"} {
		require.NoError(t, fb.Publish("t", message.NewMessage(uuid, []byte("{}"))))
	}
	ctx := context.Background()
	ch, err := brokerfake.NewGrouped(fb, "grp").Subscribe(ctx, "t")
	require.NoError(t, err)

	first := recv(t, ch)
	require.Equal(t, "m1", first.UUID)
	require.True(t, first.Nack())

	// Redelivery must be m1 again at the head, then m2, m3.
	redelivered := recv(t, ch)
	assert.Equal(t, "m1", redelivered.UUID)
	require.True(t, redelivered.Ack())
	for _, want := range []string{"m2", "m3"} {
		m := recv(t, ch)
		assert.Equal(t, want, m.UUID)
		require.True(t, m.Ack())
	}
	require.Eventually(t, func() bool { return fb.PendingCount() == 0 }, time.Second, 10*time.Millisecond)
}

func TestFakeBus_DurableReplayAcrossReconnect(t *testing.T) {
	fb := brokerfake.New(bus.OriginNew, "t")
	defer fb.Close()

	require.NoError(t, fb.Publish("t", message.NewMessage("d1", []byte("{}"))))

	subCtx, cancel := context.WithCancel(context.Background())
	ch, err := brokerfake.NewGrouped(fb, "durable").Subscribe(subCtx, "t")
	require.NoError(t, err)
	m := recv(t, ch)
	require.Equal(t, "d1", m.UUID)
	// Consumer disappears before acking, like a crashed worker.
	cancel()

	// Reconnect with the same group: the unacked message is deliverable again.
	ch2, err := brokerfake.NewGrouped(fb, "durable").Subscribe(context.Background(), "t")
	require.NoError(t, err)
	m2 := recv(t, ch2)
	assert.Equal(t, "d1", m2.UUID)
	require.True(t, m2.Ack())
	require.Eventually(t, func() bool { return fb.Acked("d1") }, time.Second, 10*time.Millisecond)
}

func TestFakeBus_ConsumerGroupsCompeteAndIsolate(t *testing.T) {
	fb := brokerfake.New(bus.OriginLegacy, "t")
	defer fb.Close()
	require.NoError(t, fb.Publish("t", message.NewMessage("x1", []byte("{}"))))

	g1, err := brokerfake.NewGrouped(fb, "group-1").Subscribe(context.Background(), "t")
	require.NoError(t, err)
	g2, err := brokerfake.NewGrouped(fb, "group-2").Subscribe(context.Background(), "t")
	require.NoError(t, err)

	m1 := recv(t, g1)
	m2 := recv(t, g2)
	assert.Equal(t, "x1", m1.UUID)
	assert.Equal(t, "x1", m2.UUID, "distinct groups each get a copy")
	require.True(t, m1.Ack())
	require.Eventually(t, func() bool { return fb.Acked("x1") }, time.Second, 10*time.Millisecond,
		"first group's ack is recorded independently")
	require.True(t, m2.Ack())
	require.Eventually(t, func() bool { return fb.PendingCount() == 0 }, time.Second, 10*time.Millisecond,
		"both groups settled their independent views")
}

func recv(t *testing.T, ch <-chan *message.Message) *message.Message {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for fake bus message")
		return nil
	}
}
