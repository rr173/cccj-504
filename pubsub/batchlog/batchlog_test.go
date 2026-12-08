package batchlog_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/pubsub/batchlog"
)

func newTestStore(t *testing.T) (*batchlog.Store, string) {
	t.Helper()
	dir := t.TempDir()
	store, err := batchlog.Open(context.Background(), batchlog.Config{
		RootDir: dir,
		Logger:  watermill.NewStdLogger(false, false),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	return store, dir
}

func TestSmokeBatchAcrossTopicsAndSnapshot(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	out := message.NewMessage(watermill.NewUUID(), []byte("outbound-payload"))
	out.Metadata.Set("order_id", "PO-1")
	out.Metadata.Set("dir", "store-08")
	in := message.NewMessage(watermill.NewUUID(), []byte("inbound-payload"))
	in.Metadata.Set("order_id", "PO-1")

	commit, err := store.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
		{Topic: "inventory.outbound", Message: out},
		{Topic: "inventory.inbound", Message: in},
	}})
	require.NoError(t, err)
	assert.Equal(t, uint64(1), commit.Seq)
	require.Len(t, commit.Parts, 2)

	snap, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()
	assert.Equal(t, uint64(1), snap.Point())

	gotOut, err := snap.Read("inventory.outbound")
	require.NoError(t, err)
	require.Len(t, gotOut, 1)
	assert.True(t, gotOut[0].Equals(out), "outbound message must preserve UUID/metadata/payload")

	gotIn, err := snap.Read("inventory.inbound")
	require.NoError(t, err)
	require.Len(t, gotIn, 1)
	assert.True(t, gotIn[0].Equals(in))

	// Mutating a returned message must not corrupt the snapshot.
	gotOut[0].Payload[0] ^= 0xff
	again, err := snap.Read("inventory.outbound")
	require.NoError(t, err)
	assert.Equal(t, "outbound-payload", string(again[0].Payload))
}

func TestSnapshotFixedAtCommitPoint(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	c1, err := store.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
		{Topic: "t", Message: message.NewMessage("u1", []byte("one"))},
	}})
	require.NoError(t, err)

	snap1, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap1.Close()
	assert.Equal(t, c1.Seq, snap1.Point())

	_, err = store.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
		{Topic: "t", Message: message.NewMessage("u2", []byte("two"))},
	}})
	require.NoError(t, err)

	snap2, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap2.Close()

	old, err := snap1.Read("t")
	require.NoError(t, err)
	require.Len(t, old, 1)
	assert.Equal(t, "one", string(old[0].Payload))

	newer, err := snap2.Read("t")
	require.NoError(t, err)
	require.Len(t, newer, 2)
	assert.Equal(t, "one", string(newer[0].Payload))
	assert.Equal(t, "two", string(newer[1].Payload))
}

func TestSnapshotAtExplicitCommittedPoint(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	c1, err := store.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
		{Topic: "t", Message: message.NewMessage("u1", []byte("one"))},
	}})
	require.NoError(t, err)
	c2, err := store.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
		{Topic: "t", Message: message.NewMessage("u2", []byte("two"))},
	}})
	require.NoError(t, err)
	require.Equal(t, uint64(2), c2.Seq)

	// Explicit historical point sees only the first commit.
	hist, err := store.OpenSnapshotAt(ctx, c1.Seq)
	require.NoError(t, err)
	defer hist.Close()
	assert.Equal(t, c1.Seq, hist.Point())
	msgs, err := hist.Read("t")
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	assert.Equal(t, "one", string(msgs[0].Payload))

	// A point ahead of the latest commit is rejected.
	_, err = store.OpenSnapshotAt(ctx, c2.Seq+1)
	require.Error(t, err)
}

func TestStoreImplementsPublisher(t *testing.T) {
	store, _ := newTestStore(t)
	var _ message.Publisher = store

	msg := message.NewMessage(watermill.NewUUID(), []byte("via-publish"))
	require.NoError(t, store.Publish("pub-topic", msg))

	snap, err := store.OpenSnapshot(context.Background())
	require.NoError(t, err)
	defer snap.Close()
	got, err := snap.Read("pub-topic")
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.True(t, got[0].Equals(msg))

	require.NoError(t, store.Close())
	assert.ErrorIs(t, store.Publish("x", msg), batchlog.ErrClosed)
	assert.NoError(t, store.Close()) // idempotent
}
