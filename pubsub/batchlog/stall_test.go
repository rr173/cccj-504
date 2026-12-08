package batchlog_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/pubsub/batchlog"
)

// stallVolume wraps a real Volume and blocks the first (or every) Append while
// the gate is closed, simulating a topic's local volume write request that
// never completes. All other Volume operations delegate to the healthy
// underlying volume.
type stallVolume struct {
	inner   batchlog.Volume
	entered chan struct{}
	release chan struct{}

	blocking atomic.Bool
	released atomic.Bool

	enterOnce sync.Once
}

func newStallVolume(inner batchlog.Volume) *stallVolume {
	v := &stallVolume{
		inner:   inner,
		entered: make(chan struct{}, 16),
		release: make(chan struct{}),
	}
	v.blocking.Store(true)
	return v
}

func (v *stallVolume) Dir() string { return v.inner.Dir() }

func (v *stallVolume) Append(ctx context.Context, frame []byte) (int64, error) {
	if v.blocking.Load() {
		v.enterOnce.Do(func() {
			select {
			case v.entered <- struct{}{}:
			default:
			}
		})
		select {
		case <-v.release:
			v.blocking.Store(false)
			v.released.Store(true)
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return v.inner.Append(ctx, frame)
}

func (v *stallVolume) Scan(ctx context.Context) ([]batchlog.Frame, int64, error) {
	return v.inner.Scan(ctx)
}
func (v *stallVolume) Truncate(ctx context.Context, size int64) error {
	return v.inner.Truncate(ctx, size)
}
func (v *stallVolume) Rewrite(ctx context.Context, frames [][]byte) error {
	return v.inner.Rewrite(ctx, frames)
}
func (v *stallVolume) LoadRetention(ctx context.Context) (uint64, bool, error) {
	return v.inner.LoadRetention(ctx)
}
func (v *stallVolume) StoreRetention(ctx context.Context, seq uint64) error {
	return v.inner.StoreRetention(ctx, seq)
}
func (v *stallVolume) LoadPhysicalFloor(ctx context.Context) (uint64, bool, error) {
	return v.inner.LoadPhysicalFloor(ctx)
}
func (v *stallVolume) StorePhysicalFloor(ctx context.Context, seq uint64) error {
	return v.inner.StorePhysicalFloor(ctx, seq)
}
func (v *stallVolume) Close() error { return v.inner.Close() }

func waitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// TestStalledVolumeIsolatesHealthyTopics reproduces the store-transfer
// scenario: the outbound volume's write stalls while a transfer batch touches
// outbound+inbound. The inventory (盘点) topic must still complete at least
// 100 sequential publishes with reads and compaction; neither outbound nor
// inbound may expose the half transfer. Releasing the stall lets the
// transfer commit and both sides continue.
func TestStalledVolumeIsolatesHealthyTopics(t *testing.T) {
	root := t.TempDir()
	outDir := t.TempDir()
	inDir := t.TempDir()
	invDir := t.TempDir()
	ctx := context.Background()

	outInner, err := batchlog.NewOSVolume(outDir)
	require.NoError(t, err)
	inVol, err := batchlog.NewOSVolume(inDir)
	require.NoError(t, err)
	invVol, err := batchlog.NewOSVolume(invDir)
	require.NoError(t, err)
	outStall := newStallVolume(outInner)

	store, err := batchlog.Open(ctx, batchlog.Config{
		RootDir: root,
		Logger:  watermill.NopLogger{},
		Volumes: map[string]batchlog.Volume{
			"outbound":  outStall,
			"inbound":   inVol,
			"inventory": invVol,
		},
	})
	require.NoError(t, err)
	defer store.Close()

	transferOut := message.NewMessage(watermill.NewUUID(), []byte("transfer-OUTBOUND-payload"))
	transferOut.Metadata.Set("order_id", "PO-TRANSFER-1")
	transferOut.Metadata.Set("side", "out")
	transferIn := message.NewMessage(watermill.NewUUID(), []byte("transfer-INBOUND-payload"))
	transferIn.Metadata.Set("order_id", "PO-TRANSFER-1")
	transferIn.Metadata.Set("side", "in")

	transferBatchID := "transfer-PO-TRANSFER-1"
	transferDone := make(chan *batchlog.Commit, 1)
	transferErr := make(chan error, 1)
	go func() {
		c, err := store.PublishBatch(ctx, batchlog.Batch{
			ID: transferBatchID,
			Entries: []batchlog.Entry{
				{Topic: "outbound", Message: transferOut},
				{Topic: "inbound", Message: transferIn},
			},
		})
		if err != nil {
			transferErr <- err
			return
		}
		transferDone <- c
	}()

	// The outbound write request is stuck.
	waitSignal(t, outStall.entered, "outbound append to enter stall")

	// The transfer must not have committed while the volume is stalled.
	select {
	case c := <-transferDone:
		t.Fatalf("transfer committed while outbound volume stalled: %+v", c)
	case err := <-transferErr:
		t.Fatalf("transfer failed while stalled: %v", err)
	case <-time.After(300 * time.Millisecond):
	}

	// During the stall: 100 sequential inventory publishes, each followed by a
	// snapshot read that observes exactly the published prefix.
	for i := 1; i <= 100; i++ {
		payload := []byte(fmt.Sprintf("inventory-seq-%03d", i))
		m := message.NewMessage(watermill.NewUUID(), payload)
		m.Metadata.Set("seq", fmt.Sprintf("%d", i))
		require.NoError(t, store.Publish("inventory", m), "inventory publish %d", i)

		snap, err := store.OpenSnapshotTopics(ctx, "inventory")
		require.NoError(t, err, "inventory snapshot %d", i)
		msgs, err := snap.Read("inventory")
		require.NoError(t, err)
		require.Len(t, msgs, i, "inventory read count after publish %d", i)
		assert.Equal(t, payload, []byte(msgs[i-1].Payload), "inventory latest payload at %d", i)
		require.NoError(t, snap.Close())
	}

	// A cross-topic snapshot of the healthy inbound/inventory topics must not
	// show the half transfer on the inbound side (its prepare frame is
	// uncommitted).
	healthySnap, err := store.OpenSnapshotTopics(ctx, "inbound", "inventory")
	require.NoError(t, err)
	inDuringStall, err := healthySnap.Read("inbound")
	require.NoError(t, err)
	assert.Empty(t, inDuringStall, "inbound must not expose the uncommitted transfer")
	invDuringStall, err := healthySnap.Read("inventory")
	require.NoError(t, err)
	require.Len(t, invDuringStall, 100)
	require.NoError(t, healthySnap.Close())

	// An outbound-scoped snapshot also sees no transfer (read path is
	// in-memory and never blocks on the stalled volume).
	outSnapDuring, err := store.OpenSnapshotTopics(ctx, "outbound")
	require.NoError(t, err)
	outDuringStall, err := outSnapDuring.Read("outbound")
	require.NoError(t, err)
	assert.Empty(t, outDuringStall)
	require.NoError(t, outSnapDuring.Close())

	// Compaction of inventory data that has left the retention range must
	// complete on the healthy volume while outbound is still stalled.
	oldInvSnap, err := store.OpenSnapshotTopics(ctx, "inventory")
	require.NoError(t, err)
	defer oldInvSnap.Close()
	oldInvMsgs, err := oldInvSnap.Read("inventory")
	require.NoError(t, err)
	require.Len(t, oldInvMsgs, 100)

	require.NoError(t, store.SetRetentionBoundary(ctx, "inventory", 50))
	rep, err := store.Compact(ctx, "inventory")
	require.NoError(t, err, "inventory compaction must succeed while outbound is stalled")
	assert.Equal(t, uint64(50), rep.ReclaimFloor)
	assert.Equal(t, 50, rep.MessagesReclaimed)

	newInvSnap, err := store.OpenSnapshotTopics(ctx, "inventory")
	require.NoError(t, err)
	defer newInvSnap.Close()
	newInvMsgs, err := newInvSnap.Read("inventory")
	require.NoError(t, err)
	require.Len(t, newInvMsgs, 50, "new inventory snapshot sees only retained suffix")
	assert.Equal(t, "inventory-seq-051", string(newInvMsgs[0].Payload))
	assert.Equal(t, "inventory-seq-100", string(newInvMsgs[49].Payload))

	// The snapshot opened before compaction still reads all 100.
	stillOld, err := oldInvSnap.Read("inventory")
	require.NoError(t, err)
	require.Len(t, stillOld, 100)

	// Release the stalled outbound write. The transfer batch must then commit.
	var transferCommit *batchlog.Commit
	close(outStall.release)
	select {
	case commit := <-transferDone:
		require.NotNil(t, commit)
		transferCommit = commit
		assert.Equal(t, transferBatchID, commit.BatchID)
		var topics []string
		for _, p := range commit.Parts {
			topics = append(topics, p.Topic)
		}
		assert.ElementsMatch(t, []string{"outbound", "inbound"}, topics)
	case err := <-transferErr:
		t.Fatalf("transfer failed after stall release: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("transfer did not complete after stall release")
	}

	// Both sides now expose the complete transfer with original Watermill
	// identity and content, atomically at the same commit point.
	finalSnap, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer finalSnap.Close()

	outAfter, err := finalSnap.Read("outbound")
	require.NoError(t, err)
	require.Len(t, outAfter, 1)
	assert.True(t, outAfter[0].Equals(transferOut), "outbound message preserved")

	inAfter, err := finalSnap.Read("inbound")
	require.NoError(t, err)
	require.Len(t, inAfter, 1)
	assert.True(t, inAfter[0].Equals(transferIn), "inbound message preserved")

	// The snapshot is fixed at the transfer's commit point (the 100 inventory
	// publishes consumed global commit sequences 1..100 first).
	require.NotNil(t, transferCommit)
	assert.Equal(t, transferCommit.Seq, finalSnap.Point())

	// Both topics continue to accept and expose new work after the stall.
	require.NoError(t, store.Publish("outbound", message.NewMessage(watermill.NewUUID(), []byte("outbound-after"))))
	require.NoError(t, store.Publish("inbound", message.NewMessage(watermill.NewUUID(), []byte("inbound-after"))))
	againSnap, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer againSnap.Close()
	outAgain, err := againSnap.Read("outbound")
	require.NoError(t, err)
	require.Len(t, outAgain, 2)
	assert.Equal(t, "outbound-after", string(outAgain[1].Payload))
	inAgain, err := againSnap.Read("inbound")
	require.NoError(t, err)
	require.Len(t, inAgain, 2)
	assert.Equal(t, "inbound-after", string(inAgain[1].Payload))

	// Close and reopen: everything durable and retention honored. The previous
	// volume handles were closed by Store.Close, so open fresh volumes on the
	// same directories (each still on its own local directory/volume).
	require.NoError(t, store.Close())

	reopenOut, err := batchlog.NewOSVolume(outDir)
	require.NoError(t, err)
	reopenIn, err := batchlog.NewOSVolume(inDir)
	require.NoError(t, err)
	reopenInv, err := batchlog.NewOSVolume(invDir)
	require.NoError(t, err)

	reopened, err := batchlog.Open(ctx, batchlog.Config{
		RootDir: root,
		Logger:  watermill.NopLogger{},
		Volumes: map[string]batchlog.Volume{
			"outbound":  reopenOut,
			"inbound":   reopenIn,
			"inventory": reopenInv,
		},
	})
	require.NoError(t, err)
	defer reopened.Close()

	snap, err := reopened.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()

	inv, err := snap.Read("inventory")
	require.NoError(t, err)
	require.Len(t, inv, 50, "inventory retention boundary survives restart")
	assert.Equal(t, "inventory-seq-051", string(inv[0].Payload))

	outR, err := snap.Read("outbound")
	require.NoError(t, err)
	require.Len(t, outR, 2)
	assert.Equal(t, transferOut.UUID, outR[0].UUID)
	inR, err := snap.Read("inbound")
	require.NoError(t, err)
	require.Len(t, inR, 2)
	assert.Equal(t, transferIn.UUID, inR[0].UUID)
}
