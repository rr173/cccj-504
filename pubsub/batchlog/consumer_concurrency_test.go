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
)

// TestConcurrentGroupWorkersAndCompaction runs many workers of one group
// claiming and acknowledging concurrently while an operator loop advances the
// retention boundary and compacts. Every message must be acknowledged exactly
// once, and after reopen the group watermark covers the whole topic while the
// physical log keeps exactly what no group owes anymore.
func TestConcurrentGroupWorkersAndCompaction(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	store := openStoreAt(t, dir)

	const total = 400
	for i := 1; i <= total; i++ {
		require.NoError(t, store.Publish("t", message.NewMessage(
			fmt.Sprintf("u-%d", i), []byte(fmt.Sprintf("p-%d", i)))))
	}
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "g"))

	// Track every successful ack: each seq exactly once across all workers.
	var ackedMu sync.Mutex
	acked := make(map[uint64]struct{})
	var ackCalls atomic.Int64

	var workerWg sync.WaitGroup
	stop := make(chan struct{})

	// 8 workers, each looping Claim/Ack with occasional abandon to exercise
	// redelivery and delivery fencing.
	for w := 0; w < 8; w++ {
		workerWg.Add(1)
		go func(w int) {
			defer workerWg.Done()
			sess, err := store.OpenConsumerSession(ctx, "t", "g")
			if err != nil {
				return
			}
			defer sess.Close()
			for {
				select {
				case <-stop:
					return
				default:
				}
				claimCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				d, err := sess.Claim(claimCtx)
				cancel()
				if err != nil {
					return
				}
				seq := d.Seq()
				if w%3 == 0 && seq%7 == 0 {
					// Exercise abandon + redelivery.
					if err := d.Abandon(ctx); err != nil {
						return
					}
					continue
				}
				if err := d.Ack(ctx); err != nil {
					// Stale delivery after a racing abandon/close: retry.
					continue
				}
				ackCalls.Add(1)
				ackedMu.Lock()
				if _, dup := acked[seq]; dup {
					panic(fmt.Sprintf("seq %d acknowledged twice", seq))
				}
				acked[seq] = struct{}{}
				ackedMu.Unlock()
			}
		}(w)
	}

	// Operator loop: keep the boundary ahead of the group and compact. Because
	// the floor clamps to the group watermark, owed messages are never removed.
	var compWg sync.WaitGroup
	compWg.Add(1)
	go func() {
		defer compWg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			wm := store.CommitPoint()
			_ = store.SetRetentionBoundary(ctx, "t", wm)
			_, _ = store.Compact(ctx, "t")
			time.Sleep(time.Millisecond)
		}
	}()

	// Wait until every message was acked.
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		ackedMu.Lock()
		done := len(acked)
		ackedMu.Unlock()
		if done == total {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	workerWg.Wait()
	compWg.Wait()

	ackedMu.Lock()
	require.Len(t, acked, total, "every message acknowledged exactly once")
	ackedMu.Unlock()

	infos, err := store.ConsumerGroupInfos("t")
	require.NoError(t, err)
	require.Len(t, infos, 1)
	assert.Equal(t, uint64(total), infos[0].Watermark)
	assert.Empty(t, infos[0].PendingAcks)
	assert.Zero(t, infos[0].InFlight)

	// Final compaction can now reclaim the whole topic (boundary at watermark).
	require.NoError(t, store.SetRetentionBoundary(ctx, "t", total))
	rep, err := store.Compact(ctx, "t")
	require.NoError(t, err)
	assert.Equal(t, uint64(total), rep.ReclaimFloor)
	require.NoError(t, store.Close())

	// Reopen: progress persists, nothing is redelivered, and no reclaimed
	// message resurrects.
	reopened := openStoreAt(t, dir)
	defer reopened.Close()

	infos2, err := reopened.ConsumerGroupInfos("t")
	require.NoError(t, err)
	require.Len(t, infos2, 1)
	assert.Equal(t, uint64(total), infos2[0].Watermark)
	assert.Empty(t, infos2[0].PendingAcks)

	sess, err := reopened.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	defer sess.Close()
	probeCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if _, err := sess.Claim(probeCtx); err == nil {
		t.Fatal("no message should be redelivered after full ack and restart")
	}

	snap, err := reopened.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()
	msgs, err := snap.Read("t")
	require.NoError(t, err)
	assert.Empty(t, msgs, "reclaimed messages must not resurrect")

	// Workers and ops can continue: a new publish is delivered and compacted.
	require.NoError(t, reopened.Publish("t", message.NewMessage(watermill.NewUUID(), []byte("after"))))
	d := mustClaim(t, ctx, sess)
	assert.Equal(t, uint64(total+1), d.Seq())
	require.NoError(t, d.Ack(ctx))
}

// TestTwoGroupsWithInterleavedCompactionAndRestart interleaves two groups at
// different speeds with compaction and then reopens, asserting each group
// independently resumes exactly its own unacknowledged suffix.
func TestTwoGroupsWithInterleavedCompactionAndRestart(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	store := openStoreAt(t, dir)

	const total = 50
	for i := 1; i <= total; i++ {
		require.NoError(t, store.Publish("t", message.NewMessage(watermill.NewUUID(), []byte("x"))))
	}
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "a"))
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "b"))

	sessA, err := store.OpenConsumerSession(ctx, "t", "a")
	require.NoError(t, err)
	ackRange(t, ctx, sessA, 1, 40) // group a ahead
	require.NoError(t, sessA.Close())

	sessB, err := store.OpenConsumerSession(ctx, "t", "b")
	require.NoError(t, err)
	ackRange(t, ctx, sessB, 1, 15) // group b behind
	require.NoError(t, sessB.Close())

	// Compact with a boundary beyond everything: floor must follow group b.
	require.NoError(t, store.SetRetentionBoundary(ctx, "t", total))
	rep, err := store.Compact(ctx, "t")
	require.NoError(t, err)
	assert.Equal(t, uint64(15), rep.ReclaimFloor)
	require.NoError(t, store.Close())

	reopened := openStoreAt(t, dir)
	defer reopened.Close()

	infos, err := reopened.ConsumerGroupInfos("t")
	require.NoError(t, err)
	require.Len(t, infos, 2)
	wm := map[string]uint64{}
	for _, info := range infos {
		wm[info.Group] = info.Watermark
	}
	assert.Equal(t, uint64(40), wm["a"])
	assert.Equal(t, uint64(15), wm["b"])

	// Both groups resume their own suffixes.
	sessA2, err := reopened.OpenConsumerSession(ctx, "t", "a")
	require.NoError(t, err)
	ackRange(t, ctx, sessA2, 41, total)
	require.NoError(t, sessA2.Close())

	sessB2, err := reopened.OpenConsumerSession(ctx, "t", "b")
	require.NoError(t, err)
	ackRange(t, ctx, sessB2, 16, total)
	require.NoError(t, sessB2.Close())

	rep2, err := reopened.Compact(ctx, "t")
	require.NoError(t, err)
	assert.Equal(t, uint64(total), rep2.ReclaimFloor)
}
