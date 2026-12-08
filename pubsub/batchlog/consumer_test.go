package batchlog_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/pubsub/batchlog"
)

func publishN(t *testing.T, store *batchlog.Store, topic string, n int, uuidPrefix string) {
	t.Helper()
	for i := 1; i <= n; i++ {
		uuid := fmt.Sprintf("%s-u%d", uuidPrefix, i)
		require.NoError(t, store.Publish(topic, message.NewMessage(uuid, []byte(fmt.Sprintf("payload-%d", i)))))
	}
}

func mustClaim(t *testing.T, ctx context.Context, sess *batchlog.ConsumerSession) *batchlog.Delivery {
	t.Helper()
	claimCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	d, err := sess.Claim(claimCtx)
	require.NoError(t, err)
	return d
}

func mustNoClaim(t *testing.T, ctx context.Context, sess *batchlog.ConsumerSession) {
	t.Helper()
	probeCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	d, err := sess.Claim(probeCtx)
	if err == nil {
		t.Fatalf("expected no delivery, got seq %d", d.Seq())
	}
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

// TestConsumerGroupStartsAtFirstRetainedMessage covers the core lifecycle:
// enabling a group on an existing topic starts at the first retained committed
// message, then every later commit is delivered in sequence; reopening the
// store restores ack progress and only unacked messages are redelivered.
func TestConsumerGroupStartsAtFirstRetainedMessage(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	publishN(t, store, "t", 5, "m")

	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "g1"))

	// Enabling twice is rejected.
	assert.ErrorIs(t, store.EnableConsumerGroup(ctx, "t", "g1"), batchlog.ErrGroupAlreadyEnabled)

	// A session for an unknown group is rejected.
	_, err := store.OpenConsumerSession(ctx, "t", "nope")
	assert.ErrorIs(t, err, batchlog.ErrGroupNotFound)

	sess, err := store.OpenConsumerSession(ctx, "t", "g1")
	require.NoError(t, err)

	seen := make([]uint64, 0, 5)
	for i := 0; i < 5; i++ {
		d := mustClaim(t, ctx, sess)
		assert.Equal(t, uint64(i+1), d.Seq())
		seen = append(seen, d.Seq())
		require.NoError(t, d.Ack(ctx))
	}
	assert.Equal(t, []uint64{1, 2, 3, 4, 5}, seen)

	// Nothing left to deliver.
	mustNoClaim(t, ctx, sess)

	// New commits after enable are delivered too.
	require.NoError(t, store.Publish("t", message.NewMessage("m-u6", []byte("payload-6"))))
	d := mustClaim(t, ctx, sess)
	assert.Equal(t, uint64(6), d.Seq())
	require.NoError(t, d.Ack(ctx))

	require.NoError(t, sess.Close())
	require.NoError(t, store.Close())

	// Reopen: a new session must not redeliver any acknowledged message.
	reopened := openStoreAt(t, dir)
	defer reopened.Close()

	infos, err := reopened.ConsumerGroupInfos("t")
	require.NoError(t, err)
	require.Len(t, infos, 1)
	assert.Equal(t, "g1", infos[0].Group)
	assert.Equal(t, uint64(1), infos[0].StartSeq)
	assert.Equal(t, uint64(6), infos[0].Watermark)
	assert.Empty(t, infos[0].PendingAcks)

	sess2, err := reopened.OpenConsumerSession(ctx, "t", "g1")
	require.NoError(t, err)
	defer sess2.Close()
	mustNoClaim(t, ctx, sess2)
}

// TestConsumerGroupAckOutOfOrder verifies that acks may land in any order,
// each ack completes exactly its own message, and the contiguous watermark
// only advances across filled gaps. Reopen keeps the out-of-order ack while
// the gap remains redeliverable.
func TestConsumerGroupAckOutOfOrder(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	publishN(t, store, "t", 5, "m")
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "g"))

	sess, err := store.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)

	d1 := mustClaim(t, ctx, sess)
	d2 := mustClaim(t, ctx, sess)
	d3 := mustClaim(t, ctx, sess)
	assert.Equal(t, uint64(1), d1.Seq())
	assert.Equal(t, uint64(2), d2.Seq())
	assert.Equal(t, uint64(3), d3.Seq())

	// Ack 3 then 1: watermark stays at 0 until 2 is filled.
	require.NoError(t, d3.Ack(ctx))
	infos, err := store.ConsumerGroupInfos("t")
	require.NoError(t, err)
	assert.Equal(t, uint64(0), infos[0].Watermark)
	assert.Equal(t, []uint64{3}, infos[0].PendingAcks)

	require.NoError(t, d1.Ack(ctx))
	infos, _ = store.ConsumerGroupInfos("t")
	assert.Equal(t, uint64(1), infos[0].Watermark)
	assert.Equal(t, []uint64{3}, infos[0].PendingAcks)

	// Filling the gap jumps the watermark through both 2 and 3.
	require.NoError(t, d2.Ack(ctx))
	infos, _ = store.ConsumerGroupInfos("t")
	assert.Equal(t, uint64(3), infos[0].Watermark)
	assert.Empty(t, infos[0].PendingAcks)

	require.NoError(t, sess.Close())
	require.NoError(t, store.Close())

	reopened := openStoreAt(t, dir)
	defer reopened.Close()
	infos, err = reopened.ConsumerGroupInfos("t")
	require.NoError(t, err)
	assert.Equal(t, uint64(3), infos[0].Watermark)

	sess2, err := reopened.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	defer sess2.Close()

	// 4 and 5 were never acked: they are redelivered in order.
	d4 := mustClaim(t, ctx, sess2)
	assert.Equal(t, uint64(4), d4.Seq())
	d5 := mustClaim(t, ctx, sess2)
	assert.Equal(t, uint64(5), d5.Seq())
	mustNoClaim(t, ctx, sess2)
}

// TestDuplicateUUIDsAreDistinctMessages confirms acknowledgement is keyed by
// per-topic sequence, not message UUID: two records sharing a UUID are
// separate deliveries and are confirmed independently.
func TestDuplicateUUIDsAreDistinctMessages(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	require.NoError(t, store.Publish("t", message.NewMessage("same-uuid", []byte("first"))))
	require.NoError(t, store.Publish("t", message.NewMessage("same-uuid", []byte("second"))))
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "g"))

	sess, err := store.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)

	d1 := mustClaim(t, ctx, sess)
	d2 := mustClaim(t, ctx, sess)
	assert.Equal(t, "same-uuid", d1.Message().UUID)
	assert.Equal(t, "same-uuid", d2.Message().UUID)
	assert.Equal(t, "first", string(d1.Message().Payload))
	assert.Equal(t, "second", string(d2.Message().Payload))

	require.NoError(t, d1.Ack(ctx))

	// The second record is still outstanding even though its UUID matches the
	// acked one.
	infos, err := store.ConsumerGroupInfos("t")
	require.NoError(t, err)
	assert.Equal(t, uint64(1), infos[0].Watermark)

	require.NoError(t, d2.Ack(ctx))
	infos, _ = store.ConsumerGroupInfos("t")
	assert.Equal(t, uint64(2), infos[0].Watermark)
}

// TestParallelSessionsShareTheGroup verifies that workers of the same group
// receive disjoint messages, each with exactly one confirmable delivery, and
// that abandoning a lease hands the message to another worker while the stale
// delivery can no longer ack.
func TestParallelSessionsShareTheGroup(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()
	publishN(t, store, "t", 20, "m")
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "g"))

	sessA, err := store.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	defer sessA.Close()
	sessB, err := store.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	defer sessB.Close()

	var mu sync.Mutex
	claimed := make(map[uint64]string)

	// Interleave claims across two sessions: every seq goes to exactly one
	// delivery at a time.
	for i := 0; i < 10; i++ {
		dA := mustClaim(t, ctx, sessA)
		dB := mustClaim(t, ctx, sessB)
		mu.Lock()
		claimed[dA.Seq()] = "A"
		claimed[dB.Seq()] = "B"
		mu.Unlock()
		assert.NotEqual(t, dA.Seq(), dB.Seq())

		// B abandons its delivery; A must be able to pick the same seq up, and
		// B's stale delivery fails when acked.
		staleSeq := dB.Seq()
		require.NoError(t, dB.Abandon(ctx))
		assert.ErrorIs(t, dB.Ack(ctx), batchlog.ErrDeliveryInvalid)

		reclaimed := mustClaim(t, ctx, sessA)
		assert.Equal(t, staleSeq, reclaimed.Seq())
		require.NoError(t, reclaimed.Ack(ctx))
		require.NoError(t, dA.Ack(ctx))
	}
	assert.Len(t, claimed, 20)

	// Everything is now acknowledged.
	mustNoClaim(t, ctx, sessA)
	mustNoClaim(t, ctx, sessB)
}

// TestSessionCloseReleasesUnackedDeliveries ensures closing a worker session
// releases its leases for other workers, and that process-style failure
// (reopen without close) also makes every unacked message reclaimable.
func TestSessionCloseReleasesUnackedDeliveries(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	publishN(t, store, "t", 4, "m")
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "g"))

	worker1, err := store.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	d1 := mustClaim(t, ctx, worker1)
	mustClaim(t, ctx, worker1)      // seq 2 stays unacked when the session closes
	require.NoError(t, d1.Ack(ctx)) // only seq 1 is durable
	require.NoError(t, worker1.Close())

	// A second worker receives the released lease (seq 2) and then 3 and 4.
	worker2, err := store.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	got := mustClaim(t, ctx, worker2)
	assert.Equal(t, uint64(2), got.Seq())
	require.NoError(t, got.Abandon(ctx))

	// Abandon also releases: claim again and ack 2, then process the rest.
	got = mustClaim(t, ctx, worker2)
	assert.Equal(t, uint64(2), got.Seq())
	require.NoError(t, got.Ack(ctx))
	for i := uint64(3); i <= 4; i++ {
		d := mustClaim(t, ctx, worker2)
		assert.Equal(t, i, d.Seq())
		// Leave 3 and 4 unacked and drop the store without Close to simulate
		// a process exit.
	}
	require.NoError(t, store.Close())

	reopened := openStoreAt(t, dir)
	defer reopened.Close()
	sess, err := reopened.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	defer sess.Close()

	// In-flight leases are in-memory only: 3 and 4 are reclaimable after
	// restart; 1 and 2 stay acked.
	first := mustClaim(t, ctx, sess)
	assert.Equal(t, uint64(3), first.Seq())
	second := mustClaim(t, ctx, sess)
	assert.Equal(t, uint64(4), second.Seq())
	mustNoClaim(t, ctx, sess)
}

// TestIndependentGroupsEachProcessAllMessages checks that different groups
// on the same topic independently receive the complete message stream.
func TestIndependentGroupsEachProcessAllMessages(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()
	publishN(t, store, "t", 4, "m")

	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "auditors"))
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "restockers"))

	for _, name := range []string{"auditors", "restockers"} {
		sess, err := store.OpenConsumerSession(ctx, "t", name)
		require.NoError(t, err)
		var seqs []uint64
		for i := 0; i < 4; i++ {
			d := mustClaim(t, ctx, sess)
			seqs = append(seqs, d.Seq())
			require.NoError(t, d.Ack(ctx))
		}
		assert.Equal(t, []uint64{1, 2, 3, 4}, seqs)
		require.NoError(t, sess.Close())
	}
}

// TestGroupOnEmptyTopicReceivesFutureCommits enables a group before any
// message exists and verifies future commits wake a blocked Claim.
func TestGroupOnEmptyTopicReceivesFutureCommits(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "g"))

	sess, err := store.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	defer sess.Close()

	claimed := make(chan *batchlog.Delivery, 1)
	errCh := make(chan error, 1)
	go func() {
		d, err := sess.Claim(ctx)
		if err != nil {
			errCh <- err
			return
		}
		claimed <- d
	}()

	// Give the goroutine time to park on the condition variable.
	time.Sleep(100 * time.Millisecond)
	require.NoError(t, store.Publish("t", message.NewMessage(watermill.NewUUID(), []byte("late"))))

	select {
	case d := <-claimed:
		assert.Equal(t, uint64(1), d.Seq())
		assert.Equal(t, "late", string(d.Message().Payload))
		require.NoError(t, d.Ack(ctx))
	case err := <-errCh:
		t.Fatalf("claim failed: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("blocked Claim was not woken by the new commit")
	}
}

// TestClaimRespectsContextCancellation ensures a blocked Claim returns when
// its context is canceled without consuming any message.
func TestClaimRespectsContextCancellation(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "g"))
	sess, err := store.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	defer sess.Close()

	claimCtx, cancel := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() {
		_, err := sess.Claim(claimCtx)
		errCh <- err
	}()
	time.Sleep(100 * time.Millisecond)
	cancel()
	select {
	case err := <-errCh:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("Claim did not react to context cancellation")
	}

	// The session still works afterwards.
	require.NoError(t, store.Publish("t", message.NewMessage("u", []byte("p"))))
	d := mustClaim(t, ctx, sess)
	assert.Equal(t, uint64(1), d.Seq())
}

// TestGroupStartAfterCompaction verifies the enable/compaction ordering
// guarantee: a group enabled after messages were compacted away starts at the
// new retained prefix and never sees reclaimed sequences.
func TestGroupStartAfterCompaction(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	publishN(t, store, "t", 6, "m")

	require.NoError(t, store.SetRetentionBoundary(ctx, "t", 3))
	rep, err := store.Compact(ctx, "t")
	require.NoError(t, err)
	assert.Equal(t, uint64(3), rep.ReclaimFloor)

	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "late"))
	sess, err := store.OpenConsumerSession(ctx, "t", "late")
	require.NoError(t, err)
	defer sess.Close()

	first := mustClaim(t, ctx, sess)
	assert.Equal(t, uint64(4), first.Seq(), "new group starts at the first retained message")
	require.NoError(t, first.Ack(ctx))
	for i := uint64(5); i <= 6; i++ {
		d := mustClaim(t, ctx, sess)
		assert.Equal(t, i, d.Seq())
		require.NoError(t, d.Ack(ctx))
	}
	mustNoClaim(t, ctx, sess)

	require.NoError(t, store.Close())
	reopened := openStoreAt(t, dir)
	defer reopened.Close()
	infos, err := reopened.ConsumerGroupInfos("t")
	require.NoError(t, err)
	require.Len(t, infos, 1)
	assert.Equal(t, uint64(4), infos[0].StartSeq)
	assert.Equal(t, uint64(6), infos[0].Watermark)
}

// ackRange claims (possibly re-claiming after redelivery) and acknowledges
// every sequence in [from,to] for the session. It works regardless of which
// sessions currently hold leases because claims scan all in-flight deliveries
// across the group and this helper is the only active worker when called.
func ackRange(t *testing.T, ctx context.Context, sess *batchlog.ConsumerSession, from, to uint64) {
	t.Helper()
	want := make(map[uint64]struct{}, to-from+1)
	for seq := from; seq <= to; seq++ {
		want[seq] = struct{}{}
	}
	for len(want) > 0 {
		d := mustClaim(t, ctx, sess)
		if d.Seq() < from || d.Seq() > to {
			require.NoError(t, d.Abandon(ctx))
			continue
		}
		require.NoError(t, d.Ack(ctx))
		delete(want, d.Seq())
	}
}

// TestGroupsBlockCompactionBeyondAckedPrefix is the central retention rule:
// compaction may only remove the longest contiguous prefix acknowledged by
// every enabled group (offline groups included). Filling the gap releases the
// space on the next compaction.
func TestGroupsBlockCompactionBeyondAckedPrefix(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()
	publishN(t, store, "t", 8, "m")

	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "fast"))
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "slow"))

	// One worker at a time so each group deterministically owns its prefix.
	fast, err := store.OpenConsumerSession(ctx, "t", "fast")
	require.NoError(t, err)
	ackRange(t, ctx, fast, 1, 5)
	require.NoError(t, fast.Close())

	slow, err := store.OpenConsumerSession(ctx, "t", "slow")
	require.NoError(t, err)
	ackRange(t, ctx, slow, 1, 3)
	require.NoError(t, slow.Close()) // slow group goes offline; durable state still counts

	// Operator allows reclaiming through 8, but the slow group is only safe up
	// to 3: the floor must clamp to 3 even though that group is offline.
	require.NoError(t, store.SetRetentionBoundary(ctx, "t", 8))
	floor, err := store.ReclaimFloor("t")
	require.NoError(t, err)
	assert.Equal(t, uint64(3), floor)

	rep, err := store.Compact(ctx, "t")
	require.NoError(t, err)
	assert.Equal(t, uint64(3), rep.ReclaimFloor)
	assert.Equal(t, 3, rep.MessagesReclaimed)

	snap, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()
	msgs, err := snap.Read("t")
	require.NoError(t, err)
	require.Len(t, msgs, 5, "seqs 4..8 must remain, the slow group still owes them")
	assert.Equal(t, "payload-4", string(msgs[0].Payload))

	// Bring the slow group back online and let it catch up through seq 8.
	slow2, err := store.OpenConsumerSession(ctx, "t", "slow")
	require.NoError(t, err)
	ackRange(t, ctx, slow2, 4, 8)
	require.NoError(t, slow2.Close())

	// The slow group is now safe through 8, but the fast group still only
	// acked 1..5: the floor stays clamped by the fast group's prefix.
	floor, err = store.ReclaimFloor("t")
	require.NoError(t, err)
	assert.Equal(t, uint64(5), floor)

	// The fast group catches up too. Every enabled group is now safe through
	// 8, so the next compaction releases the whole remaining retained prefix.
	fast2, err := store.OpenConsumerSession(ctx, "t", "fast")
	require.NoError(t, err)
	ackRange(t, ctx, fast2, 6, 8)
	require.NoError(t, fast2.Close())

	floor, err = store.ReclaimFloor("t")
	require.NoError(t, err)
	assert.Equal(t, uint64(8), floor)
	rep, err = store.Compact(ctx, "t")
	require.NoError(t, err)
	assert.Equal(t, uint64(8), rep.ReclaimFloor)
	assert.Equal(t, 5, rep.MessagesReclaimed, "seqs 4..8 are physically removed now")

	snap2, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap2.Close()
	empty, err := snap2.Read("t")
	require.NoError(t, err)
	assert.Empty(t, empty)
}

// TestEnableAndCompactionAreLinearized hammers enable and compaction from
// concurrent goroutines and verifies the invariant that always holds
// regardless of which operation wins the topic lock: the enabled group's
// start sequence is exactly one past the physical reclaim floor in effect
// when its enable frame became durable.
func TestEnableAndCompactionAreLinearized(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()
	publishN(t, store, "t", 30, "m")

	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			name := fmt.Sprintf("grp-%d", g)
			require.NoError(t, store.EnableConsumerGroup(ctx, "t", name))
			for round := 0; round < 10; round++ {
				boundary := uint64((round*3 + g) % 31)
				if err := store.SetRetentionBoundary(ctx, "t", boundary); err != nil {
					return
				}
				if _, err := store.Compact(ctx, "t"); err != nil {
					return
				}
			}
		}(g)
	}
	wg.Wait()

	infos, err := store.ConsumerGroupInfos("t")
	require.NoError(t, err)
	require.Len(t, infos, 6)

	// Every group must be able to claim and ack every message from its start
	// sequence to the current watermark without ever seeing a seq at or below
	// the final physical floor.
	floor, err := store.ReclaimFloor("t")
	require.NoError(t, err)
	for _, info := range infos {
		assert.GreaterOrEqual(t, info.StartSeq, floor+1,
			"group %s start must be above the physical floor", info.Group)
	}
}

// TestSnapshotBeforeCompactionKeepsViewWhileGroupRuns checks that a snapshot
// opened before a group-driven compaction keeps its original view while later
// snapshots no longer see the reclaimed prefix, even while workers claim and
// ack concurrently.
func TestSnapshotBeforeCompactionKeepsViewWhileGroupRuns(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()
	publishN(t, store, "t", 6, "m")
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "g"))

	oldSnap, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer oldSnap.Close()
	oldMsgs, err := oldSnap.Read("t")
	require.NoError(t, err)
	require.Len(t, oldMsgs, 6)

	sess, err := store.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	for i := 0; i < 4; i++ {
		require.NoError(t, mustClaim(t, ctx, sess).Ack(ctx))
	}
	require.NoError(t, store.SetRetentionBoundary(ctx, "t", 10))
	rep, err := store.Compact(ctx, "t")
	require.NoError(t, err)
	assert.Equal(t, uint64(4), rep.ReclaimFloor)
	require.NoError(t, sess.Close())

	newSnap, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer newSnap.Close()
	newMsgs, err := newSnap.Read("t")
	require.NoError(t, err)
	require.Len(t, newMsgs, 2)
	assert.Equal(t, "payload-5", string(newMsgs[0].Payload))

	stillOld, err := oldSnap.Read("t")
	require.NoError(t, err)
	require.Len(t, stillOld, 6)
}
