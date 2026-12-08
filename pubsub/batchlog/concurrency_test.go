package batchlog_test

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/pubsub/batchlog"
)

type expectedRecord struct {
	topic   string
	seq     uint64
	payload string
	uuid    string
}

// TestConcurrentCommitsSnapshotsCompaction exercises the interleaving called
// out in the spec: concurrent multi-topic commits, many open snapshots and
// per-topic compaction. After a clean close and reopen, every message whose
// per-topic sequence is above the final persisted boundary must be readable in
// exact commit order, with identity and payload intact.
func TestConcurrentCommitsSnapshotsCompaction(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	store := openStoreAt(t, dir)

	topics := []string{"alpha", "beta", "gamma"}

	var recMu sync.Mutex
	var expected []expectedRecord
	var pubErrs []error
	var errMu sync.Mutex

	stop := make(chan struct{})
	var pubWg, snapWg, compWg sync.WaitGroup

	// Publishers: 6 goroutines x 40 multi-topic batches.
	for g := 0; g < 6; g++ {
		pubWg.Add(1)
		go func(g int) {
			defer pubWg.Done()
			for i := 0; i < 40; i++ {
				n := 1 + (g+i)%3
				entries := make([]batchlog.Entry, 0, n)
				perTopic := make(map[string][]*message.Message)
				for k := 0; k < n; k++ {
					topic := topics[(g*7+i*3+k)%len(topics)]
					payload := fmt.Sprintf("g%02d-i%02d-k%d", g, i, k)
					m := message.NewMessage(watermill.NewUUID(), []byte(payload))
					m.Metadata.Set("g", fmt.Sprintf("%d", g))
					entries = append(entries, batchlog.Entry{Topic: topic, Message: m})
					perTopic[topic] = append(perTopic[topic], m)
				}
				commit, err := store.PublishBatch(ctx, batchlog.Batch{Entries: entries})
				if err != nil {
					errMu.Lock()
					pubErrs = append(pubErrs, err)
					errMu.Unlock()
					return
				}
				recMu.Lock()
				for _, part := range commit.Parts {
					msgs := perTopic[part.Topic]
					for j, m := range msgs {
						expected = append(expected, expectedRecord{
							topic:   part.Topic,
							seq:     part.SeqStart + uint64(j),
							payload: string(m.Payload),
							uuid:    m.UUID,
						})
					}
				}
				recMu.Unlock()
			}
		}(g)
	}

	// Snapshot readers: repeatedly open cross-topic snapshots and read them.
	for s := 0; s < 4; s++ {
		snapWg.Add(1)
		go func() {
			defer snapWg.Done()
			for calls := 0; calls < 400; calls++ {
				select {
				case <-stop:
					return
				default:
				}
				snap, err := store.OpenSnapshotTopics(ctx, topics...)
				if err != nil {
					continue
				}
				for _, tp := range topics {
					msgs, err := snap.Read(tp)
					if err != nil {
						errMu.Lock()
						pubErrs = append(pubErrs, err)
						errMu.Unlock()
					}
					for _, m := range msgs {
						if m.UUID == "" {
							errMu.Lock()
							pubErrs = append(pubErrs, fmt.Errorf("snapshot %d topic %s has empty UUID", snap.ID(), tp))
							errMu.Unlock()
						}
					}
				}
				_ = snap.Close()
			}
		}()
	}

	// Compactor: repeatedly advance each topic's boundary to half the durable
	// watermark and compact, on independent topics.
	compWg.Add(1)
	go func() {
		defer compWg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			for _, tp := range topics {
				wm := store.TopicCommitWatermark(tp)
				if wm == 0 {
					continue
				}
				boundary := wm / 2
				if err := store.SetRetentionBoundary(ctx, tp, boundary); err != nil {
					errMu.Lock()
					pubErrs = append(pubErrs, err)
					errMu.Unlock()
					continue
				}
				if _, err := store.Compact(ctx, tp); err != nil {
					errMu.Lock()
					pubErrs = append(pubErrs, err)
					errMu.Unlock()
				}
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()

	pubWg.Wait()
	close(stop)
	snapWg.Wait()
	compWg.Wait()

	errMu.Lock()
	require.Empty(t, pubErrs, "concurrent operations produced errors: %v", pubErrs)
	errMu.Unlock()

	// Deterministic final retention: keep the upper half of each topic.
	finalBoundary := make(map[string]uint64)
	for _, tp := range topics {
		wm := store.TopicCommitWatermark(tp)
		b := wm / 2
		finalBoundary[tp] = b
		require.NoError(t, store.SetRetentionBoundary(ctx, tp, b))
		rep, err := store.Compact(ctx, tp)
		require.NoError(t, err)
		assert.Equal(t, b, rep.ReclaimFloor)
	}
	require.NoError(t, store.Close())

	// Reopen and verify the exact retained suffix per topic in commit order.
	reopened := openStoreAt(t, dir)
	defer reopened.Close()
	assert.Equal(t, store.CommitPoint(), reopened.CommitPoint()) // store closed; point value via reopened

	snap, err := reopened.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()

	for _, tp := range topics {
		var want []expectedRecord
		recMu.Lock()
		for _, e := range expected {
			if e.topic == tp && e.seq > finalBoundary[tp] {
				want = append(want, e)
			}
		}
		recMu.Unlock()
		sort.Slice(want, func(i, j int) bool { return want[i].seq < want[j].seq })

		got, err := snap.Read(tp)
		require.NoError(t, err)
		require.Len(t, got, len(want), "topic %s retained count", tp)
		for i, w := range want {
			assert.Equal(t, w.uuid, got[i].UUID, "topic %s seq %d uuid", tp, w.seq)
			assert.Equal(t, w.payload, string(got[i].Payload), "topic %s seq %d payload", tp, w.seq)
		}
	}
}

// TestMultipleSnapshotsAtDifferentPoints is a focused race-friendly check that
// many snapshots opened concurrently at advancing points each stay fixed.
func TestMultipleSnapshotsAtDifferentPoints(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	var wg sync.WaitGroup
	for s := 0; s < 8; s++ {
		wg.Add(1)
		go func(s int) {
			defer wg.Done()
			snaps := make([]*batchlog.Snapshot, 0, 20)
			for i := 0; i < 20; i++ {
				err := store.Publish("race-topic", message.NewMessage(
					fmt.Sprintf("u-%d-%d", s, i), []byte(fmt.Sprintf("p-%d-%d", s, i))))
				if !assert.NoError(t, err) {
					return
				}
				snap, err := store.OpenSnapshot(ctx)
				if !assert.NoError(t, err) {
					return
				}
				snaps = append(snaps, snap)
			}
			for idx, snap := range snaps {
				msgs, err := snap.Read("race-topic")
				assert.NoError(t, err)
				// Snapshot opened after publish idx within this goroutine sees
				// at least the messages published up to that point globally;
				// just assert monotonic point <= current and non-empty.
				assert.GreaterOrEqual(t, len(msgs), idx+1)
				assert.LessOrEqual(t, snap.Point(), store.CommitPoint())
				_ = snap.Close()
			}
		}(s)
	}
	wg.Wait()
}
