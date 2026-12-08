package batchlog_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/pubsub/batchlog"
)

func payloadFor(i int) string {
	return "message-payload-" + strings.Repeat("x", i%5) + "-" + padIndex(i)
}

func padIndex(i int) string {
	// zero-padded so ordering is visually obvious
	const digits = 4
	s := itoa(i)
	for len(s) < digits {
		s = "0" + s
	}
	return s
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	neg := i < 0
	if neg {
		i = -i
	}
	var b [20]byte
	pos := len(b)
	for i > 0 {
		pos--
		b[pos] = byte('0' + i%10)
		i /= 10
	}
	if neg {
		pos--
		b[pos] = '-'
	}
	return string(b[pos:])
}

func TestCompactionPrefixAndOpenSnapshotSurvival(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()

	// One batch with 6 messages to the same topic -> per-topic seqs 1..6 in
	// a single prepare frame, which forces partial-frame splitting during
	// compaction of a boundary that cuts through the batch.
	msgs := make([]*message.Message, 6)
	entries := make([]batchlog.Entry, 6)
	for i := 0; i < 6; i++ {
		p := []byte(payloadFor(i + 1))
		m := message.NewMessage(watermill.NewUUID(), p)
		m.Metadata.Set("idx", padIndex(i+1))
		msgs[i] = m
		entries[i] = batchlog.Entry{Topic: "t", Message: m}
	}
	commit, err := store.PublishBatch(ctx, batchlog.Batch{Entries: entries})
	require.NoError(t, err)
	require.Equal(t, uint64(1), commit.Seq)
	require.Len(t, commit.Parts, 1)
	assert.Equal(t, uint64(1), commit.Parts[0].SeqStart)
	assert.Equal(t, uint64(6), commit.Parts[0].SeqEnd)

	// Snapshot opened before compaction must keep the whole prefix.
	oldSnap, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer oldSnap.Close()
	oldMsgs, err := oldSnap.Read("t")
	require.NoError(t, err)
	require.Len(t, oldMsgs, 6)

	require.NoError(t, store.SetRetentionBoundary(ctx, "t", 3))
	rep, err := store.Compact(ctx, "t")
	require.NoError(t, err)
	assert.Equal(t, uint64(3), rep.Boundary)
	assert.Equal(t, uint64(3), rep.ReclaimFloor)
	assert.GreaterOrEqual(t, rep.MessagesReclaimed, 3)

	// The log file must no longer contain the reclaimed payload bytes.
	logBytes, err := os.ReadFile(filepath.Join(dir, "topics", batchlog.TopicDirName("t"), "log.wal"))
	require.NoError(t, err)
	for i := 1; i <= 3; i++ {
		assert.NotContains(t, string(logBytes), payloadFor(i), "seq %d payload must be compacted away", i)
	}
	for i := 4; i <= 6; i++ {
		assert.Contains(t, string(logBytes), payloadFor(i), "seq %d payload must remain", i)
	}

	// New snapshot sees only the retained suffix, in commit order.
	newSnap, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer newSnap.Close()
	newMsgs, err := newSnap.Read("t")
	require.NoError(t, err)
	require.Len(t, newMsgs, 3)
	for i, m := range newMsgs {
		assert.Equal(t, payloadFor(i+4), string(m.Payload))
		assert.Equal(t, padIndex(i+4), m.Metadata.Get("idx"))
	}

	// Already open snapshot still reads the original six messages.
	stillOld, err := oldSnap.Read("t")
	require.NoError(t, err)
	require.Len(t, stillOld, 6)
	for i, m := range stillOld {
		assert.Equal(t, payloadFor(i+1), string(m.Payload))
	}

	// ReadChannel on the old snapshot also yields all six.
	ch, err := oldSnap.ReadChannel(ctx, "t")
	require.NoError(t, err)
	var streamed []string
	for m := range ch {
		streamed = append(streamed, string(m.Payload))
	}
	assert.Len(t, streamed, 6)
}

func TestCompactionPerTopicBoundariesAreIndependent(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	for _, topic := range []string{"alpha", "beta"} {
		for i := 1; i <= 5; i++ {
			_, err := store.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
				{Topic: topic, Message: message.NewMessage(watermill.NewUUID(), []byte(topic+"-"+padIndex(i)))},
			}})
			require.NoError(t, err)
		}
	}

	require.NoError(t, store.SetRetentionBoundary(ctx, "alpha", 4))
	_, err := store.Compact(ctx, "alpha")
	require.NoError(t, err)

	assert.Equal(t, uint64(4), store.RetentionBoundary("alpha"))
	assert.Equal(t, uint64(0), store.RetentionBoundary("beta"))

	snap, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()

	alpha, err := snap.Read("alpha")
	require.NoError(t, err)
	require.Len(t, alpha, 1)
	assert.Equal(t, "alpha-0005", string(alpha[0].Payload))

	beta, err := snap.Read("beta")
	require.NoError(t, err)
	require.Len(t, beta, 5)
	assert.Equal(t, "beta-0001", string(beta[0].Payload))
	assert.Equal(t, "beta-0005", string(beta[4].Payload))

	// CompactAll compacts beta using its (zero) boundary -> no reclaim, no error.
	reports, err := store.CompactAll(ctx)
	require.NoError(t, err)
	assert.Len(t, reports, 2)
}

func TestCompactionClampsBoundaryToCommitWatermark(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	for i := 1; i <= 3; i++ {
		require.NoError(t, store.Publish("t", message.NewMessage(watermill.NewUUID(), []byte("m"+itoa(i)))))
	}

	// Boundary far beyond the durable watermark: Compact must clamp to the
	// committed watermark instead of reclaiming everything.
	require.NoError(t, store.SetRetentionBoundary(ctx, "t", 999))
	rep, err := store.Compact(ctx, "t")
	require.NoError(t, err)
	assert.Equal(t, uint64(999), rep.Boundary)
	assert.Equal(t, uint64(3), rep.ReclaimFloor)

	snap, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()
	msgs, err := snap.Read("t")
	require.NoError(t, err)
	require.Len(t, msgs, 0, "boundary clamped to watermark 3 reclaims all three committed messages")
}
