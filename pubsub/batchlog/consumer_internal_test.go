package batchlog

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill/message"
)

// TestRecoveryTornGroupAckKeepsProgressAndRedelivery simulates the spec's
// partial-write crash: an acknowledgement frame for seq 3 was only partly
// written when the process exited. On reopen the torn tail is discarded, so
// (1) every earlier successful acknowledgement remains in effect, and (2) the
// unacknowledged message keeps its redelivery rights rather than being lost or
// treated as acked.
func TestRecoveryTornGroupAckKeepsProgressAndRedelivery(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	store, err := Open(ctx, Config{RootDir: dir})
	require.NoError(t, err)

	for i := 1; i <= 4; i++ {
		require.NoError(t, store.Publish("t", message.NewMessage("u", []byte("p"))))
	}
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "g"))
	sess, err := store.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	for i := 0; i < 2; i++ {
		d, err := sess.Claim(ctx)
		require.NoError(t, err)
		require.NoError(t, d.Ack(ctx)) // durable acks for seqs 1 and 2
	}
	require.NoError(t, sess.Close())
	require.NoError(t, store.Close())

	// Append a torn ack frame: a full header claiming a large payload plus a
	// few body bytes, without the rest.
	logPath := filepath.Join(dir, "topics", TopicDirName("t"), "log.wal")
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0o644)
	require.NoError(t, err)
	hdr := make([]byte, frameHeaderSize)
	hdr[0], hdr[1], hdr[2], hdr[3] = frameMagic0, frameMagic1, frameMagic2, frameMagic3
	hdr[4] = frameVersion
	hdr[5] = frameGroupAck
	putU32Internal(hdr[8:12], 4096)
	_, err = f.Write(hdr)
	require.NoError(t, err)
	_, err = f.Write([]byte("torn-ack-body"))
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, f.Close())

	reopened, err := Open(ctx, Config{RootDir: dir})
	require.NoError(t, err)
	defer reopened.Close()

	infos, err := reopened.ConsumerGroupInfos("t")
	require.NoError(t, err)
	require.Len(t, infos, 1)
	// The two complete acks survive; the torn one never applies.
	assert.Equal(t, uint64(2), infos[0].Watermark)
	assert.Empty(t, infos[0].PendingAcks)

	sess2, err := reopened.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	defer sess2.Close()

	// Seq 3 is redelivered (the partial ack must not have consumed it)...
	d3, err := sess2.Claim(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(3), d3.Seq())
	require.NoError(t, d3.Ack(ctx))
	// ...followed by seq 4.
	d4, err := sess2.Claim(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(4), d4.Seq())
	require.NoError(t, d4.Ack(ctx))

	// And the reclaimed boundary must respect group progress: nothing owed by
	// the group can be compacted away.
	require.NoError(t, reopened.SetRetentionBoundary(ctx, "t", 99))
	floor, err := reopened.ReclaimFloor("t")
	require.NoError(t, err)
	assert.Equal(t, uint64(4), floor)
}

// TestGroupFrameRoundTrip checks the binary codec of all three group frame
// payloads and the state-frame compaction representation.
func TestGroupFrameRoundTrip(t *testing.T) {
	// Enable.
	en, err := decodeGroupEnable(encodeGroupEnable("grp", 7))
	require.NoError(t, err)
	assert.Equal(t, "grp", en.Group)
	assert.Equal(t, uint64(7), en.StartSeq)

	// Ack.
	ac, err := decodeGroupAck(encodeGroupAck("grp", 11))
	require.NoError(t, err)
	assert.Equal(t, "grp", ac.Group)
	assert.Equal(t, uint64(11), ac.Seq)

	// State with out-of-order pending acks.
	g := &groupState{
		name:      "grp",
		startSeq:  7,
		watermark: 9,
		pending:   map[uint64]struct{}{11: {}, 13: {}},
	}
	st, err := decodeGroupState(encodeGroupState(g))
	require.NoError(t, err)
	assert.Equal(t, "grp", st.Group)
	assert.Equal(t, uint64(7), st.StartSeq)
	assert.Equal(t, uint64(9), st.Watermark)
	assert.Equal(t, []uint64{11, 13}, st.Pending)

	// Frames themselves survive the generic framer with CRC.
	fr := encodeFrame(frameGroupAck, encodeGroupAck("x", 1))
	frames, validEnd, err := scanFrames(fr)
	require.NoError(t, err)
	require.Len(t, frames, 1)
	assert.Equal(t, int64(len(fr)), validEnd)
	assert.Equal(t, frameGroupAck, frames[0].Type)
}
