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

func TestScanFramesHandlesPartialTail(t *testing.T) {
	good := encodeFrame(framePrepare, encodePrepared("b1", []*message.Message{
		message.NewMessage("u1", []byte("hello")),
	}))
	second := encodeFrame(frameCommit, encodeCommit(commitRecord{Seq: 1, BatchID: "b1"}))

	// Clean concatenation.
	frames, validEnd, err := scanFrames(append(append([]byte{}, good...), second...))
	require.NoError(t, err)
	require.Len(t, frames, 2)
	assert.Equal(t, int64(len(good)+len(second)), validEnd)

	// Partial header (4 bytes only).
	_, validEnd, err = scanFrames(good[:4])
	require.Error(t, err)
	assert.Equal(t, int64(0), validEnd)

	// Complete header claiming more payload than available.
	torn := make([]byte, frameHeaderSize+5)
	copy(torn, good[:frameHeaderSize])
	// Rewrite payload length to a huge value.
	putU32Internal(torn[8:12], 1<<20)
	frames, validEnd, err = scanFrames(torn)
	require.Error(t, err)
	assert.Empty(t, frames)
	assert.Equal(t, int64(0), validEnd)

	// Good frame followed by a torn frame: the good frame is returned and the
	// valid end points at the torn frame's start.
	tail := append(append([]byte{}, good...), torn...)
	frames, validEnd, err = scanFrames(tail)
	require.Error(t, err)
	require.Len(t, frames, 1)
	assert.Equal(t, int64(len(good)), validEnd)
}

func putU32Internal(b []byte, v uint32) {
	b[0] = byte(v)
	b[1] = byte(v >> 8)
	b[2] = byte(v >> 16)
	b[3] = byte(v >> 24)
}

// TestRecoveryDropsCommittedAndOrphanFrames simulates a reopen where the topic
// log contains two committed prepare frames, one complete prepare frame for a
// batch that has no commit record (crashed before commit), and a torn tail.
// Only the committed messages must be visible.
func TestRecoveryDropsOrphanPrepareAndTornTail(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	store, err := Open(ctx, Config{RootDir: dir})
	require.NoError(t, err)

	_, err = store.PublishBatch(ctx, Batch{Entries: []Entry{
		{Topic: "t", Message: message.NewMessage("c1", []byte("committed-1"))},
	}})
	require.NoError(t, err)
	_, err = store.PublishBatch(ctx, Batch{Entries: []Entry{
		{Topic: "t", Message: message.NewMessage("c2", []byte("committed-2"))},
	}})
	require.NoError(t, err)
	require.NoError(t, store.Close())

	logPath := filepath.Join(dir, "topics", TopicDirName("t"), "log.wal")
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0o644)
	require.NoError(t, err)

	// Complete but uncommitted prepare frame (a batch that died in phase 1).
	orphan := encodeFrame(framePrepare, encodePrepared("orphan-batch", []*message.Message{
		message.NewMessage("orphan-uuid", []byte("orphan-payload")),
	}))
	_, err = f.Write(orphan)
	require.NoError(t, err)

	// Torn trailing frame.
	torn := encodeFrame(framePrepare, encodePrepared("torn-batch", []*message.Message{
		message.NewMessage("torn-uuid", []byte("x")),
	}))
	_, err = f.Write(torn[:len(torn)-7])
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, f.Close())

	reopened, err := Open(ctx, Config{RootDir: dir})
	require.NoError(t, err)
	defer reopened.Close()

	snap, err := reopened.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()
	msgs, err := snap.Read("t")
	require.NoError(t, err)
	require.Len(t, msgs, 2)
	assert.Equal(t, "c1", msgs[0].UUID)
	assert.Equal(t, "committed-1", string(msgs[0].Payload))
	assert.Equal(t, "c2", msgs[1].UUID)
	assert.Equal(t, "committed-2", string(msgs[1].Payload))

	// The rewritten log must no longer contain the orphan/torn payload bytes.
	data, err := os.ReadFile(logPath)
	require.NoError(t, err)
	assert.NotContains(t, string(data), "orphan-payload")
	assert.NotContains(t, string(data), "orphan-uuid")
}
