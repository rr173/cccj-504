package batchlog_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/pubsub/batchlog"
)

func openStoreAt(t *testing.T, dir string) *batchlog.Store {
	t.Helper()
	store, err := batchlog.Open(context.Background(), batchlog.Config{
		RootDir: dir,
		Logger:  watermill.NopLogger{},
	})
	require.NoError(t, err)
	return store
}

// TestRecoveryReopenPreservesCommittedBatches verifies that acknowledged
// multi-topic batches survive Close + Open with UUID/metadata/payload intact
// and that sequence numbering continues.
func TestRecoveryReopenPreservesCommittedBatches(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	store := openStoreAt(t, dir)
	for i := 0; i < 5; i++ {
		out := message.NewMessage(fmt.Sprintf("out-uuid-%d", i), []byte(fmt.Sprintf("out-payload-%d", i)))
		out.Metadata.Set("order", fmt.Sprintf("PO-%d", i))
		in := message.NewMessage(fmt.Sprintf("in-uuid-%d", i), []byte(fmt.Sprintf("in-payload-%d", i)))
		in.Metadata.Set("order", fmt.Sprintf("PO-%d", i))
		commit, err := store.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
			{Topic: "outbound", Message: out},
			{Topic: "inbound", Message: in},
		}})
		require.NoError(t, err)
		assert.Equal(t, uint64(i+1), commit.Seq)
	}
	require.NoError(t, store.Close())

	reopened := openStoreAt(t, dir)
	defer reopened.Close()
	assert.Equal(t, uint64(5), reopened.CommitPoint())

	snap, err := reopened.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()

	outMsgs, err := snap.Read("outbound")
	require.NoError(t, err)
	require.Len(t, outMsgs, 5)
	inMsgs, err := snap.Read("inbound")
	require.NoError(t, err)
	require.Len(t, inMsgs, 5)

	for i := 0; i < 5; i++ {
		assert.Equal(t, fmt.Sprintf("out-uuid-%d", i), outMsgs[i].UUID)
		assert.Equal(t, fmt.Sprintf("out-payload-%d", i), string(outMsgs[i].Payload))
		assert.Equal(t, fmt.Sprintf("PO-%d", i), outMsgs[i].Metadata.Get("order"))
		assert.Equal(t, fmt.Sprintf("in-uuid-%d", i), inMsgs[i].UUID)
		assert.Equal(t, fmt.Sprintf("in-payload-%d", i), string(inMsgs[i].Payload))
	}

	// Numbering continues after recovery.
	_, err = reopened.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
		{Topic: "outbound", Message: message.NewMessage("after-restart", []byte("ok"))},
	}})
	require.NoError(t, err)
	snap2, err := reopened.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap2.Close()
	out2, err := snap2.Read("outbound")
	require.NoError(t, err)
	require.Len(t, out2, 6)
	assert.Equal(t, "after-restart", out2[5].UUID)
}

// TestRecoveryPartialCommitTail verifies that a torn final commit WAL record
// is discarded while all acknowledged batches remain readable.
func TestRecoveryPartialCommitTail(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	store := openStoreAt(t, dir)
	for i := 0; i < 3; i++ {
		_, err := store.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
			{Topic: "t", Message: message.NewMessage(fmt.Sprintf("u%d", i), []byte(fmt.Sprintf("m%d", i)))},
		}})
		require.NoError(t, err)
	}
	require.NoError(t, store.Close())

	// Append a partial commit frame claiming a large payload.
	commitPath := filepath.Join(dir, "commit.wal")
	f, err := os.OpenFile(commitPath, os.O_WRONLY|os.O_APPEND, 0o644)
	require.NoError(t, err)
	hdr := make([]byte, 16)
	hdr[0], hdr[1], hdr[2], hdr[3] = 'W', 'B', 'L', '1'
	hdr[4] = 1 // version
	hdr[5] = 2 // frameCommit
	putU32(hdr[8:12], 4096)
	_, err = f.Write(hdr[:10])
	require.NoError(t, err)
	_, err = f.Write([]byte("torn-commit-body"))
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, f.Close())

	reopened := openStoreAt(t, dir)
	defer reopened.Close()
	assert.Equal(t, uint64(3), reopened.CommitPoint())

	snap, err := reopened.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()
	msgs, err := snap.Read("t")
	require.NoError(t, err)
	require.Len(t, msgs, 3)
	for i := 0; i < 3; i++ {
		assert.Equal(t, fmt.Sprintf("m%d", i), string(msgs[i].Payload))
	}

	// The torn tail was rewritten away: a new commit gets seq 4.
	c, err := reopened.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
		{Topic: "t", Message: message.NewMessage("u3", []byte("m3"))},
	}})
	require.NoError(t, err)
	assert.Equal(t, uint64(4), c.Seq)
}

func putU32(b []byte, v uint32) {
	b[0] = byte(v)
	b[1] = byte(v >> 8)
	b[2] = byte(v >> 16)
	b[3] = byte(v >> 24)
}

// TestCrashSubprocessTornTopicFrame runs the test binary itself as a helper
// process that publishes acknowledged batches and then exits hard after
// appending a torn frame to a topic log (simulating a crash while the last
// batch's data was only partially written). The parent reopens the store and
// checks recovery.
func TestCrashSubprocessTornTopicFrame(t *testing.T) {
	if os.Getenv("BATCHLOG_CRASH_HELPER") == "1" {
		runCrashHelper(t)
		return
	}

	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashSubprocessTornTopicFrame$")
	cmd.Env = append(os.Environ(),
		"BATCHLOG_CRASH_HELPER=1",
		"BATCHLOG_CRASH_DIR="+dir,
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("crash helper expected to exit non-zero, output: %s", out)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store := openStoreAt(t, dir)
	defer store.Close()

	snap, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()

	outMsgs, err := snap.Read("outbound")
	require.NoError(t, err)
	require.Len(t, outMsgs, 5, "acknowledged outbound batches must survive the crash")
	inMsgs, err := snap.Read("inbound")
	require.NoError(t, err)
	require.Len(t, inMsgs, 5)

	for i := 0; i < 5; i++ {
		assert.Equal(t, fmt.Sprintf("out-%d", i), string(outMsgs[i].Payload))
		assert.Equal(t, fmt.Sprintf("in-%d", i), string(inMsgs[i].Payload))
	}
}

func runCrashHelper(t *testing.T) {
	dir := os.Getenv("BATCHLOG_CRASH_DIR")
	ctx := context.Background()
	store, err := batchlog.Open(ctx, batchlog.Config{RootDir: dir, Logger: watermill.NopLogger{}})
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper open:", err)
		os.Exit(3)
	}
	for i := 0; i < 5; i++ {
		_, err := store.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
			{Topic: "outbound", Message: message.NewMessage(fmt.Sprintf("out-uuid-%d", i), []byte(fmt.Sprintf("out-%d", i)))},
			{Topic: "inbound", Message: message.NewMessage(fmt.Sprintf("in-uuid-%d", i), []byte(fmt.Sprintf("in-%d", i)))},
		}})
		if err != nil {
			fmt.Fprintln(os.Stderr, "helper publish:", err)
			os.Exit(4)
		}
	}

	// Simulate a crash mid-write of a further outbound record: append a frame
	// header declaring a large payload plus a few body bytes, then exit hard
	// without closing the store.
	logPath := filepath.Join(dir, "topics", batchlog.TopicDirName("outbound"), "log.wal")
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper open log:", err)
		os.Exit(5)
	}
	hdr := make([]byte, 16)
	hdr[0], hdr[1], hdr[2], hdr[3] = 'W', 'B', 'L', '1'
	hdr[4] = 1
	hdr[5] = 1 // framePrepare
	putU32(hdr[8:12], 8192)
	if _, err := f.Write(hdr[:16]); err != nil {
		fmt.Fprintln(os.Stderr, "helper write hdr:", err)
		os.Exit(6)
	}
	if _, err := f.Write([]byte("partial-batch-body")); err != nil {
		fmt.Fprintln(os.Stderr, "helper write body:", err)
		os.Exit(7)
	}
	_ = f.Sync()
	_ = f.Close()
	os.Exit(2)
}

// TestRecoveryRetentionBoundarySurvivesRestart verifies that a compacted
// retention prefix stays hidden after reopening and that the boundary itself
// is durable.
func TestRecoveryRetentionBoundarySurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	store := openStoreAt(t, dir)
	for i := 1; i <= 10; i++ {
		require.NoError(t, store.Publish("t", message.NewMessage(fmt.Sprintf("u%d", i), []byte(fmt.Sprintf("ret-msg-%02d", i)))))
	}
	require.NoError(t, store.SetRetentionBoundary(ctx, "t", 6))
	rep, err := store.Compact(ctx, "t")
	require.NoError(t, err)
	assert.Equal(t, 6, int(rep.MessagesReclaimed))
	require.NoError(t, store.Close())

	reopened := openStoreAt(t, dir)
	defer reopened.Close()
	assert.Equal(t, uint64(6), reopened.RetentionBoundary("t"))

	snap, err := reopened.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()
	msgs, err := snap.Read("t")
	require.NoError(t, err)
	require.Len(t, msgs, 4)
	for i, m := range msgs {
		assert.Equal(t, fmt.Sprintf("ret-msg-%02d", 7+i), string(m.Payload))
	}
}
