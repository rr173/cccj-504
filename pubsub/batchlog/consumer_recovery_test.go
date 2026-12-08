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

// TestCrashSubprocessTornGroupAck runs the test binary as a helper process
// that publishes, enables a group and acknowledges some messages, then exits
// hard after appending a torn ack frame. The parent reopens and verifies the
// durable acks survive while the torn one leaves the message redeliverable.
func TestCrashSubprocessTornGroupAck(t *testing.T) {
	if os.Getenv("BATCHLOG_GROUP_CRASH_HELPER") == "1" {
		runGroupCrashHelper(t)
		return
	}

	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashSubprocessTornGroupAck$")
	cmd.Env = append(os.Environ(),
		"BATCHLOG_GROUP_CRASH_HELPER=1",
		"BATCHLOG_GROUP_CRASH_DIR="+dir,
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("crash helper expected to exit non-zero, output: %s", out)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store := openStoreAt(t, dir)
	defer store.Close()

	infos, err := store.ConsumerGroupInfos("t")
	require.NoError(t, err)
	require.Len(t, infos, 1)
	assert.Equal(t, "g", infos[0].Group)
	// Acks for 1 and 2 were durable; the torn ack for 3 never applied.
	assert.Equal(t, uint64(2), infos[0].Watermark)

	// All five messages must still be readable: nothing the group owed could
	// have been reclaimed.
	snap, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()
	msgs, err := snap.Read("t")
	require.NoError(t, err)
	require.Len(t, msgs, 5)

	sess, err := store.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	defer sess.Close()

	// Redelivery resumes at seq 3.
	for i := uint64(3); i <= 5; i++ {
		claimCtx, c := context.WithTimeout(ctx, 5*time.Second)
		d, err := sess.Claim(claimCtx)
		c()
		require.NoError(t, err)
		assert.Equal(t, i, d.Seq())
		require.NoError(t, d.Ack(ctx))
	}
}

func runGroupCrashHelper(t *testing.T) {
	dir := os.Getenv("BATCHLOG_GROUP_CRASH_DIR")
	ctx := context.Background()
	store, err := batchlog.Open(ctx, batchlog.Config{RootDir: dir, Logger: watermill.NopLogger{}})
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper open:", err)
		os.Exit(3)
	}
	for i := 1; i <= 5; i++ {
		if err := store.Publish("t", message.NewMessage(fmt.Sprintf("u%d", i), []byte(fmt.Sprintf("m%d", i)))); err != nil {
			fmt.Fprintln(os.Stderr, "helper publish:", err)
			os.Exit(4)
		}
	}
	if err := store.EnableConsumerGroup(ctx, "t", "g"); err != nil {
		fmt.Fprintln(os.Stderr, "helper enable:", err)
		os.Exit(5)
	}
	sess, err := store.OpenConsumerSession(ctx, "t", "g")
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper session:", err)
		os.Exit(6)
	}
	for i := 0; i < 2; i++ {
		d, err := sess.Claim(ctx)
		if err != nil {
			fmt.Fprintln(os.Stderr, "helper claim:", err)
			os.Exit(7)
		}
		if err := d.Ack(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "helper ack:", err)
			os.Exit(8)
		}
	}

	// Simulate a crash while the ack for seq 3 is only partially written:
	// append a complete header declaring a large payload and a few body bytes.
	logPath := filepath.Join(dir, "topics", batchlog.TopicDirName("t"), "log.wal")
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper open log:", err)
		os.Exit(9)
	}
	hdr := make([]byte, 16)
	hdr[0], hdr[1], hdr[2], hdr[3] = 'W', 'B', 'L', '1'
	hdr[4] = 1
	hdr[5] = 5 // frameGroupAck
	putU32(hdr[8:12], 8192)
	if _, err := f.Write(hdr); err != nil {
		fmt.Fprintln(os.Stderr, "helper write hdr:", err)
		os.Exit(10)
	}
	if _, err := f.Write([]byte("partial-ack-body")); err != nil {
		fmt.Fprintln(os.Stderr, "helper write body:", err)
		os.Exit(11)
	}
	_ = f.Sync()
	_ = f.Close()
	os.Exit(2)
}

// TestGroupOwedMessagesCannotBeReclaimedAcrossRestart verifies the
// cross-restart retention guarantee: a group that has only acknowledged part
// of a topic keeps its unacknowledged messages physically present even if the
// operator boundary would allow dropping them, and compaction after reopen
// still cannot remove them.
func TestGroupOwedMessagesCannotBeReclaimedAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	store := openStoreAt(t, dir)
	publishN(t, store, "t", 6, "m")
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "g"))
	sess, err := store.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	ackRange(t, ctx, sess, 1, 2)
	require.NoError(t, sess.Close())

	// Generous boundary, but the group only safe through 2.
	require.NoError(t, store.SetRetentionBoundary(ctx, "t", 6))
	rep, err := store.Compact(ctx, "t")
	require.NoError(t, err)
	assert.Equal(t, uint64(2), rep.ReclaimFloor)
	require.NoError(t, store.Close())

	reopened := openStoreAt(t, dir)
	defer reopened.Close()

	// Compaction again after reopen must still respect the durable group
	// watermark.
	rep2, err := reopened.Compact(ctx, "t")
	require.NoError(t, err)
	assert.Equal(t, uint64(2), rep2.ReclaimFloor)

	snap, err := reopened.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()
	msgs, err := snap.Read("t")
	require.NoError(t, err)
	require.Len(t, msgs, 4, "seqs 3..6 remain because the group still owes them")
	assert.Equal(t, "payload-3", string(msgs[0].Payload))

	sess2, err := reopened.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	defer sess2.Close()
	ackRange(t, ctx, sess2, 3, 6)

	// Once the group catches up, the space becomes reclaimable.
	floor, err := reopened.ReclaimFloor("t")
	require.NoError(t, err)
	assert.Equal(t, uint64(6), floor)
	rep3, err := reopened.Compact(ctx, "t")
	require.NoError(t, err)
	assert.Equal(t, uint64(6), rep3.ReclaimFloor)
	assert.Equal(t, 4, rep3.MessagesReclaimed)
}
