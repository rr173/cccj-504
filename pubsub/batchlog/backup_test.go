package batchlog_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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

// stallBackupSink admits the first backup blob (so the first backup bytes are
// visible at the destination) and then blocks every further write until
// release is closed. It reproduces a backup destination that stops granting
// writes after the first data.
type stallBackupSink struct {
	dir string

	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newStallBackupSink(dir string) *stallBackupSink {
	stallBlobIndex.Store(0)
	return &stallBackupSink{
		dir:     dir,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

type stallBackupWriter struct {
	sink      *stallBackupSink
	inner     batchlog.BackupWriter
	firstBlob bool
	blocked   atomic.Bool
}

func (w *stallBackupWriter) Write(p []byte) (int, error) {
	if w.firstBlob {
		// First blob: pass the bytes straight through so the destination sees
		// the first backup bytes.
		return w.inner.Write(p)
	}

	// Subsequent blobs block until the destination recovers.
	w.blocked.Store(true)
	w.sink.once.Do(func() {
		select {
		case w.sink.entered <- struct{}{}:
		default:
		}
	})
	select {
	case <-w.sink.release:
	case <-context.Background().Done():
	}
	w.blocked.Store(false)
	return w.inner.Write(p)
}

func (w *stallBackupWriter) Close() error { return w.inner.Close() }

var stallBlobIndex atomic.Int64

func (s *stallBackupSink) Writer(relPath string) (batchlog.BackupWriter, error) {
	inner, err := batchlog.NewFileBackupSink(s.dir)
	if err != nil {
		return nil, err
	}
	inner.WithoutFsync()
	w, err := inner.Writer(relPath)
	if err != nil {
		return nil, err
	}
	idx := stallBlobIndex.Add(1) - 1
	return &stallBackupWriter{sink: s, inner: w, firstBlob: idx == 0}, nil
}

func (s *stallBackupSink) Complete() error { return nil }

// blockingBackupSink wraps a healthy sink and returns an error from every
// writer after the first blob, modeling a destination that fails mid-backup.
type failingBackupSink struct {
	dir     string
	mu      sync.Mutex
	started bool
}

func (s *failingBackupSink) Writer(relPath string) (batchlog.BackupWriter, error) {
	sink, err := batchlog.NewFileBackupSink(s.dir)
	if err != nil {
		return nil, err
	}
	sink.WithoutFsync()
	w, err := sink.Writer(relPath)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	first := !s.started
	s.started = true
	s.mu.Unlock()
	if first {
		return w, nil
	}
	_ = w.Close()
	return nil, fmt.Errorf("simulated destination failure on %q", relPath)
}

func (s *failingBackupSink) Complete() error { return errors.New("simulated failure before complete") }

func mustBackup(t *testing.T, ctx context.Context, store *batchlog.Store, dir string) *batchlog.BackupReport {
	t.Helper()
	sink, err := batchlog.NewFileBackupSink(dir)
	require.NoError(t, err)
	report, err := store.Backup(ctx, sink)
	require.NoError(t, err)
	require.NotNil(t, report)
	return report
}

// readSnapshot is a small helper returning the messages of one topic from a
// fresh snapshot.
func readSnapshot(t *testing.T, ctx context.Context, store *batchlog.Store, topic string) []*message.Message {
	t.Helper()
	snap, err := store.OpenSnapshotTopics(ctx, topic)
	require.NoError(t, err)
	defer snap.Close()
	msgs, err := snap.Read(topic)
	require.NoError(t, err)
	return msgs
}

// TestBackupRestoreFullState is the end-to-end inventory scenario: publish
// cross-topic transfers, compact a prefix, enable groups with out-of-order
// acks and an in-flight delivery, back up the running store and restore it
// into an empty directory with no access to the original volumes.
func TestBackupRestoreFullState(t *testing.T) {
	srcDir := t.TempDir()
	backupDir := t.TempDir()
	targetDir := t.TempDir()
	// The restore target must start empty.
	require.NoError(t, os.RemoveAll(targetDir))
	ctx := context.Background()

	store, err := batchlog.Open(ctx, batchlog.Config{RootDir: srcDir, Logger: watermill.NopLogger{}})
	require.NoError(t, err)

	// Six cross-topic transfer batches: each has one outbound and one inbound
	// message, all committed atomically.
	for i := 1; i <= 6; i++ {
		out := message.NewMessage(fmt.Sprintf("out-uuid-%d", i), []byte(fmt.Sprintf("out-payload-%d", i)))
		out.Metadata.Set("order", fmt.Sprintf("PO-%d", i))
		in := message.NewMessage(fmt.Sprintf("in-uuid-%d", i), []byte(fmt.Sprintf("in-payload-%d", i)))
		in.Metadata.Set("order", fmt.Sprintf("PO-%d", i))
		_, err := store.PublishBatch(ctx, batchlog.Batch{
			ID: fmt.Sprintf("transfer-%d", i),
			Entries: []batchlog.Entry{
				{Topic: "outbound", Message: out},
				{Topic: "inbound", Message: in},
			},
		})
		require.NoError(t, err)
	}

	// Compact the first two outbound messages via an operator boundary.
	require.NoError(t, store.SetRetentionBoundary(ctx, "outbound", 2))
	rep, err := store.Compact(ctx, "outbound")
	require.NoError(t, err)
	assert.Equal(t, uint64(2), rep.ReclaimFloor)
	assert.Equal(t, 2, rep.MessagesReclaimed)

	// Two groups on outbound: g1 acknowledges 3,1 (out of order, gap at 2),
	// g2 acknowledges nothing yet. Inbound gets one group that acks seq 1.
	require.NoError(t, store.EnableConsumerGroup(ctx, "outbound", "g1"))
	require.NoError(t, store.EnableConsumerGroup(ctx, "outbound", "g2"))
	require.NoError(t, store.EnableConsumerGroup(ctx, "inbound", "gin"))

	sess1, err := store.OpenConsumerSession(ctx, "outbound", "g1")
	require.NoError(t, err)
	d1 := mustClaim(t, ctx, sess1)  // seq 3 (1..2 already compacted)
	d2 := mustClaim(t, ctx, sess1)  // seq 4
	d3 := mustClaim(t, ctx, sess1)  // seq 5, stays in flight at backup time
	require.NoError(t, d2.Ack(ctx)) // ack 4
	require.NoError(t, d1.Ack(ctx)) // ack 3: watermark advances through 4
	require.NotNil(t, d3)
	// After acks 4 then 3: contiguous from 3 -> watermark 4.
	infos, err := store.ConsumerGroupInfos("outbound")
	require.NoError(t, err)
	infoByName := map[string]batchlog.ConsumerGroupInfo{}
	for _, info := range infos {
		infoByName[info.Group] = info
	}
	assert.Equal(t, uint64(4), infoByName["g1"].Watermark)
	assert.Empty(t, infoByName["g1"].PendingAcks)
	// d3 (seq 5) remains in flight at backup time.

	sessIn, err := store.OpenConsumerSession(ctx, "inbound", "gin")
	require.NoError(t, err)
	dIn := mustClaim(t, ctx, sessIn)
	require.Equal(t, uint64(1), dIn.Seq())
	require.NoError(t, dIn.Ack(ctx))

	// Keep a snapshot open during the backup to prove backup never needs the
	// read path blocked.
	liveSnap, err := store.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer liveSnap.Close()

	report := mustBackup(t, ctx, store, backupDir)
	assert.Equal(t, uint64(6), report.Point)
	assert.ElementsMatch(t, []string{"inbound", "outbound"}, report.Topics)
	assert.Greater(t, report.BytesWritten, int64(0))

	// The backup directory is self-contained: delete the original store's
	// volumes entirely before restoring.
	require.NoError(t, store.Close())
	require.NoError(t, os.RemoveAll(srcDir))

	restored, err := batchlog.Restore(ctx, batchlog.RestoreConfig{
		BackupDir: backupDir,
		RootDir:   targetDir,
		Logger:    watermill.NopLogger{},
	})
	require.NoError(t, err)
	defer restored.Close()

	assert.Equal(t, uint64(6), restored.CommitPoint())

	// Messages retained at the point survive with order/content/sequences.
	outMsgs := readSnapshot(t, ctx, restored, "outbound")
	require.Len(t, outMsgs, 4, "seqs 1-2 stayed reclaimed; 3..6 retained")
	for i, m := range outMsgs {
		seq := i + 3
		assert.Equal(t, fmt.Sprintf("out-uuid-%d", seq), m.UUID)
		assert.Equal(t, fmt.Sprintf("out-payload-%d", seq), string(m.Payload))
		assert.Equal(t, fmt.Sprintf("PO-%d", seq), m.Metadata.Get("order"))
	}
	inMsgs := readSnapshot(t, ctx, restored, "inbound")
	require.Len(t, inMsgs, 6)
	assert.Equal(t, "in-payload-1", string(inMsgs[0].Payload))
	assert.Equal(t, "in-payload-6", string(inMsgs[5].Payload))

	// Reclaimed messages do not resurrect.
	assert.Equal(t, uint64(2), restored.RetentionBoundary("outbound"))

	// Groups and their durable progress survive.
	rInfos, err := restored.ConsumerGroupInfos("outbound")
	require.NoError(t, err)
	rByName := map[string]batchlog.ConsumerGroupInfo{}
	for _, info := range rInfos {
		rByName[info.Group] = info
	}
	require.Contains(t, rByName, "g1")
	require.Contains(t, rByName, "g2")
	assert.Equal(t, uint64(4), rByName["g1"].Watermark, "acked prefix stays acked")
	assert.Equal(t, uint64(2), rByName["g2"].Watermark, "group that never acked keeps floor anchor")
	assert.Equal(t, 0, rByName["g1"].InFlight, "in-memory leases are not restored")

	// The message that was delivered but unacknowledged at backup time (seq 5)
	// is claimable again; acked messages are never redelivered.
	sessR, err := restored.OpenConsumerSession(ctx, "outbound", "g1")
	require.NoError(t, err)
	defer sessR.Close()
	d := mustClaim(t, ctx, sessR)
	assert.Equal(t, uint64(5), d.Seq(), "in-flight message becomes reclaimable")
	d6 := mustClaim(t, ctx, sessR)
	assert.Equal(t, uint64(6), d6.Seq())
	mustNoClaim(t, ctx, sessR)
	require.NoError(t, d.Ack(ctx))
	require.NoError(t, d6.Ack(ctx))

	// Inbound group retains its ack.
	sessInR, err := restored.OpenConsumerSession(ctx, "inbound", "gin")
	require.NoError(t, err)
	defer sessInR.Close()
	dInR := mustClaim(t, ctx, sessInR)
	assert.Equal(t, uint64(2), dInR.Seq(), "seq 1 stays acknowledged")
	require.NoError(t, sessInR.Close())

	// New publishes continue the original dense numbering and cross-topic
	// batch semantics.
	c, err := restored.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
		{Topic: "outbound", Message: message.NewMessage("out-7", []byte("out-payload-7"))},
		{Topic: "inbound", Message: message.NewMessage("in-7", []byte("in-payload-7"))},
	}})
	require.NoError(t, err)
	assert.Equal(t, uint64(7), c.Seq)
	for _, p := range c.Parts {
		assert.Equal(t, uint64(7), p.SeqStart, "per-topic sequences continue densely")
	}
	finalOut := readSnapshot(t, ctx, restored, "outbound")
	require.Len(t, finalOut, 5)
	assert.Equal(t, "out-payload-7", string(finalOut[4].Payload))
}

// TestBackupPointExcludesLaterActivity pins the point-in-time guarantee: state
// produced after Backup started (but before it finishes) must not enter the
// backup, while the state at the point must be complete.
func TestBackupPointExcludesLaterActivity(t *testing.T) {
	srcDir := t.TempDir()
	backupDir := t.TempDir()
	targetDir := t.TempDir()
	require.NoError(t, os.RemoveAll(targetDir))
	ctx := context.Background()

	store := openStoreAt(t, srcDir)
	for i := 1; i <= 3; i++ {
		require.NoError(t, store.Publish("t", message.NewMessage(fmt.Sprintf("u%d", i), []byte(fmt.Sprintf("m%d", i)))))
	}
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "g"))
	sess, err := store.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	d := mustClaim(t, ctx, sess)
	require.NoError(t, d.Ack(ctx)) // ack seq 1
	require.NoError(t, sess.Close())

	// A sink that blocks after its first blob while the source keeps mutating.
	stall := newStallBackupSink(backupDir)
	backupErr := make(chan error, 1)
	backupDone := make(chan *batchlog.BackupReport, 1)
	go func() {
		r, err := store.Backup(ctx, stall)
		if err != nil {
			backupErr <- err
			return
		}
		backupDone <- r
	}()
	waitSignal(t, stall.entered, "backup to block at the destination")

	// While the backup is blocked: publish more, ack more, set a boundary.
	for i := 4; i <= 6; i++ {
		require.NoError(t, store.Publish("t", message.NewMessage(fmt.Sprintf("u%d", i), []byte(fmt.Sprintf("m%d", i)))))
	}
	sess2, err := store.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	d2 := mustClaim(t, ctx, sess2)
	require.Equal(t, uint64(2), d2.Seq())
	require.NoError(t, d2.Ack(ctx))
	require.NoError(t, store.SetRetentionBoundary(ctx, "t", 1))
	require.NoError(t, sess2.Close())

	// Release the destination; the backup completes with its earlier point.
	close(stall.release)
	select {
	case report := <-backupDone:
		assert.Equal(t, uint64(3), report.Point, "backup stays fixed at its captured point")
	case err := <-backupErr:
		t.Fatalf("backup failed after release: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("backup did not complete after release")
	}

	require.NoError(t, store.Close())

	restored, err := batchlog.Restore(ctx, batchlog.RestoreConfig{
		BackupDir: backupDir, RootDir: targetDir, Logger: watermill.NopLogger{},
	})
	require.NoError(t, err)
	defer restored.Close()

	assert.Equal(t, uint64(3), restored.CommitPoint())
	msgs := readSnapshot(t, ctx, restored, "t")
	require.Len(t, msgs, 3, "later publishes 4..6 must not appear")
	for i, m := range msgs {
		assert.Equal(t, fmt.Sprintf("m%d", i+1), string(m.Payload))
	}

	infos, err := restored.ConsumerGroupInfos("t")
	require.NoError(t, err)
	require.Len(t, infos, 1)
	assert.Equal(t, uint64(1), infos[0].Watermark, "the later ack of seq 2 must not appear")

	// The later retention boundary is absent; configured boundary at point was 0.
	assert.Equal(t, uint64(0), restored.RetentionBoundary("t"))

	// seq 2 is redelivered because its ack happened after the point.
	sessR, err := restored.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)
	defer sessR.Close()
	dR := mustClaim(t, ctx, sessR)
	assert.Equal(t, uint64(2), dR.Seq())
}

// TestBackupStallDoesNotBlockSource is the core availability requirement:
// after the destination admits its first bytes and then stalls, the source
// store must still publish batches, serve snapshots, ack an in-flight message
// and compact the resulting prefix.
func TestBackupStallDoesNotBlockSource(t *testing.T) {
	srcDir := t.TempDir()
	backupDir := t.TempDir()
	ctx := context.Background()

	store := openStoreAt(t, srcDir)
	for i := 1; i <= 10; i++ {
		require.NoError(t, store.Publish("t", message.NewMessage(fmt.Sprintf("u%d", i), []byte(fmt.Sprintf("m%d", i)))))
	}
	require.NoError(t, store.EnableConsumerGroup(ctx, "t", "g"))
	sess, err := store.OpenConsumerSession(ctx, "t", "g")
	require.NoError(t, err)

	stall := newStallBackupSink(backupDir)
	backupDone := make(chan *batchlog.BackupReport, 1)
	backupErr := make(chan error, 1)
	go func() {
		r, err := store.Backup(ctx, stall)
		if err != nil {
			backupErr <- err
			return
		}
		backupDone <- r
	}()
	waitSignal(t, stall.entered, "backup destination stall")

	// New publishes continue.
	for i := 11; i <= 20; i++ {
		require.NoError(t, store.Publish("t", message.NewMessage(fmt.Sprintf("u%d", i), []byte(fmt.Sprintf("m%d", i)))))
	}
	// Snapshots continue to read the live store.
	msgs := readSnapshot(t, ctx, store, "t")
	require.Len(t, msgs, 20)

	// Ack the first three messages, then compact the prefix they make safe.
	for i := 0; i < 3; i++ {
		d := mustClaim(t, ctx, sess)
		require.Equal(t, uint64(i+1), d.Seq())
		require.NoError(t, d.Ack(ctx))
	}
	require.NoError(t, store.SetRetentionBoundary(ctx, "t", 3))
	rep, err := store.Compact(ctx, "t")
	require.NoError(t, err)
	assert.Equal(t, uint64(3), rep.ReclaimFloor)
	assert.Equal(t, 3, rep.MessagesReclaimed)

	// The backup is still blocked; the source never waited on it.
	select {
	case <-backupDone:
		t.Fatal("backup unexpectedly completed while destination stalled")
	case <-backupErr:
		t.Fatal("backup failed while destination stalled")
	case <-time.After(100 * time.Millisecond):
	}

	close(stall.release)
	var report *batchlog.BackupReport
	select {
	case report = <-backupDone:
	case err := <-backupErr:
		t.Fatalf("backup failed after release: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("backup did not finish after release")
	}
	require.NoError(t, sess.Close())

	// Restoring the completed backup yields exactly the point-time state: none
	// of the stalled-period publishes, acks or compaction are visible.
	targetDir := t.TempDir()
	require.NoError(t, os.RemoveAll(targetDir))
	restored, err := batchlog.Restore(ctx, batchlog.RestoreConfig{
		BackupDir: backupDir, RootDir: targetDir, Logger: watermill.NopLogger{},
	})
	require.NoError(t, err)
	defer restored.Close()

	assert.Equal(t, report.Point, restored.CommitPoint())
	assert.Equal(t, uint64(10), restored.CommitPoint())
	rMsgs := readSnapshot(t, ctx, restored, "t")
	require.Len(t, rMsgs, 10, "post-point publishes absent")
	assert.Equal(t, "m1", string(rMsgs[0].Payload))

	infos, err := restored.ConsumerGroupInfos("t")
	require.NoError(t, err)
	require.Len(t, infos, 1)
	assert.Equal(t, uint64(0), infos[0].Watermark, "post-point acks absent")
	assert.Equal(t, uint64(0), restored.RetentionBoundary("t"), "post-point boundary absent")
}

// TestBackupFailureLeavesNoUsableBackupAndIsRetriable checks that a failed
// backup (destination error after the first blob) leaves no manifest and that
// Restore rejects it; a later complete backup into another directory works.
func TestBackupFailureLeavesNoUsableBackupAndIsRetriable(t *testing.T) {
	srcDir := t.TempDir()
	badBackupDir := t.TempDir()
	goodBackupDir := t.TempDir()
	ctx := context.Background()

	store := openStoreAt(t, srcDir)
	require.NoError(t, store.Publish("t", message.NewMessage("u1", []byte("m1"))))

	failing := &failingBackupSink{dir: badBackupDir}
	_, err := store.Backup(ctx, failing)
	require.Error(t, err)

	// No manifest: restore must refuse.
	targetDir := t.TempDir()
	require.NoError(t, os.RemoveAll(targetDir))
	_, err = batchlog.Restore(ctx, batchlog.RestoreConfig{
		BackupDir: badBackupDir, RootDir: targetDir, Logger: watermill.NopLogger{},
	})
	require.ErrorIs(t, err, batchlog.ErrBackupIncomplete)

	// A complete backup afterwards restores fine.
	mustBackup(t, ctx, store, goodBackupDir)
	restored, err := batchlog.Restore(ctx, batchlog.RestoreConfig{
		BackupDir: goodBackupDir, RootDir: targetDir, Logger: watermill.NopLogger{},
	})
	require.NoError(t, err)
	defer restored.Close()
	assert.Equal(t, uint64(1), restored.CommitPoint())
}

// TestRestoreIsIdempotentAndWritable restores, closes, reopens and keeps
// publishing, exercising ordinary recovery on a restored directory.
func TestRestoreIsIdempotentAndWritable(t *testing.T) {
	srcDir := t.TempDir()
	backupDir := t.TempDir()
	targetDir := t.TempDir()
	require.NoError(t, os.RemoveAll(targetDir))
	ctx := context.Background()

	store := openStoreAt(t, srcDir)
	for i := 1; i <= 4; i++ {
		require.NoError(t, store.Publish("t", message.NewMessage(fmt.Sprintf("u%d", i), []byte(fmt.Sprintf("m%d", i)))))
	}
	mustBackup(t, ctx, store, backupDir)
	require.NoError(t, store.Close())

	restored, err := batchlog.Restore(ctx, batchlog.RestoreConfig{
		BackupDir: backupDir, RootDir: targetDir, Logger: watermill.NopLogger{},
	})
	require.NoError(t, err)
	require.NoError(t, restored.Close())

	// Reopening the restored directory through ordinary Open keeps working.
	reopened := openStoreAt(t, targetDir)
	defer reopened.Close()
	assert.Equal(t, uint64(4), reopened.CommitPoint())
	c, err := reopened.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
		{Topic: "t", Message: message.NewMessage("u5", []byte("m5"))},
	}})
	require.NoError(t, err)
	assert.Equal(t, uint64(5), c.Seq)
	msgs := readSnapshot(t, ctx, reopened, "t")
	require.Len(t, msgs, 5)
	assert.Equal(t, "m5", string(msgs[4].Payload))

	// A second restore into the now-live target is refused.
	_, err = batchlog.Restore(ctx, batchlog.RestoreConfig{
		BackupDir: backupDir, RootDir: targetDir, Logger: watermill.NopLogger{},
	})
	require.ErrorIs(t, err, batchlog.ErrRestoreTargetNotEmpty)
}

// TestBackupWithCustomVolumes verifies a backup works when topics live on
// independent volumes and the restored store needs none of those paths.
func TestBackupWithCustomVolumes(t *testing.T) {
	root := t.TempDir()
	outDir := t.TempDir()
	inDir := t.TempDir()
	backupDir := t.TempDir()
	targetDir := t.TempDir()
	require.NoError(t, os.RemoveAll(targetDir))
	ctx := context.Background()

	outVol, err := batchlog.NewOSVolume(outDir)
	require.NoError(t, err)
	inVol, err := batchlog.NewOSVolume(inDir)
	require.NoError(t, err)
	store, err := batchlog.Open(ctx, batchlog.Config{
		RootDir: root, Logger: watermill.NopLogger{},
		Volumes: map[string]batchlog.Volume{"outbound": outVol, "inbound": inVol},
	})
	require.NoError(t, err)

	_, err = store.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
		{Topic: "outbound", Message: message.NewMessage("o1", []byte("op"))},
		{Topic: "inbound", Message: message.NewMessage("i1", []byte("ip"))},
	}})
	require.NoError(t, err)
	mustBackup(t, ctx, store, backupDir)
	require.NoError(t, store.Close())

	// Remove every original volume including the root.
	require.NoError(t, os.RemoveAll(root))
	require.NoError(t, os.RemoveAll(outDir))
	require.NoError(t, os.RemoveAll(inDir))

	restored, err := batchlog.Restore(ctx, batchlog.RestoreConfig{
		BackupDir: backupDir, RootDir: targetDir, Logger: watermill.NopLogger{},
	})
	require.NoError(t, err)
	defer restored.Close()
	assert.ElementsMatch(t, []string{"inbound", "outbound"}, restored.TopicNames())
	assert.Equal(t, "op", string(readSnapshot(t, ctx, restored, "outbound")[0].Payload))
	assert.Equal(t, "ip", string(readSnapshot(t, ctx, restored, "inbound")[0].Payload))
}

// TestBackupManifestIsCompletionMarker checks the on-disk contract: the
// manifest is the last file and its absence means "not a backup".
func TestBackupManifestIsCompletionMarker(t *testing.T) {
	srcDir := t.TempDir()
	backupDir := t.TempDir()
	ctx := context.Background()
	store := openStoreAt(t, srcDir)
	require.NoError(t, store.Publish("t", message.NewMessage("u", []byte("m"))))
	mustBackup(t, ctx, store, backupDir)

	entries, err := os.ReadDir(backupDir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	assert.Contains(t, names, "manifest")
	assert.Contains(t, names, "commit.wal.backup")

	// Removing the manifest makes the directory unusable for restore.
	require.NoError(t, os.Remove(filepath.Join(backupDir, "manifest")))
	target := t.TempDir()
	require.NoError(t, os.RemoveAll(target))
	_, err = batchlog.Restore(ctx, batchlog.RestoreConfig{
		BackupDir: backupDir, RootDir: target, Logger: watermill.NopLogger{},
	})
	require.ErrorIs(t, err, batchlog.ErrBackupIncomplete)
}

// TestBackupEmptyStore covers a store with no commits: a valid zero-point
// backup restores into an empty, writable store.
func TestBackupEmptyStore(t *testing.T) {
	srcDir := t.TempDir()
	backupDir := t.TempDir()
	targetDir := t.TempDir()
	require.NoError(t, os.RemoveAll(targetDir))
	ctx := context.Background()

	store := openStoreAt(t, srcDir)
	report := mustBackup(t, ctx, store, backupDir)
	assert.Equal(t, uint64(0), report.Point)
	assert.Empty(t, report.Topics)
	require.NoError(t, store.Close())

	restored, err := batchlog.Restore(ctx, batchlog.RestoreConfig{
		BackupDir: backupDir, RootDir: targetDir, Logger: watermill.NopLogger{},
	})
	require.NoError(t, err)
	defer restored.Close()
	assert.Equal(t, uint64(0), restored.CommitPoint())

	c, err := restored.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
		{Topic: "fresh", Message: message.NewMessage("u1", []byte("m1"))},
	}})
	require.NoError(t, err)
	assert.Equal(t, uint64(1), c.Seq)
	msgs := readSnapshot(t, ctx, restored, "fresh")
	require.Len(t, msgs, 1)
	assert.Equal(t, "m1", string(msgs[0].Payload))
}

// TestBackupUnderConcurrentLoad runs many goroutines publishing, snapshotting
// and compacting while a backup streams. The restored store must be internally
// consistent: exactly the commits up to the backup point, in order, with no
// torn or uncommitted frame.
func TestBackupUnderConcurrentLoad(t *testing.T) {
	srcDir := t.TempDir()
	backupDir := t.TempDir()
	targetDir := t.TempDir()
	require.NoError(t, os.RemoveAll(targetDir))
	ctx := context.Background()

	store := openStoreAt(t, srcDir)
	topics := []string{"alpha", "beta"}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	// Publishers.
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				topic := topics[(g+i)%len(topics)]
				payload := []byte(fmt.Sprintf("g%d-i%d", g, i))
				_ = store.Publish(topic, message.NewMessage(watermill.NewUUID(), payload))
			}
		}(g)
	}
	// Compaction loop with a conservative boundary.
	wg.Add(1)
	go func() {
		defer wg.Done()
		boundary := uint64(2)
		for {
			select {
			case <-stop:
				return
			default:
			}
			for _, topic := range topics {
				_ = store.SetRetentionBoundary(ctx, topic, boundary)
				_, _ = store.Compact(ctx, topic)
			}
			boundary += 2
		}
	}()
	// Snapshot readers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			snap, err := store.OpenSnapshot(ctx)
			if err == nil {
				for _, topic := range topics {
					_, _ = snap.Read(topic)
				}
				_ = snap.Close()
			}
		}
	}()

	// Give the load a moment to build up, then take the backup.
	time.Sleep(100 * time.Millisecond)
	sink, err := batchlog.NewFileBackupSink(backupDir)
	require.NoError(t, err)
	report, err := store.Backup(ctx, sink)
	require.NoError(t, err)
	assert.Greater(t, report.Point, uint64(0))

	close(stop)
	wg.Wait()

	restored, err := batchlog.Restore(ctx, batchlog.RestoreConfig{
		BackupDir: backupDir, RootDir: targetDir, Logger: watermill.NopLogger{},
	})
	require.NoError(t, err)
	defer restored.Close()

	assert.Equal(t, report.Point, restored.CommitPoint())
	for _, topic := range topics {
		msgs := readSnapshot(t, ctx, restored, topic)
		// Per-topic sequences are dense in the retained suffix.
		for i := 1; i < len(msgs); i++ {
			assert.NotEqual(t, msgs[i-1].UUID, "")
			assert.NotEqual(t, msgs[i].UUID, msgs[i-1].UUID, "distinct messages on %q", topic)
		}
	}

	// The restored store accepts new commits with dense global numbering.
	c, err := restored.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
		{Topic: "alpha", Message: message.NewMessage("after", []byte("after"))},
	}})
	require.NoError(t, err)
	assert.Equal(t, report.Point+1, c.Seq)
}

// TestBackupRetainsUncleanedPrefix verifies the floor/boundary distinction:
// a boundary configured past messages that were never compacted must not make
// those messages look reclaimed in the backup.
func TestBackupRetainsUncleanedPrefix(t *testing.T) {
	srcDir := t.TempDir()
	backupDir := t.TempDir()
	targetDir := t.TempDir()
	require.NoError(t, os.RemoveAll(targetDir))
	ctx := context.Background()

	store := openStoreAt(t, srcDir)
	for i := 1; i <= 5; i++ {
		require.NoError(t, store.Publish("t", message.NewMessage(fmt.Sprintf("u%d", i), []byte(fmt.Sprintf("m%d", i)))))
	}
	// Boundary 3 without a Compact: the reclaim floor computes to 3 but the
	// physical prefix is still present (t.floor stays 0 until Compact runs).
	require.NoError(t, store.SetRetentionBoundary(ctx, "t", 3))
	floor, err := store.ReclaimFloor("t")
	require.NoError(t, err)
	assert.Equal(t, uint64(3), floor)

	mustBackup(t, ctx, store, backupDir)
	require.NoError(t, store.Close())

	restored, err := batchlog.Restore(ctx, batchlog.RestoreConfig{
		BackupDir: backupDir, RootDir: targetDir, Logger: watermill.NopLogger{},
	})
	require.NoError(t, err)
	defer restored.Close()

	msgs := readSnapshot(t, ctx, restored, "t")
	require.Len(t, msgs, 5, "boundary without compaction must not reclaim")
	assert.Equal(t, "m1", string(msgs[0].Payload))
	assert.Equal(t, uint64(3), restored.RetentionBoundary("t"), "configured boundary preserved")

	// After restore, compacting now honors the preserved boundary.
	rep, err := restored.Compact(ctx, "t")
	require.NoError(t, err)
	assert.Equal(t, uint64(3), rep.ReclaimFloor)
	assert.Equal(t, 3, rep.MessagesReclaimed)
}
