package batchlog

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill/message"
)

// This file covers the crash window of Restore itself, using the test binary
// as a hard-exiting subprocess together with the internal restoreHooks seam.

const (
	restoreCrashDirEnv   = "BATCHLOG_RESTORE_CRASH_DIR"
	restoreCrashBackup   = "BATCHLOG_RESTORE_CRASH_BACKUP"
	restoreCrashAtEnv    = "BATCHLOG_RESTORE_CRASH_AT"
	restoreCrashHelper   = "BATCHLOG_RESTORE_CRASH_HELPER"
	restoreTornWalHelper = "BATCHLOG_RESTORE_TORN_WAL_HELPER"
	restoreTornWalDir    = "BATCHLOG_RESTORE_TORN_WAL_DIR"

	// restoreCrashAtInstall makes the helper exit after every file is staged
	// but before installStage renames anything into the target root.
	restoreCrashAtInstall = "install"
)

// buildCrashBackup creates a two-topic backup used by the crash tests: three
// cross-topic batches, a compacted prefix and one consumer group with partial
// acknowledgement progress.
func buildCrashBackup(t *testing.T, srcDir, backupDir string) {
	t.Helper()
	ctx := context.Background()
	store, err := Open(ctx, Config{RootDir: srcDir})
	require.NoError(t, err)

	for i := 1; i <= 3; i++ {
		_, err := store.PublishBatch(ctx, Batch{Entries: []Entry{
			{Topic: "outbound", Message: message.NewMessage(fmt.Sprintf("o%d", i), []byte(fmt.Sprintf("op-%d", i)))},
			{Topic: "inbound", Message: message.NewMessage(fmt.Sprintf("i%d", i), []byte(fmt.Sprintf("ip-%d", i)))},
		}})
		require.NoError(t, err)
	}
	require.NoError(t, store.SetRetentionBoundary(ctx, "outbound", 1))
	_, err = store.Compact(ctx, "outbound")
	require.NoError(t, err)
	require.NoError(t, store.EnableConsumerGroup(ctx, "outbound", "g"))
	sess, err := store.OpenConsumerSession(ctx, "outbound", "g")
	require.NoError(t, err)
	d, err := sess.Claim(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(2), d.Seq())
	require.NoError(t, d.Ack(ctx))
	require.NoError(t, sess.Close())

	sink, err := NewFileBackupSink(backupDir)
	require.NoError(t, err)
	report, err := store.Backup(ctx, sink)
	require.NoError(t, err)
	assert.Equal(t, uint64(3), report.Point)
	require.NoError(t, store.Close())
}

func runRestoreCrashHelper(t *testing.T) {
	backupDir := os.Getenv(restoreCrashBackup)
	targetDir := os.Getenv(restoreCrashDirEnv)
	crashAt := os.Getenv(restoreCrashAtEnv)
	ctx := context.Background()

	if crashAt == restoreCrashAtInstall {
		restoreHooks.afterAllStaged = func() { os.Exit(7) }
	} else {
		restoreHooks.afterStageFile = func(rel string) {
			if rel == crashAt {
				// Hard exit: staged files are durable, no completion marker yet.
				os.Exit(7)
			}
		}
	}
	_, err := Restore(ctx, RestoreConfig{BackupDir: backupDir, RootDir: targetDir})
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper restore:", err)
		os.Exit(8)
	}
	os.Exit(0)
}

// TestRestoreCrashSubprocessInterruptsRestore exits the process while the
// restore has only staged part of its data. The partial result must never look
// like a restored store, and retrying the same backup into the same target
// must succeed.
func TestRestoreCrashSubprocessInterruptsRestore(t *testing.T) {
	if os.Getenv(restoreCrashHelper) == "1" {
		runRestoreCrashHelper(t)
		return
	}

	srcDir := t.TempDir()
	backupDir := t.TempDir()
	targetDir := t.TempDir()
	require.NoError(t, os.RemoveAll(targetDir))
	buildCrashBackup(t, srcDir, backupDir)

	// First attempt: crash right after the commit WAL is staged, before any
	// topic volume lands.
	cmd := exec.Command(os.Args[0], "-test.run=^TestRestoreCrashSubprocessInterruptsRestore$")
	cmd.Env = append(os.Environ(),
		restoreCrashHelper+"=1",
		restoreCrashBackup+"="+backupDir,
		restoreCrashDirEnv+"="+targetDir,
		restoreCrashAtEnv+"=commit.wal",
	)
	out, err := cmd.CombinedOutput()
	require.Error(t, err, "helper expected to exit hard, output: %s", out)

	// The target must not be a usable store: no completion marker, and Open
	// on the partial directory must fail or expose nothing matching the
	// backup. In practice only a stale stage directory exists.
	_, err = os.Stat(filepath.Join(targetDir, restoreCompleteMarker))
	require.True(t, os.IsNotExist(err))
	entries, err := os.ReadDir(targetDir)
	require.NoError(t, err)
	for _, e := range entries {
		assert.Contains(t, e.Name(), restoreStagePrefix, "only staged leftovers may remain")
	}

	// Retry the same complete backup into the same target.
	ctx := context.Background()
	restored, err := Restore(ctx, RestoreConfig{BackupDir: backupDir, RootDir: targetDir})
	require.NoError(t, err)
	defer restored.Close()

	assert.Equal(t, uint64(3), restored.CommitPoint())
	snap, err := restored.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()

	outMsgs, err := snap.Read("outbound")
	require.NoError(t, err)
	require.Len(t, outMsgs, 2, "seq 1 stayed reclaimed, 2..3 retained")
	assert.Equal(t, "op-2", string(outMsgs[0].Payload))
	inMsgs, err := snap.Read("inbound")
	require.NoError(t, err)
	require.Len(t, inMsgs, 3)

	infos, err := restored.ConsumerGroupInfos("outbound")
	require.NoError(t, err)
	require.Len(t, infos, 1)
	assert.Equal(t, "g", infos[0].Group)
	assert.Equal(t, uint64(2), infos[0].Watermark)

	// The store is writable and numbering continues.
	c, err := restored.PublishBatch(ctx, Batch{Entries: []Entry{
		{Topic: "outbound", Message: message.NewMessage("o4", []byte("op-4"))},
	}})
	require.NoError(t, err)
	assert.Equal(t, uint64(4), c.Seq)
}

// TestRestoreCrashAfterTopicStaged retries after a crash that happened once
// the topic data was staged but the install/rename step never completed.
func TestRestoreCrashAfterTopicStaged(t *testing.T) {
	if os.Getenv(restoreCrashHelper) == "1" && os.Getenv(restoreCrashAtEnv) == "inbound" {
		runRestoreCrashHelper(t)
		return
	}

	srcDir := t.TempDir()
	backupDir := t.TempDir()
	targetDir := t.TempDir()
	require.NoError(t, os.RemoveAll(targetDir))
	buildCrashBackup(t, srcDir, backupDir)

	cmd := exec.Command(os.Args[0], "-test.run=^TestRestoreCrashAfterTopicStaged$")
	cmd.Env = append(os.Environ(),
		restoreCrashHelper+"=1",
		restoreCrashBackup+"="+backupDir,
		restoreCrashDirEnv+"="+targetDir,
		restoreCrashAtEnv+"=inbound",
	)
	require.Error(t, cmd.Run())

	_, err := os.Stat(filepath.Join(targetDir, restoreCompleteMarker))
	require.True(t, os.IsNotExist(err))

	ctx := context.Background()
	restored, err := Restore(ctx, RestoreConfig{BackupDir: backupDir, RootDir: targetDir})
	require.NoError(t, err)
	defer restored.Close()
	assert.Equal(t, uint64(3), restored.CommitPoint())
}

// TestRestoreCrashAfterAllStaged retries after a crash that happened once all
// files were staged and fsynced but before they were renamed into the target:
// the target has no completion marker, and retrying the same backup into it
// must succeed.
func TestRestoreCrashAfterAllStaged(t *testing.T) {
	if os.Getenv(restoreCrashHelper) == "1" && os.Getenv(restoreCrashAtEnv) == restoreCrashAtInstall {
		runRestoreCrashHelper(t)
		return
	}

	srcDir := t.TempDir()
	backupDir := t.TempDir()
	targetDir := t.TempDir()
	require.NoError(t, os.RemoveAll(targetDir))
	buildCrashBackup(t, srcDir, backupDir)

	cmd := exec.Command(os.Args[0], "-test.run=^TestRestoreCrashAfterAllStaged$")
	cmd.Env = append(os.Environ(),
		restoreCrashHelper+"=1",
		restoreCrashBackup+"="+backupDir,
		restoreCrashDirEnv+"="+targetDir,
		restoreCrashAtEnv+"="+restoreCrashAtInstall,
	)
	require.Error(t, cmd.Run())

	_, err := os.Stat(filepath.Join(targetDir, restoreCompleteMarker))
	require.True(t, os.IsNotExist(err))
	// Only the hidden staging directory exists; nothing is installed.
	entries, err := os.ReadDir(targetDir)
	require.NoError(t, err)
	for _, e := range entries {
		assert.Contains(t, e.Name(), restoreStagePrefix)
	}

	ctx := context.Background()
	restored, err := Restore(ctx, RestoreConfig{BackupDir: backupDir, RootDir: targetDir})
	require.NoError(t, err)
	defer restored.Close()
	assert.Equal(t, uint64(3), restored.CommitPoint())

	snap, err := restored.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()
	inMsgs, err := snap.Read("inbound")
	require.NoError(t, err)
	require.Len(t, inMsgs, 3)
}

// runTornWALHelper restores a backup, publishes a further committed batch,
// then appends a torn commit frame and a torn topic frame for a *second*,
// uncommitted batch before exiting hard. Reopen must keep the backup point
// plus the one successful batch, with no trace of the torn one.
func runTornWALHelper(t *testing.T) {
	backupDir := os.Getenv(restoreCrashBackup)
	targetDir := os.Getenv(restoreTornWalDir)
	ctx := context.Background()

	store, err := Restore(ctx, RestoreConfig{BackupDir: backupDir, RootDir: targetDir})
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper restore:", err)
		os.Exit(9)
	}

	// One successful post-restore cross-topic batch.
	_, err = store.PublishBatch(ctx, Batch{Entries: []Entry{
		{Topic: "outbound", Message: message.NewMessage("o4", []byte("op-4"))},
		{Topic: "inbound", Message: message.NewMessage("i4", []byte("ip-4"))},
	}})
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper publish:", err)
		os.Exit(10)
	}

	// Simulate a second transfer whose prepare frame is only partially on
	// disk and whose commit record is likewise torn.
	logPath := filepath.Join(targetDir, "topics", TopicDirName("outbound"), "log.wal")
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper open topic log:", err)
		os.Exit(11)
	}
	hdr := make([]byte, frameHeaderSize)
	hdr[0], hdr[1], hdr[2], hdr[3] = frameMagic0, frameMagic1, frameMagic2, frameMagic3
	hdr[4] = frameVersion
	hdr[5] = framePrepare
	putU32Internal(hdr[8:12], 8192)
	if _, err := f.Write(hdr); err != nil {
		fmt.Fprintln(os.Stderr, "helper write topic hdr:", err)
		os.Exit(12)
	}
	if _, err := f.Write([]byte("partial-prepare")); err != nil {
		fmt.Fprintln(os.Stderr, "helper write topic body:", err)
		os.Exit(13)
	}
	_ = f.Sync()
	_ = f.Close()

	commitPath := filepath.Join(targetDir, "commit.wal")
	cf, err := os.OpenFile(commitPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper open commit log:", err)
		os.Exit(14)
	}
	chdr := make([]byte, frameHeaderSize)
	chdr[0], chdr[1], chdr[2], chdr[3] = frameMagic0, frameMagic1, frameMagic2, frameMagic3
	chdr[4] = frameVersion
	chdr[5] = frameCommit
	putU32Internal(chdr[8:12], 4096)
	if _, err := cf.Write(chdr); err != nil {
		fmt.Fprintln(os.Stderr, "helper write commit hdr:", err)
		os.Exit(15)
	}
	if _, err := cf.Write([]byte("partial-commit")); err != nil {
		fmt.Fprintln(os.Stderr, "helper write commit body:", err)
		os.Exit(16)
	}
	_ = cf.Sync()
	_ = cf.Close()
	os.Exit(2)
}

// TestRestoreThenCrashOnPartialCrossTopicCommit verifies the full disaster
// chain: backup -> restore -> successful new batch -> hard crash while the
// next cross-topic commit is only partially durable -> reopen keeps exactly
// the backup state and the returned batch, never the torn one.
func TestRestoreThenCrashOnPartialCrossTopicCommit(t *testing.T) {
	if os.Getenv(restoreTornWalHelper) == "1" {
		runTornWALHelper(t)
		return
	}

	srcDir := t.TempDir()
	backupDir := t.TempDir()
	targetDir := t.TempDir()
	require.NoError(t, os.RemoveAll(targetDir))
	buildCrashBackup(t, srcDir, backupDir)

	cmd := exec.Command(os.Args[0], "-test.run=^TestRestoreThenCrashOnPartialCrossTopicCommit$")
	cmd.Env = append(os.Environ(),
		restoreTornWalHelper+"=1",
		restoreCrashBackup+"="+backupDir,
		restoreTornWalDir+"="+targetDir,
	)
	out, err := cmd.CombinedOutput()
	require.Error(t, err, "helper expected hard exit, output: %s", out)

	ctx := context.Background()
	reopened, err := Open(ctx, Config{RootDir: targetDir})
	require.NoError(t, err)
	defer reopened.Close()

	// Backup point (3) plus the one successful post-restore batch (4).
	assert.Equal(t, uint64(4), reopened.CommitPoint())
	snap, err := reopened.OpenSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()

	outMsgs, err := snap.Read("outbound")
	require.NoError(t, err)
	require.Len(t, outMsgs, 3, "retained 2..3 from backup plus seq 4; torn batch invisible")
	assert.Equal(t, "op-2", string(outMsgs[0].Payload))
	assert.Equal(t, "op-4", string(outMsgs[2].Payload))
	inMsgs, err := snap.Read("inbound")
	require.NoError(t, err)
	require.Len(t, inMsgs, 4, "3 backup messages plus seq 4")
	assert.Equal(t, "ip-4", string(inMsgs[3].Payload))

	// Group progress from the backup still holds.
	infos, err := reopened.ConsumerGroupInfos("outbound")
	require.NoError(t, err)
	require.Len(t, infos, 1)
	assert.Equal(t, uint64(2), infos[0].Watermark)

	// A further commit continues dense numbering; the torn batch's
	// reservations never existed in memory.
	c, err := reopened.PublishBatch(ctx, Batch{Entries: []Entry{
		{Topic: "outbound", Message: message.NewMessage("o5", []byte("op-5"))},
	}})
	require.NoError(t, err)
	assert.Equal(t, uint64(5), c.Seq)
}

// TestValidateBackupRejectsCorruptBlob corrupts one byte of a topic blob and
// confirms Restore refuses it before touching the target directory.
func TestValidateBackupRejectsCorruptBlob(t *testing.T) {
	srcDir := t.TempDir()
	backupDir := t.TempDir()
	targetDir := t.TempDir()
	require.NoError(t, os.RemoveAll(targetDir))
	buildCrashBackup(t, srcDir, backupDir)

	blob := filepath.Join(backupDir, "topics", TopicDirName("outbound"), backupTopicLogName)
	data, err := os.ReadFile(blob)
	require.NoError(t, err)
	require.Greater(t, len(data), frameHeaderSize+5)
	data[len(data)-1] ^= 0xFF // flip a payload byte -> CRC mismatch
	require.NoError(t, os.WriteFile(blob, data, 0o644))

	ctx := context.Background()
	_, err = Restore(ctx, RestoreConfig{BackupDir: backupDir, RootDir: targetDir})
	require.ErrorIs(t, err, ErrBackupCorrupt)

	// Restore validates the whole backup before creating the target: no
	// store files and no completion marker may exist after a refusal.
	entries, readErr := os.ReadDir(targetDir)
	if readErr == nil {
		assert.Empty(t, entries, "target untouched after validation failure")
	} else {
		assert.True(t, os.IsNotExist(readErr), "target must not be created after failed validation")
	}
	if _, statErr := os.Stat(filepath.Join(targetDir, restoreCompleteMarker)); statErr != nil {
		assert.True(t, os.IsNotExist(statErr))
	} else {
		t.Fatal("completion marker must not exist after failed validation")
	}
}
