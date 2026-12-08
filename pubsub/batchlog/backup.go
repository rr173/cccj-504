package batchlog

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/ThreeDotsLabs/watermill"
)

// Backup/restore errors.
var (
	// ErrBackupIncomplete is returned when a backup directory lacks its
	// completion manifest, so it can never be used for a restore.
	ErrBackupIncomplete = errors.New("batchlog: backup is incomplete (manifest missing)")

	// ErrBackupCorrupt is returned when a backup blob fails frame validation
	// or its contents do not match the backup manifest.
	ErrBackupCorrupt = errors.New("batchlog: backup content is corrupt or inconsistent")

	// ErrRestoreTargetNotEmpty is returned when a restore target contains
	// files that do not belong to a previously interrupted restore of the same
	// kind. A restore requires an empty directory.
	ErrRestoreTargetNotEmpty = errors.New("batchlog: restore target directory is not empty")

	// ErrSinkCompleted is returned when writing to a BackupSink after
	// Complete.
	ErrSinkCompleted = errors.New("batchlog: backup sink already completed")
)

// BackupWriter is one sequential destination file inside a backup. Write
// appends bytes (the sink decides when to admit them — a stalled destination
// may block a Write indefinitely, which never affects the source store); Close
// must durably persist everything written so far (file fsync at minimum).
type BackupWriter interface {
	io.Writer
	io.Closer
}

// BackupSink is the destination of a Store.Backup run.
//
// The sink is the storage seam for off-disk copies: the provided
// FileBackupSink writes an ordinary backup directory on another local volume,
// while tests (and future network destinations) can implement the interface to
// stall or fail writes after the first bytes have become visible.
//
// Writer opens (creating or truncating) the file at relPath, a forward-slash
// separated path relative to the backup root. The store first writes every
// data blob and only then the manifest; Complete is the final durability
// barrier. A backup directory without the manifest is by definition not a
// completed backup.
type BackupSink interface {
	Writer(relPath string) (BackupWriter, error)
	Complete() error
}

// BackupReport summarizes a completed backup.
type BackupReport struct {
	// Point is the global commit sequence the backup is fixed at. Every
	// committed batch with seq <= Point is included; later batches are not.
	Point uint64
	// Topics are the topic volumes captured, sorted by name.
	Topics []string
	// BytesWritten counts payload bytes handed to the sink.
	BytesWritten int64
}

// FileBackupSink is a BackupSink backed by a directory on the local
// filesystem, typically mounted on a different disk than the source store.
//
// Each file is written to a temp file and atomically renamed into place on
// Close; Complete durably installs the manifest and syncs the directory. A
// crash at any point leaves at most temp files and blobs without a manifest:
// such a directory is rejected by Restore as incomplete.
type FileBackupSink struct {
	dir       string
	noFsync   bool
	mu        sync.Mutex
	completed bool
}

// NewFileBackupSink creates (or reuses) the backup directory. The directory
// should normally be empty: well-known backup paths are overwritten, but no
// other cleanup is performed.
func NewFileBackupSink(dir string) (*FileBackupSink, error) {
	if dir == "" {
		return nil, errors.New("batchlog: backup directory is empty")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create backup dir %q: %w", dir, err)
	}
	return &FileBackupSink{dir: dir}, nil
}

// WithoutFsync returns a sink that skips fsync calls. Intended for tests that
// do not exercise crash durability.
func (s *FileBackupSink) WithoutFsync() *FileBackupSink { s.noFsync = true; return s }

// Dir returns the backup directory.
func (s *FileBackupSink) Dir() string { return s.dir }

func validateBackupRelPath(relPath string) (string, error) {
	if relPath == "" || filepath.IsAbs(relPath) {
		return "", fmt.Errorf("invalid backup path %q", relPath)
	}
	clean := filepath.Clean(relPath)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) ||
		filepath.IsAbs(clean) {
		return "", fmt.Errorf("invalid backup path %q", relPath)
	}
	return clean, nil
}

// Writer implements BackupSink.
func (s *FileBackupSink) Writer(relPath string) (BackupWriter, error) {
	clean, err := validateBackupRelPath(relPath)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.completed {
		s.mu.Unlock()
		return nil, ErrSinkCompleted
	}
	s.mu.Unlock()
	target := filepath.Join(s.dir, clean)
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return nil, fmt.Errorf("create backup subdirectory for %q: %w", clean, err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(target), "."+filepath.Base(target)+".tmp-*")
	if err != nil {
		return nil, fmt.Errorf("create backup temp for %q: %w", clean, err)
	}
	return &fileBackupWriter{sink: s, tmp: tmp, target: target, rel: clean}, nil
}

type fileBackupWriter struct {
	sink   *FileBackupSink
	tmp    *os.File
	target string
	rel    string
	closed bool
}

func (w *fileBackupWriter) Write(p []byte) (int, error) {
	if w.closed {
		return 0, ErrSinkCompleted
	}
	return w.tmp.Write(p)
}

func (w *fileBackupWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	if !w.sink.noFsync {
		if err := w.tmp.Sync(); err != nil {
			_ = w.tmp.Close()
			_ = os.Remove(w.tmp.Name())
			return fmt.Errorf("fsync backup file %q: %w", w.rel, err)
		}
	}
	if err := w.tmp.Close(); err != nil {
		_ = os.Remove(w.tmp.Name())
		return fmt.Errorf("close backup file %q: %w", w.rel, err)
	}
	if err := os.Rename(w.tmp.Name(), w.target); err != nil {
		_ = os.Remove(w.tmp.Name())
		return fmt.Errorf("install backup file %q: %w", w.rel, err)
	}
	if !w.sink.noFsync {
		if err := syncDir(filepath.Dir(w.target)); err != nil {
			return fmt.Errorf("fsync backup dir for %q: %w", w.rel, err)
		}
	}
	return nil
}

// Complete implements BackupSink: the manifest is the last file written by
// Store.Backup, so closing the barrier only syncs the backup root.
func (s *FileBackupSink) Complete() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.completed {
		return nil
	}
	if !s.noFsync {
		if err := syncDir(s.dir); err != nil {
			return fmt.Errorf("fsync backup root %q: %w", s.dir, err)
		}
	}
	s.completed = true
	return nil
}

// capturedTopic is the in-memory, point-consistent capture of one topic volume
// before any destination I/O begins.
type capturedTopic struct {
	name     string
	boundary uint64
	floor    uint64
	cursor   uint64
	frames   [][]byte
}

// Backup produces a self-contained copy of the running store fixed at one
// commit point and writes it to sink.
//
// The backup point is captured after the call starts and before any byte is
// handed to the sink. Messages and consumer-group progress in the resulting
// backup belong to that same point: committed batches up to the point keep
// their topic order, content, commit and per-topic sequences, physically
// reclaimed prefixes stay removed, uncommitted batches never appear, and every
// enabled group's durable progress (watermark plus out-of-order pending acks)
// is captured as compact group state. The operator retention boundary is
// preserved as configured; messages not yet physically cleaned are not treated
// as reclaimed.
//
// No source-volume write lock is held while talking to the sink: if the
// destination stalls after admitting its first bytes, publishes, snapshots,
// acknowledgements and compaction on the source store continue normally. The
// stalled backup simply completes once the destination admits the rest.
func (s *Store) Backup(ctx context.Context, sink BackupSink) (*BackupReport, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}
	if sink == nil {
		return nil, errors.New("batchlog: backup sink is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	captured, point, manifest, err := s.captureBackupState(ctx)
	if err != nil {
		return nil, err
	}

	report := &BackupReport{Point: point, Topics: make([]string, 0, len(captured))}

	// Phase 2 — stream the captured state to the destination. The first sink
	// write happens here, strictly after the point was captured. No source
	// lock is held, so a blocked destination cannot stall the live store.
	if err := s.writeBackupBlobs(ctx, sink, captured, point, manifest, report); err != nil {
		return report, err
	}
	if err := sink.Complete(); err != nil {
		return report, fmt.Errorf("complete backup: %w", err)
	}

	s.logger.Info("Backup completed", watermill.LogFields{
		"point":  point,
		"topics": len(captured),
		"bytes":  report.BytesWritten,
	})
	return report, nil
}

// captureBackupState takes the point-consistent in-memory snapshot and reads
// the source volumes. It performs only source-side reads and returns
// everything the destination phase needs.
func (s *Store) captureBackupState(ctx context.Context) ([]capturedTopic, uint64, backupManifest, error) {
	// Linearize the backup point against in-flight commits while taking no
	// lock across I/O. point only advances after a commit is fully durable, so
	// every seq <= point has complete prepare frames and a commit record on
	// disk by the time we scan.
	s.commitMu.Lock()
	point := s.point.Load()
	s.commitMu.Unlock()

	s.topicsMu.RLock()
	names := make([]string, 0, len(s.topics))
	for name := range s.topics {
		names = append(names, name)
	}
	s.topicsMu.RUnlock()
	sort.Strings(names)

	captured := make([]capturedTopic, 0, len(names))
	manifestTopics := make([]backupTopicManifest, 0, len(names))

	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, 0, backupManifest{}, err
		}
		t, err := s.getTopic(name)
		if err != nil {
			return nil, 0, backupManifest{}, err
		}

		t.indexMu.RLock()
		boundary := t.boundary
		floor := t.floor
		cursor := t.cursor
		t.indexMu.RUnlock()

		// Snapshot durable group progress at the same point. In-flight
		// deliveries are in-memory leases and are intentionally not part of
		// the durable state: after a restore those messages are claimable
		// again, while completed acks (watermark + pending) stay completed.
		t.groupMu.Lock()
		groupNames := make([]string, 0, len(t.groups))
		for gname := range t.groups {
			groupNames = append(groupNames, gname)
		}
		sort.Strings(groupNames)
		groupFrames := make([][]byte, 0, len(groupNames))
		for _, gname := range groupNames {
			groupFrames = append(groupFrames,
				encodeFrame(frameGroupState, encodeGroupState(t.groups[gname])))
		}
		t.groupMu.Unlock()

		// No store lock is held across this disk read: a slow source volume
		// blocks only this backup's topic, never a concurrent commit on
		// another topic.
		frames, _, err := t.vol.Scan(ctx)
		if err != nil {
			return nil, 0, backupManifest{}, fmt.Errorf("scan topic %q for backup: %w", name, err)
		}

		// The committed map is only touched while the read lock is held; the
		// frame filter itself is CPU-only. Commits that land after the backup
		// point simply fail the rec.Seq <= point check.
		s.committedMu.RLock()
		committed := s.committedBatch
		topicFrames := make([][]byte, 0, len(frames)+len(groupFrames))
		for _, fr := range frames {
			if err := ctx.Err(); err != nil {
				s.committedMu.RUnlock()
				return nil, 0, backupManifest{}, err
			}
			kept, err := backupTopicFrame(fr, name, point, committed)
			if err != nil {
				s.committedMu.RUnlock()
				return nil, 0, backupManifest{}, err
			}
			if kept != nil {
				topicFrames = append(topicFrames, kept...)
			}
		}
		s.committedMu.RUnlock()

		// Compact group state always lands at the tail, matching the live
		// compaction/recovery layout.
		topicFrames = append(topicFrames, groupFrames...)

		captured = append(captured, capturedTopic{
			name:     name,
			boundary: boundary,
			floor:    floor,
			cursor:   cursor,
			frames:   topicFrames,
		})
		manifestTopics = append(manifestTopics, backupTopicManifest{
			Topic: name, Boundary: boundary, Floor: floor, Cursor: cursor, HasLog: true,
		})
	}

	manifest := backupManifest{
		FormatVersion: backupFormatVersion,
		Point:         point,
		Topics:        manifestTopics,
	}
	return captured, point, manifest, nil
}

// backupTopicFrame decides which frames of a live topic log enter the backup.
// Group event frames are replaced by the in-memory compact group state;
// message frames survive only when their batch is committed at or below the
// backup point. A later batch's prepare frame (an in-flight publish) is
// excluded, so an uncommitted batch can never appear after restore.
func backupTopicFrame(fr Frame, topic string, point uint64,
	committed map[string]commitRecord) ([][]byte, error) {

	switch fr.Type {
	case frameGroupEnable, frameGroupAck, frameGroupState:
		// Replaced by compact state frames captured under groupMu.
		return nil, nil

	case framePrepare:
		pp, err := decodePrepared(fr.Payload)
		if err != nil {
			return nil, fmt.Errorf("decode prepare frame on %q at %d: %w", topic, fr.Offset, err)
		}
		rec, isCommitted := committed[pp.BatchID]
		if !isCommitted || rec.Seq > point {
			return nil, nil
		}
		if _, hasPart := findCommitPart(rec, topic); !hasPart {
			return nil, nil
		}
		return [][]byte{fr.Raw}, nil

	case frameTopicRecords:
		recs, err := decodeTopicRecords(fr.Payload)
		if err != nil {
			return nil, fmt.Errorf("decode canonical frame on %q at %d: %w", topic, fr.Offset, err)
		}
		kept := make([]canonicalRecord, 0, len(recs))
		for _, r := range recs {
			if r.CommitSeq <= point {
				kept = append(kept, r)
			}
		}
		if len(kept) == 0 {
			return nil, nil
		}
		if len(kept) == len(recs) {
			return [][]byte{fr.Raw}, nil
		}
		return [][]byte{encodeFrame(frameTopicRecords, encodeTopicRecords(kept))}, nil

	default:
		return nil, fmt.Errorf("unexpected frame type %d on topic %q at offset %d", fr.Type, topic, fr.Offset)
	}
}

// writeBackupBlobs streams commit WAL, per-topic logs and retention sidecars
// and finishes with the manifest.
func (s *Store) writeBackupBlobs(ctx context.Context, sink BackupSink, captured []capturedTopic,
	point uint64, manifest backupManifest, report *BackupReport) error {

	// Commit WAL first: this is the first byte the destination sees, and it
	// happens strictly after the point was captured.
	commitFrames, _, err := s.commitVol.Scan(ctx)
	if err != nil {
		return fmt.Errorf("scan commit WAL for backup: %w", err)
	}
	commitBlob := make([][]byte, 0, len(commitFrames))
	for _, fr := range commitFrames {
		if err := ctx.Err(); err != nil {
			return err
		}
		if fr.Type != frameCommit {
			continue
		}
		rec, err := decodeCommit(fr.Payload)
		if err != nil {
			return fmt.Errorf("decode commit frame at %d: %w", fr.Offset, err)
		}
		if rec.Seq <= point {
			commitBlob = append(commitBlob, fr.Raw)
		}
	}
	if err := writeBackupFrames(ctx, sink, backupCommitLogName, commitBlob, report); err != nil {
		return err
	}

	for _, cap := range captured {
		if err := ctx.Err(); err != nil {
			return err
		}
		topicDir := filepath.ToSlash(filepath.Join(backupTopicsDir, TopicDirName(cap.name)))
		logRel := filepath.ToSlash(filepath.Join(topicDir, backupTopicLogName))
		if err := writeBackupFrames(ctx, sink, logRel, cap.frames, report); err != nil {
			return err
		}

		retRel := filepath.ToSlash(filepath.Join(topicDir, backupRetentionName))
		sidecar := encodeRetentionSidecar(cap.boundary)
		if err := writeBackupBytes(ctx, sink, retRel, sidecar[:], report); err != nil {
			return err
		}
		floorRel := filepath.ToSlash(filepath.Join(topicDir, backupFloorName))
		floorSidecar := encodeRetentionSidecar(cap.floor)
		if err := writeBackupBytes(ctx, sink, floorRel, floorSidecar[:], report); err != nil {
			return err
		}
		report.Topics = append(report.Topics, cap.name)
	}

	// Manifest last: its durable presence is the completion marker.
	manifestFrame := encodeFrame(frameBackupManifest, encodeBackupManifest(manifest))
	if err := writeBackupBytes(ctx, sink, backupManifestName, manifestFrame, report); err != nil {
		return err
	}
	return nil
}

func writeBackupFrames(ctx context.Context, sink BackupSink, rel string,
	frames [][]byte, report *BackupReport) error {

	w, err := sink.Writer(rel)
	if err != nil {
		return fmt.Errorf("open backup file %q: %w", rel, err)
	}
	for _, frame := range frames {
		if err := ctx.Err(); err != nil {
			_ = w.Close()
			return err
		}
		n, err := w.Write(frame)
		if err != nil {
			_ = w.Close()
			return fmt.Errorf("write backup file %q: %w", rel, err)
		}
		report.BytesWritten += int64(n)
	}
	if err := w.Close(); err != nil {
		return fmt.Errorf("close backup file %q: %w", rel, err)
	}
	return nil
}

func writeBackupBytes(ctx context.Context, sink BackupSink, rel string,
	data []byte, report *BackupReport) error {

	w, err := sink.Writer(rel)
	if err != nil {
		return fmt.Errorf("open backup file %q: %w", rel, err)
	}
	if err := ctx.Err(); err != nil {
		_ = w.Close()
		return err
	}
	n, err := w.Write(data)
	if err != nil {
		_ = w.Close()
		return fmt.Errorf("write backup file %q: %w", rel, err)
	}
	report.BytesWritten += int64(n)
	if err := w.Close(); err != nil {
		return fmt.Errorf("close backup file %q: %w", rel, err)
	}
	return nil
}

// RestoreConfig configures a Restore.
type RestoreConfig struct {
	// BackupDir is the directory produced by a completed Backup.
	BackupDir string
	// RootDir is the empty target directory that becomes the writable store.
	RootDir string
	// Logger used for diagnostics. Nil uses watermill.NopLogger.
	Logger watermill.LoggerAdapter
}

// restoreCompleteMarker is written as the last step of a successful restore.
// Its absence together with only restore-shaped files means an interrupted
// restore that is safe to retry; its presence means a live restored store that
// must not be overwritten.
const restoreCompleteMarker = ".restore-complete"

// Restore validates a completed backup and materializes a writable store in
// cfg.RootDir, which must be empty (or contain only leftovers of an earlier
// interrupted restore attempt against this same layout).
//
// All data is first written and fsynced inside a hidden staging directory;
// only validated files are renamed into place. If the process exits midway,
// the target never becomes a usable store and the same backup can be restored
// into the same target again. The returned Store has already run crash
// recovery, is writable, and its commit point equals the backup point.
func Restore(ctx context.Context, cfg RestoreConfig) (*Store, error) {
	if cfg.BackupDir == "" {
		return nil, errors.New("batchlog: RestoreConfig.BackupDir is required")
	}
	if cfg.RootDir == "" {
		return nil, errors.New("batchlog: RestoreConfig.RootDir is required")
	}
	logger := cfg.Logger
	if logger == nil {
		logger = watermill.NopLogger{}
	}
	logger = logger.With(watermill.LogFields{"component": "batchlog-restore"})

	manifest, err := readAndValidateBackup(ctx, cfg.BackupDir)
	if err != nil {
		return nil, err
	}

	if err := os.MkdirAll(cfg.RootDir, 0o755); err != nil {
		return nil, fmt.Errorf("create restore target %q: %w", cfg.RootDir, err)
	}
	if err := prepareRestoreTarget(cfg.RootDir); err != nil {
		return nil, err
	}

	stage, err := os.MkdirTemp(cfg.RootDir, restoreStagePrefix+"*")
	if err != nil {
		return nil, fmt.Errorf("create restore staging dir: %w", err)
	}
	stageCleanup := func() { _ = os.RemoveAll(stage) }

	// Materialize every file inside the stage. Nothing in the target root is
	// visible as a store until the renames below succeed.
	if err := stageBackupFile(ctx, cfg.BackupDir, stage, backupCommitLogName, "commit.wal"); err != nil {
		stageCleanup()
		return nil, err
	}
	if restoreHooks.afterStageFile != nil {
		restoreHooks.afterStageFile("commit.wal")
	}

	for _, tm := range manifest.Topics {
		topicDir := filepath.Join(stage, backupTopicsDir, TopicDirName(tm.Topic))
		if err := os.MkdirAll(topicDir, 0o755); err != nil {
			stageCleanup()
			return nil, fmt.Errorf("create staged topic dir %q: %w", tm.Topic, err)
		}
		srcLog := filepath.Join(backupTopicsDir, TopicDirName(tm.Topic), backupTopicLogName)
		if err := stageBackupFile(ctx, cfg.BackupDir, stage,
			filepath.ToSlash(srcLog),
			filepath.Join(backupTopicsDir, TopicDirName(tm.Topic), "log.wal")); err != nil {
			stageCleanup()
			return nil, err
		}
		srcRet := filepath.Join(backupTopicsDir, TopicDirName(tm.Topic), backupRetentionName)
		if err := stageBackupFile(ctx, cfg.BackupDir, stage,
			filepath.ToSlash(srcRet),
			filepath.Join(backupTopicsDir, TopicDirName(tm.Topic), "retention.meta")); err != nil {
			stageCleanup()
			return nil, err
		}
		srcFloor := filepath.Join(backupTopicsDir, TopicDirName(tm.Topic), backupFloorName)
		if err := stageBackupFile(ctx, cfg.BackupDir, stage,
			filepath.ToSlash(srcFloor),
			filepath.Join(backupTopicsDir, TopicDirName(tm.Topic), "floor.meta")); err != nil {
			stageCleanup()
			return nil, err
		}
		if restoreHooks.afterStageFile != nil {
			restoreHooks.afterStageFile(tm.Topic)
		}
	}

	// Install the staged tree into the (empty) target with durable renames.
	if restoreHooks.afterAllStaged != nil {
		restoreHooks.afterAllStaged()
	}
	if err := installStage(stage, cfg.RootDir); err != nil {
		stageCleanup()
		return nil, err
	}
	stageCleanup()

	// Final completion marker: after this, another Restore into the same
	// directory is refused rather than destroying a live store.
	if err := writeMarker(cfg.RootDir, restoreCompleteMarker); err != nil {
		return nil, err
	}

	store, err := Open(ctx, Config{RootDir: cfg.RootDir, Logger: cfg.Logger})
	if err != nil {
		return nil, fmt.Errorf("open restored store: %w", err)
	}
	if got := store.CommitPoint(); got != manifest.Point {
		_ = store.Close()
		return nil, fmt.Errorf("%w: restored point %d does not match backup point %d",
			ErrBackupCorrupt, got, manifest.Point)
	}
	logger.Info("Restore completed", watermill.LogFields{
		"backup_dir": cfg.BackupDir, "root_dir": cfg.RootDir, "point": manifest.Point,
	})
	return store, nil
}

// restoreHooks is the internal fault-injection seam used by crash tests. It is
// nil in production builds.
var restoreHooks struct {
	// afterStageFile is invoked after each staged file is durable, with the
	// logical relative name. Tests may call os.Exit from it to simulate a
	// crash mid-restore.
	afterStageFile func(rel string)
	// afterAllStaged is invoked once every file has been staged and fsynced,
	// immediately before the staged tree is renamed into the target root.
	afterAllStaged func()
}

// readAndValidateBackup reads the manifest and verifies every blob before any
// target file is touched.
func readAndValidateBackup(ctx context.Context, backupDir string) (backupManifest, error) {
	manifestPath := filepath.Join(backupDir, backupManifestName)
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		if os.IsNotExist(err) {
			return backupManifest{}, fmt.Errorf("%w: %s", ErrBackupIncomplete, manifestPath)
		}
		return backupManifest{}, fmt.Errorf("read backup manifest: %w", err)
	}
	frames, _, scanErr := scanFrames(raw)
	if scanErr != nil || len(frames) != 1 || frames[0].Type != frameBackupManifest {
		return backupManifest{}, fmt.Errorf("%w: manifest is not one intact frame", ErrBackupCorrupt)
	}
	manifest, err := decodeBackupManifest(frames[0].Payload)
	if err != nil {
		return backupManifest{}, fmt.Errorf("%w: %v", ErrBackupCorrupt, err)
	}

	// Commit WAL blob: dense commit sequences 1..point, none above the point.
	commitPath := filepath.Join(backupDir, backupCommitLogName)
	commitFrames, err := scanBackupBlob(ctx, commitPath)
	if err != nil {
		return backupManifest{}, err
	}
	commits := make(map[uint64]commitRecord, len(commitFrames))
	committedBatch := make(map[string]commitRecord, len(commitFrames))
	for _, fr := range commitFrames {
		if fr.Type != frameCommit {
			return backupManifest{}, fmt.Errorf("%w: non-commit frame in commit blob", ErrBackupCorrupt)
		}
		rec, err := decodeCommit(fr.Payload)
		if err != nil {
			return backupManifest{}, fmt.Errorf("%w: %v", ErrBackupCorrupt, err)
		}
		if rec.Seq == 0 || rec.Seq > manifest.Point {
			return backupManifest{}, fmt.Errorf("%w: commit seq %d outside point %d",
				ErrBackupCorrupt, rec.Seq, manifest.Point)
		}
		if _, dup := commits[rec.Seq]; dup {
			return backupManifest{}, fmt.Errorf("%w: duplicate commit seq %d", ErrBackupCorrupt, rec.Seq)
		}
		commits[rec.Seq] = rec
		committedBatch[rec.BatchID] = rec
	}
	if uint64(len(commits)) != manifest.Point {
		return backupManifest{}, fmt.Errorf("%w: commit blob has %d records, point is %d",
			ErrBackupCorrupt, len(commits), manifest.Point)
	}
	// Dense 1..point check.
	for seq := uint64(1); seq <= manifest.Point; seq++ {
		if _, ok := commits[seq]; !ok {
			return backupManifest{}, fmt.Errorf("%w: missing commit seq %d", ErrBackupCorrupt, seq)
		}
	}

	for _, tm := range manifest.Topics {
		base := filepath.Join(backupDir, backupTopicsDir, TopicDirName(tm.Topic))
		topicFrames, err := scanBackupBlob(ctx, filepath.Join(base, backupTopicLogName))
		if err != nil {
			return backupManifest{}, err
		}
		for _, fr := range topicFrames {
			switch fr.Type {
			case framePrepare:
				pp, err := decodePrepared(fr.Payload)
				if err != nil {
					return backupManifest{}, fmt.Errorf("%w: %v", ErrBackupCorrupt, err)
				}
				rec, ok := committedBatch[pp.BatchID]
				if !ok || rec.Seq > manifest.Point {
					return backupManifest{}, fmt.Errorf("%w: prepare of uncommitted batch %s in backup",
						ErrBackupCorrupt, pp.BatchID)
				}
				if _, hasPart := findCommitPart(rec, tm.Topic); !hasPart {
					return backupManifest{}, fmt.Errorf("%w: batch %s has no part on topic %q",
						ErrBackupCorrupt, pp.BatchID, tm.Topic)
				}
			case frameTopicRecords:
				recs, err := decodeTopicRecords(fr.Payload)
				if err != nil {
					return backupManifest{}, fmt.Errorf("%w: %v", ErrBackupCorrupt, err)
				}
				for _, r := range recs {
					if r.CommitSeq > manifest.Point || r.TopicSeq > tm.Cursor {
						return backupManifest{}, fmt.Errorf("%w: record beyond backup point on %q",
							ErrBackupCorrupt, tm.Topic)
					}
				}
			case frameGroupState:
				if _, err := decodeGroupState(fr.Payload); err != nil {
					return backupManifest{}, fmt.Errorf("%w: %v", ErrBackupCorrupt, err)
				}
			default:
				return backupManifest{}, fmt.Errorf("%w: unexpected frame type %d in topic blob %q",
					ErrBackupCorrupt, fr.Type, tm.Topic)
			}
		}

		// Retention sidecar must be the exact CRC'd 12-byte layout.
		retData, err := os.ReadFile(filepath.Join(base, backupRetentionName))
		if err != nil {
			return backupManifest{}, fmt.Errorf("read retention sidecar for %q: %w", tm.Topic, err)
		}
		if len(retData) != 12 {
			return backupManifest{}, fmt.Errorf("%w: retention sidecar for %q has invalid length %d",
				ErrBackupCorrupt, tm.Topic, len(retData))
		}
		if crc32.ChecksumIEEE(retData[:8]) != binary.LittleEndian.Uint32(retData[8:12]) {
			return backupManifest{}, fmt.Errorf("%w: retention sidecar CRC mismatch for %q",
				ErrBackupCorrupt, tm.Topic)
		}
		if boundary := binary.LittleEndian.Uint64(retData[:8]); boundary != tm.Boundary {
			return backupManifest{}, fmt.Errorf("%w: retention sidecar %d != manifest boundary %d for %q",
				ErrBackupCorrupt, boundary, tm.Boundary, tm.Topic)
		}

		// Physical floor sidecar must parse and match the manifest floor.
		floorData, err := os.ReadFile(filepath.Join(base, backupFloorName))
		if err != nil {
			return backupManifest{}, fmt.Errorf("read floor sidecar for %q: %w", tm.Topic, err)
		}
		if len(floorData) != 12 {
			return backupManifest{}, fmt.Errorf("%w: floor sidecar for %q has invalid length %d",
				ErrBackupCorrupt, tm.Topic, len(floorData))
		}
		if crc32.ChecksumIEEE(floorData[:8]) != binary.LittleEndian.Uint32(floorData[8:12]) {
			return backupManifest{}, fmt.Errorf("%w: floor sidecar CRC mismatch for %q",
				ErrBackupCorrupt, tm.Topic)
		}
		if floor := binary.LittleEndian.Uint64(floorData[:8]); floor != tm.Floor {
			return backupManifest{}, fmt.Errorf("%w: floor sidecar %d != manifest floor %d for %q",
				ErrBackupCorrupt, floor, tm.Floor, tm.Topic)
		}
	}
	return manifest, nil
}

// scanBackupBlob reads one backup blob and fails on any torn/corrupt tail: a
// completed backup must contain exactly intact frames.
func scanBackupBlob(ctx context.Context, path string) ([]Frame, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read backup blob %q: %w", path, err)
	}
	frames, validEnd, scanErr := scanFrames(data)
	if scanErr != nil || validEnd != int64(len(data)) {
		return nil, fmt.Errorf("%w: blob %q has a torn or corrupt tail", ErrBackupCorrupt, path)
	}
	return frames, nil
}

// prepareRestoreTarget ensures the target root is empty or holds only leftovers
// of an interrupted restore. A successfully restored store (marked) or any
// foreign file makes the call fail rather than destroying data.
func prepareRestoreTarget(root string) error {
	entries, err := os.ReadDir(root)
	if err != nil {
		return fmt.Errorf("inspect restore target %q: %w", root, err)
	}
	if len(entries) == 0 {
		return nil
	}
	for _, e := range entries {
		name := e.Name()
		switch {
		case name == restoreCompleteMarker:
			return fmt.Errorf("%w: %q already contains a completed restore", ErrRestoreTargetNotEmpty, root)
		case strings.HasPrefix(name, restoreStagePrefix):
			// Leftover staging directory from a crashed attempt.
			if err := os.RemoveAll(filepath.Join(root, name)); err != nil {
				return fmt.Errorf("remove stale restore stage %q: %w", name, err)
			}
		case name == "commit.wal", name == backupTopicsDir:
			// Files installed by an interrupted restore before the marker.
			if err := os.RemoveAll(filepath.Join(root, name)); err != nil {
				return fmt.Errorf("remove partial restore file %q: %w", name, err)
			}
		default:
			return fmt.Errorf("%w: foreign entry %q in target", ErrRestoreTargetNotEmpty, name)
		}
	}
	return nil
}

// stageBackupFile copies one validated backup file into the staging tree with
// an fsync before rename semantics equivalent to the live log writer.
func stageBackupFile(ctx context.Context, backupDir, stage, srcRel, dstRel string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	src := filepath.Join(backupDir, filepath.FromSlash(srcRel))
	dst := filepath.Join(stage, filepath.FromSlash(dstRel))
	data, err := os.ReadFile(src)
	if err != nil {
		return fmt.Errorf("read staged source %q: %w", srcRel, err)
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return fmt.Errorf("create stage directory for %q: %w", dstRel, err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".stage-tmp-*")
	if err != nil {
		return fmt.Errorf("create stage temp for %q: %w", dstRel, err)
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return fmt.Errorf("stage write %q: %w", dstRel, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return fmt.Errorf("stage fsync %q: %w", dstRel, err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("stage close %q: %w", dstRel, err)
	}
	if err := os.Rename(tmpName, dst); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("stage rename %q: %w", dstRel, err)
	}
	return syncDir(filepath.Dir(dst))
}

// installStage moves every staged entry into the target root and syncs it.
func installStage(stage, root string) error {
	entries, err := os.ReadDir(stage)
	if err != nil {
		return fmt.Errorf("read staging dir: %w", err)
	}
	for _, e := range entries {
		from := filepath.Join(stage, e.Name())
		to := filepath.Join(root, e.Name())
		if err := os.Rename(from, to); err != nil {
			return fmt.Errorf("install %q: %w", e.Name(), err)
		}
	}
	if err := syncDir(root); err != nil {
		return fmt.Errorf("fsync restore target: %w", err)
	}
	// Nested topic directories also need their directory entries synced.
	topicsRoot := filepath.Join(root, backupTopicsDir)
	if info, statErr := os.Stat(topicsRoot); statErr == nil && info.IsDir() {
		topicEntries, readErr := os.ReadDir(topicsRoot)
		if readErr != nil {
			return fmt.Errorf("read restored topics dir: %w", readErr)
		}
		for _, e := range topicEntries {
			if e.IsDir() {
				if err := syncDir(filepath.Join(topicsRoot, e.Name())); err != nil {
					return err
				}
			}
		}
		if err := syncDir(topicsRoot); err != nil {
			return err
		}
	}
	return nil
}

func writeMarker(root, name string) error {
	path := filepath.Join(root, name)
	tmp, err := os.CreateTemp(root, ".marker-tmp-*")
	if err != nil {
		return fmt.Errorf("create restore marker: %w", err)
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write([]byte("ok\n")); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return syncDir(root)
}
