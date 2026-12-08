package batchlog

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"

	"github.com/ThreeDotsLabs/watermill"
)

// Volume is the durable storage backing one topic's log (or the global commit
// WAL). Each topic may be backed by a different Volume implementation, and an
// OSVolume is normally a directory on one local disk/volume.
//
// The interface is intentionally small and is also the fault-injection seam:
// tests may wrap an OSVolume and block Append to simulate a stalled disk write
// on a single volume while every other topic keeps working.
//
// Implementations must be safe for concurrent use. Append calls are serialized
// by the Store per topic as well, but implementations should still be safe on
// their own.
type Volume interface {
	// Dir returns the directory that backs this volume.
	Dir() string

	// Append durably appends one complete encoded frame (as produced by
	// encodeFrame) to the volume's active log and returns the frame's start
	// offset. The frame must be fully written and synced before Append returns
	// nil.
	Append(ctx context.Context, frame []byte) (offset int64, err error)

	// Scan reads the log and returns all intact frames plus validEnd, the
	// offset after the last intact frame. A torn/partial tail is reported by
	// scanFrames but does not make Scan return an error; callers truncate or
	// rewrite it away.
	Scan(ctx context.Context) (frames []Frame, validEnd int64, err error)

	// Truncate cuts the log file to exactly size bytes and persists the
	// truncation.
	Truncate(ctx context.Context, size int64) error

	// Rewrite atomically replaces the log contents with the given frames
	// (compaction/recovery). The replacement is durably renamed into place and
	// the directory entry is synced.
	Rewrite(ctx context.Context, frames [][]byte) error

	// LoadRetention returns the persisted per-topic retention boundary. ok is
	// false when no boundary has been stored.
	LoadRetention(ctx context.Context) (throughSeq uint64, ok bool, err error)

	// StoreRetention durably persists the per-topic retention boundary.
	StoreRetention(ctx context.Context, throughSeq uint64) error

	// LoadPhysicalFloor returns the highest sequence that was physically
	// reclaimed by the most recent log rewrite. ok is false when no floor has
	// been recorded (an existing log predates the sidecar, or the log was
	// never compacted). Unlike the operator retention boundary, the floor only
	// ever advances when bytes are actually removed, so messages above it are
	// guaranteed to still exist in the log.
	LoadPhysicalFloor(ctx context.Context) (throughSeq uint64, ok bool, err error)

	// StorePhysicalFloor durably persists the physical reclaim floor.
	StorePhysicalFloor(ctx context.Context, throughSeq uint64) error

	// Close releases file handles.
	Close() error
}

// ErrVolumeClosed is returned by Volume operations after Close.
var ErrVolumeClosed = errors.New("batchlog: volume closed")

// OSVolume is a Volume backed by a directory on the local filesystem. The log
// is a single append-only file (default "log.wal"); Rewrite replaces it
// atomically via a temp file + rename.
type OSVolume struct {
	dir       string
	logName   string
	retName   string
	floorName string
	logger    watermill.LoggerAdapter
	noFsync   bool
	filePerm  os.FileMode

	mu     sync.Mutex
	f      *os.File
	size   int64
	closed bool
}

// OSVolumeOption configures an OSVolume.
type OSVolumeOption func(*OSVolume)

// WithLogName overrides the log file name (default "log.wal").
func WithLogName(name string) OSVolumeOption {
	return func(v *OSVolume) { v.logName = name }
}

// WithRetentionFileName overrides the retention sidecar file name.
func WithRetentionFileName(name string) OSVolumeOption {
	return func(v *OSVolume) { v.retName = name }
}

// WithPhysicalFloorFileName overrides the physical floor sidecar file name.
func WithPhysicalFloorFileName(name string) OSVolumeOption {
	return func(v *OSVolume) { v.floorName = name }
}

// WithoutFsync disables file syncs. It is intended only for benchmarks and
// tests that do not exercise crash durability.
func WithoutFsync() OSVolumeOption {
	return func(v *OSVolume) { v.noFsync = true }
}

// NewOSVolume creates (if needed) and opens the directory backing a volume.
func NewOSVolume(dir string, opts ...OSVolumeOption) (*OSVolume, error) {
	if dir == "" {
		return nil, errors.New("batchlog: volume directory is empty")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create volume dir %q: %w", dir, err)
	}
	v := &OSVolume{
		dir:       dir,
		logName:   "log.wal",
		retName:   "retention.meta",
		floorName: "floor.meta",
		logger:    watermill.NopLogger{},
		filePerm:  0o644,
	}
	for _, opt := range opts {
		opt(v)
	}
	return v, nil
}

// Dir implements Volume.
func (v *OSVolume) Dir() string { return v.dir }

func (v *OSVolume) logPath() string { return filepath.Join(v.dir, v.logName) }

func (v *OSVolume) retentionPath() string { return filepath.Join(v.dir, v.retName) }

func (v *OSVolume) floorPath() string { return filepath.Join(v.dir, v.floorName) }

// openActiveLocked opens (or reopens after a Rewrite) the append handle.
// Caller holds v.mu.
func (v *OSVolume) openActiveLocked() error {
	if v.f != nil {
		return nil
	}
	f, err := os.OpenFile(v.logPath(), os.O_CREATE|os.O_RDWR|os.O_APPEND, v.filePerm)
	if err != nil {
		return fmt.Errorf("open log %q: %w", v.logPath(), err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("stat log %q: %w", v.logPath(), err)
	}
	v.f = f
	v.size = info.Size()
	return nil
}

// Append implements Volume.
func (v *OSVolume) Append(ctx context.Context, frame []byte) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	if v.closed {
		return 0, ErrVolumeClosed
	}
	if err := v.openActiveLocked(); err != nil {
		return 0, err
	}

	offset := v.size
	if err := writeFull(v.f, frame); err != nil {
		return offset, fmt.Errorf("append frame to %q at %d: %w", v.logName, offset, err)
	}
	if !v.noFsync {
		if err := v.f.Sync(); err != nil {
			return offset, fmt.Errorf("fsync log %q: %w", v.logName, err)
		}
	}
	v.size += int64(len(frame))
	return offset, nil
}

func writeFull(f *os.File, b []byte) error {
	for len(b) > 0 {
		n, err := f.Write(b)
		if err != nil {
			return err
		}
		if n <= 0 {
			return errors.New("write returned 0 bytes")
		}
		if n > len(b) {
			n = len(b)
		}
		b = b[n:]
	}
	return nil
}

// Scan implements Volume.
func (v *OSVolume) Scan(ctx context.Context) ([]Frame, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	data, err := os.ReadFile(v.logPath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, nil
		}
		return nil, 0, fmt.Errorf("read log %q: %w", v.logName, err)
	}
	frames, validEnd, scanErr := scanFrames(data)
	if scanErr != nil {
		// A torn/corrupt tail is expected during crash recovery; the Store
		// rewrites/truncates it away. Return the intact frames plus the cause
		// for logging but keep going.
		v.logger.Debug("Log scan found a partial or corrupt tail", watermill.LogFields{
			"log":    v.logName,
			"offset": validEnd,
			"error":  scanErr.Error(),
		})
	}
	return frames, validEnd, nil
}

// Truncate implements Volume.
func (v *OSVolume) Truncate(ctx context.Context, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	if v.closed {
		return ErrVolumeClosed
	}
	if err := v.openActiveLocked(); err != nil {
		return err
	}
	if err := v.f.Truncate(size); err != nil {
		return fmt.Errorf("truncate log %q to %d: %w", v.logName, size, err)
	}
	if !v.noFsync {
		if err := v.f.Sync(); err != nil {
			return fmt.Errorf("fsync truncated log %q: %w", v.logName, err)
		}
	}
	v.size = size
	return nil
}

// Rewrite implements Volume.
func (v *OSVolume) Rewrite(ctx context.Context, frames [][]byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	if v.closed {
		return ErrVolumeClosed
	}

	total := 0
	for _, f := range frames {
		total += len(f)
	}

	tmp, err := os.CreateTemp(v.dir, "."+v.logName+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp log in %q: %w", v.dir, err)
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpName) }

	for _, frame := range frames {
		if err := writeFull(tmp, frame); err != nil {
			_ = tmp.Close()
			cleanup()
			return fmt.Errorf("write compacted log: %w", err)
		}
	}
	if !v.noFsync {
		if err := tmp.Sync(); err != nil {
			_ = tmp.Close()
			cleanup()
			return fmt.Errorf("fsync compacted log: %w", err)
		}
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return fmt.Errorf("close compacted log: %w", err)
	}

	// Drop the old append handle: it refers to the previous inode which the
	// rename is about to replace.
	if v.f != nil {
		_ = v.f.Close()
		v.f = nil
	}

	if err := os.Rename(tmpName, v.logPath()); err != nil {
		cleanup()
		return fmt.Errorf("replace log %q: %w", v.logPath(), err)
	}
	if !v.noFsync {
		if err := syncDir(v.dir); err != nil {
			return fmt.Errorf("fsync volume dir %q: %w", v.dir, err)
		}
	}
	v.size = int64(total)
	return nil
}

// LoadRetention implements Volume.
func (v *OSVolume) LoadRetention(ctx context.Context) (uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	data, err := os.ReadFile(v.retentionPath())
	if err != nil {
		if os.IsNotExist(err) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("read retention %q: %w", v.retName, err)
	}
	if len(data) != 12 {
		return 0, false, fmt.Errorf("retention file %q has invalid length %d", v.retName, len(data))
	}
	seq := binary.LittleEndian.Uint64(data[:8])
	crc := binary.LittleEndian.Uint32(data[8:12])
	if crc32.ChecksumIEEE(data[:8]) != crc {
		return 0, false, errors.New("retention file CRC mismatch")
	}
	return seq, true, nil
}

// StoreRetention implements Volume.
func (v *OSVolume) StoreRetention(ctx context.Context, throughSeq uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var data [12]byte
	binary.LittleEndian.PutUint64(data[:8], throughSeq)
	binary.LittleEndian.PutUint32(data[8:12], crc32.ChecksumIEEE(data[:8]))

	tmp, err := os.CreateTemp(v.dir, "."+v.retName+".tmp-*")
	if err != nil {
		return fmt.Errorf("create retention temp in %q: %w", v.dir, err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data[:]); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write retention: %w", err)
	}
	if !v.noFsync {
		if err := tmp.Sync(); err != nil {
			_ = tmp.Close()
			return fmt.Errorf("fsync retention: %w", err)
		}
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close retention: %w", err)
	}
	if err := os.Rename(tmpName, v.retentionPath()); err != nil {
		return fmt.Errorf("replace retention %q: %w", v.retName, err)
	}
	if !v.noFsync {
		if err := syncDir(v.dir); err != nil {
			return fmt.Errorf("fsync volume dir %q: %w", v.dir, err)
		}
	}
	return nil
}

// LoadPhysicalFloor implements Volume. It shares the 12-byte CRC'd layout of
// the retention sidecar.
func (v *OSVolume) LoadPhysicalFloor(ctx context.Context) (uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	data, err := os.ReadFile(v.floorPath())
	if err != nil {
		if os.IsNotExist(err) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("read physical floor %q: %w", v.floorName, err)
	}
	if len(data) != 12 {
		return 0, false, fmt.Errorf("physical floor file %q has invalid length %d", v.floorName, len(data))
	}
	seq := binary.LittleEndian.Uint64(data[:8])
	crc := binary.LittleEndian.Uint32(data[8:12])
	if crc32.ChecksumIEEE(data[:8]) != crc {
		return 0, false, errors.New("physical floor file CRC mismatch")
	}
	return seq, true, nil
}

// StorePhysicalFloor implements Volume.
func (v *OSVolume) StorePhysicalFloor(ctx context.Context, throughSeq uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var data [12]byte
	binary.LittleEndian.PutUint64(data[:8], throughSeq)
	binary.LittleEndian.PutUint32(data[8:12], crc32.ChecksumIEEE(data[:8]))

	tmp, err := os.CreateTemp(v.dir, "."+v.floorName+".tmp-*")
	if err != nil {
		return fmt.Errorf("create physical floor temp in %q: %w", v.dir, err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data[:]); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write physical floor: %w", err)
	}
	if !v.noFsync {
		if err := tmp.Sync(); err != nil {
			_ = tmp.Close()
			return fmt.Errorf("fsync physical floor: %w", err)
		}
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close physical floor: %w", err)
	}
	if err := os.Rename(tmpName, v.floorPath()); err != nil {
		return fmt.Errorf("replace physical floor %q: %w", v.floorName, err)
	}
	if !v.noFsync {
		if err := syncDir(v.dir); err != nil {
			return fmt.Errorf("fsync volume dir %q: %w", v.dir, err)
		}
	}
	return nil
}

// Close implements Volume.
func (v *OSVolume) Close() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil
	}
	v.closed = true
	if v.f != nil {
		err := v.f.Close()
		v.f = nil
		return err
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// TopicVolume is a convenience constructor for the default per-topic volume
// located at <rootDir>/topics/<encoded topic>.
func TopicVolume(rootDir, topic string, logger watermill.LoggerAdapter) (*OSVolume, error) {
	dir := filepath.Join(rootDir, "topics", TopicDirName(topic))
	v, err := NewOSVolume(dir)
	if err != nil {
		return nil, err
	}
	if logger != nil {
		v.logger = logger.With(watermill.LogFields{"topic": topic})
	}
	return v, nil
}

// TopicDirName maps an arbitrary topic name to a safe, collision-resistant
// directory name.
func TopicDirName(topic string) string {
	escaped := urlPathEscape(topic)
	if escaped == "" || escaped == "." || escaped == ".." {
		escaped = "t-" + sha256Hex(topic)[:16]
	}
	if len(escaped) > 190 {
		escaped = "t-" + sha256Hex(topic)[:32]
	}
	return escaped
}
