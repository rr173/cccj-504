package batchlog

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

// Backup on-disk bundle format (all integers little-endian).
//
// A backup is a directory written exclusively through a BackupSink:
//
//	<backupDir>/
//	  manifest              frameBackupManifest payload wrapped in a standard
//	                        WBL1 frame (magic/version/CRC), written last;
//	  commit.wal.backup     every intact commit frame with seq <= backup point;
//	  topics/<encoded-topic>/
//	    log.wal.backup      intact message/group frames captured at the point,
//	                        followed by one frameGroupState per enabled group;
//	    retention.meta      12-byte CRC'd retention boundary (same layout as the
//	                        live volume sidecar).
//
// Every blob is a sequence of standard WBL1 frames, so torn tails and CRC
// failures are detected with the same scanFrames machinery used by the live
// WALs. The manifest exists only once the sink has been Completed: its
// presence is the durable "this backup is whole" marker. A restore of a
// directory without the manifest (or with any corrupt blob) fails before a
// single file is installed into the target.

const (
	// backupManifestName is the completion marker of a backup directory.
	backupManifestName = "manifest"

	// backupCommitLogName is the filtered global commit WAL blob.
	backupCommitLogName = "commit.wal.backup"

	// backupTopicLogName is a topic's captured log blob.
	backupTopicLogName = "log.wal.backup"

	// backupRetentionName is a topic's persisted retention boundary.
	backupRetentionName = "retention.meta"

	// backupFloorName is a topic's persisted physical reclaim floor.
	backupFloorName = "floor.meta"

	// backupTopicsDir holds the per-topic subdirectories.
	backupTopicsDir = "topics"

	// restoreStagePrefix prefixes the hidden staging directory used while a
	// restore is in progress.
	restoreStagePrefix = ".restore-stage-"

	// frameBackupManifest is the frame type carrying a backup manifest.
	frameBackupManifest byte = 7

	backupFormatVersion byte = 1
)

// backupManifest is the self-describing header of a completed backup. It pins
// the exact commit point and records every topic included in the bundle, so a
// restore never has to guess which blobs belong together.
type backupManifest struct {
	FormatVersion byte
	Point         uint64
	Topics        []backupTopicManifest
}

// backupTopicManifest describes one captured topic volume.
type backupTopicManifest struct {
	Topic    string
	Boundary uint64 // operator retention boundary at capture
	Floor    uint64 // physical reclaim floor at capture
	Cursor   uint64 // highest reserved per-topic sequence at capture
	HasLog   bool   // the topic contributed a log blob (it existed at capture)
}

func encodeBackupManifest(m backupManifest) []byte {
	size := 1 + 8 + 4
	for _, t := range m.Topics {
		size += 4 + len(t.Topic) + 8 + 8 + 8 + 1
	}
	buf := make([]byte, 0, size)
	buf = append(buf, m.FormatVersion)
	buf = appendUint64(buf, m.Point)
	buf = appendUint32(buf, uint32(len(m.Topics)))
	for _, t := range m.Topics {
		buf = appendString(buf, t.Topic)
		buf = appendUint64(buf, t.Boundary)
		buf = appendUint64(buf, t.Floor)
		buf = appendUint64(buf, t.Cursor)
		if t.HasLog {
			buf = append(buf, 1)
		} else {
			buf = append(buf, 0)
		}
	}
	return buf
}

func decodeBackupManifest(payload []byte) (backupManifest, error) {
	r := &byteReader{buf: payload}
	version, err := r.readByte()
	if err != nil {
		return backupManifest{}, fmt.Errorf("decode manifest version: %w", err)
	}
	if version != backupFormatVersion {
		return backupManifest{}, fmt.Errorf("backup manifest format version %d unsupported (want %d)",
			version, backupFormatVersion)
	}
	point, err := r.readUint64()
	if err != nil {
		return backupManifest{}, fmt.Errorf("decode manifest point: %w", err)
	}
	topicCount, err := r.readUint32()
	if err != nil {
		return backupManifest{}, fmt.Errorf("decode manifest topic count: %w", err)
	}
	topics := make([]backupTopicManifest, 0, topicCount)
	for i := uint32(0); i < topicCount; i++ {
		topic, err := r.readString()
		if err != nil {
			return backupManifest{}, fmt.Errorf("decode manifest topic %d: %w", i, err)
		}
		boundary, err := r.readUint64()
		if err != nil {
			return backupManifest{}, fmt.Errorf("decode manifest boundary for %q: %w", topic, err)
		}
		floor, err := r.readUint64()
		if err != nil {
			return backupManifest{}, fmt.Errorf("decode manifest floor for %q: %w", topic, err)
		}
		cursor, err := r.readUint64()
		if err != nil {
			return backupManifest{}, fmt.Errorf("decode manifest cursor for %q: %w", topic, err)
		}
		hasLog, err := r.readByte()
		if err != nil {
			return backupManifest{}, fmt.Errorf("decode manifest has-log for %q: %w", topic, err)
		}
		topics = append(topics, backupTopicManifest{
			Topic:    topic,
			Boundary: boundary,
			Floor:    floor,
			Cursor:   cursor,
			HasLog:   hasLog == 1,
		})
	}
	if r.pos != len(payload) {
		return backupManifest{}, fmt.Errorf("backup manifest has %d trailing bytes", len(payload)-r.pos)
	}
	return backupManifest{FormatVersion: version, Point: point, Topics: topics}, nil
}

// encodeRetentionSidecar renders the 12-byte CRC'd retention boundary used by
// OSVolume (8-byte little-endian sequence + 4-byte CRC-32/IEEE).
func encodeRetentionSidecar(throughSeq uint64) [12]byte {
	var data [12]byte
	binary.LittleEndian.PutUint64(data[:8], throughSeq)
	binary.LittleEndian.PutUint32(data[8:12], crc32.ChecksumIEEE(data[:8]))
	return data
}
