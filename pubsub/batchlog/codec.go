package batchlog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"sort"

	"github.com/ThreeDotsLabs/watermill/message"
)

// On-disk frame format (all integers little-endian):
//
//	offset  size  field
//	0       4     magic "WBL1" (Watermill Batch Log, format version 1)
//	4       1     format version (currently 1)
//	5       1     frame type (see frame* constants)
//	6       2     flags (reserved, zero)
//	8       4     payload length
//	12      4     CRC-32/IEEE of the payload
//	16      N     payload
//
// A frame is considered intact only when the full header and payload are
// present and the CRC matches. Any trailing bytes that do not form a complete
// frame are a torn tail left by a crash mid-write and are discarded during
// recovery/compaction rewrites.

const (
	frameMagic0 byte = 'W'
	frameMagic1 byte = 'B'
	frameMagic2 byte = 'L'
	frameMagic3 byte = '1'

	frameVersion byte = 1

	frameHeaderSize = 16

	// framePrepare carries one batch's messages for a single topic before the
	// batch has reached its commit point. It is keyed by BatchID.
	framePrepare byte = 1

	// frameCommit is written to the global commit WAL once every participating
	// topic's prepare frame is durable. It is the atomic commit record.
	frameCommit byte = 2

	// frameTopicRecords is a canonical, self-describing topic record produced
	// by compaction/recovery rewrites. Each record carries its final per-topic
	// sequence and the full Watermill message.
	frameTopicRecords byte = 3

	// frameGroupEnable records the durable creation of a consumer group on a
	// topic. It carries the first per-topic sequence the group is responsible
	// for (the first retained committed message at enable time).
	frameGroupEnable byte = 4

	// frameGroupAck records one message acknowledgement made by a consumer
	// group. Acks may land out of order; each frame completes exactly the
	// message with the given per-topic sequence.
	frameGroupAck byte = 5

	// frameGroupState is a compacted, self-describing snapshot of one consumer
	// group's full state, emitted by log rewrites in place of its enable/ack
	// event stream.
	frameGroupState byte = 6
)

// Frame is one decoded on-disk frame. Raw is the complete encoded frame
// (header + payload) and may be copied verbatim into a rewritten log.
type Frame struct {
	Type    byte
	Offset  int64
	Payload []byte
	Raw     []byte
}

var (
	errBadMagic    = errors.New("batchlog: bad frame magic")
	errBadVersion  = errors.New("batchlog: unsupported frame version")
	errCRCMismatch = errors.New("batchlog: frame CRC mismatch")
	errTruncated   = errors.New("batchlog: truncated frame")
)

func encodeFrame(frameType byte, payload []byte) []byte {
	frame := make([]byte, frameHeaderSize+len(payload))
	frame[0] = frameMagic0
	frame[1] = frameMagic1
	frame[2] = frameMagic2
	frame[3] = frameMagic3
	frame[4] = frameVersion
	frame[5] = frameType
	binary.LittleEndian.PutUint16(frame[6:8], 0)
	binary.LittleEndian.PutUint32(frame[8:12], uint32(len(payload)))
	binary.LittleEndian.PutUint32(frame[12:16], crc32.ChecksumIEEE(payload))
	copy(frame[frameHeaderSize:], payload)
	return frame
}

// scanFrames parses intact frames from data. It returns the frames in order
// and validEnd, the byte offset immediately after the last intact frame.
// Bytes from validEnd onwards are a partial/corrupt tail.
func scanFrames(data []byte) (frames []Frame, validEnd int64, err error) {
	pos := 0
	for pos+frameHeaderSize <= len(data) {
		if data[pos] != frameMagic0 || data[pos+1] != frameMagic1 ||
			data[pos+2] != frameMagic2 || data[pos+3] != frameMagic3 {
			return frames, int64(pos), fmt.Errorf("%w at offset %d", errBadMagic, pos)
		}
		if data[pos+4] != frameVersion {
			return frames, int64(pos), fmt.Errorf("%w: %d", errBadVersion, data[pos+4])
		}
		frameType := data[pos+5]
		payloadLen := int(binary.LittleEndian.Uint32(data[pos+8 : pos+12]))
		crc := binary.LittleEndian.Uint32(data[pos+12 : pos+16])

		frameEnd := pos + frameHeaderSize + payloadLen
		if frameEnd > len(data) {
			// Torn frame: the writer died (or was interrupted) before the
			// whole record reached disk.
			return frames, int64(pos), fmt.Errorf("%w at offset %d: need %d bytes, have %d",
				errTruncated, pos, frameHeaderSize+payloadLen, len(data)-pos)
		}

		payload := data[pos+frameHeaderSize : frameEnd]
		if crc32.ChecksumIEEE(payload) != crc {
			return frames, int64(pos), fmt.Errorf("%w at offset %d", errCRCMismatch, pos)
		}

		frames = append(frames, Frame{
			Type:    frameType,
			Offset:  int64(pos),
			Payload: payload,
			Raw:     data[pos:frameEnd],
		})
		pos = frameEnd
	}

	if pos < len(data) {
		// Fewer than a full header remains.
		return frames, int64(pos), fmt.Errorf("%w: trailing %d bytes without header",
			errTruncated, len(data)-pos)
	}
	return frames, int64(pos), nil
}

// ---- bounded binary reader -------------------------------------------------

type byteReader struct {
	buf []byte
	pos int
}

func (r *byteReader) remaining() int { return len(r.buf) - r.pos }

func (r *byteReader) readByte() (byte, error) {
	if r.pos >= len(r.buf) {
		return 0, errTruncated
	}
	b := r.buf[r.pos]
	r.pos++
	return b, nil
}

func (r *byteReader) readUint16() (uint16, error) {
	if r.remaining() < 2 {
		return 0, errTruncated
	}
	v := binary.LittleEndian.Uint16(r.buf[r.pos:])
	r.pos += 2
	return v, nil
}

func (r *byteReader) readUint32() (uint32, error) {
	if r.remaining() < 4 {
		return 0, errTruncated
	}
	v := binary.LittleEndian.Uint32(r.buf[r.pos:])
	r.pos += 4
	return v, nil
}

func (r *byteReader) readUint64() (uint64, error) {
	if r.remaining() < 8 {
		return 0, errTruncated
	}
	v := binary.LittleEndian.Uint64(r.buf[r.pos:])
	r.pos += 8
	return v, nil
}

func (r *byteReader) readBytes() ([]byte, error) {
	n, err := r.readUint32()
	if err != nil {
		return nil, err
	}
	if uint64(n) > uint64(r.remaining()) {
		return nil, errTruncated
	}
	out := make([]byte, n)
	copy(out, r.buf[r.pos:r.pos+int(n)])
	r.pos += int(n)
	return out, nil
}

func (r *byteReader) readString() (string, error) {
	b, err := r.readBytes()
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// ---- Watermill message codec ----------------------------------------------

// encodeMessage encodes the Watermill-relevant parts of a message: UUID,
// metadata (sorted keys for deterministic bytes) and binary payload. The
// ack/nack machinery and context are intentionally not persisted.
func encodeMessage(m *message.Message) []byte {
	metaKeys := make([]string, 0, len(m.Metadata))
	for k := range m.Metadata {
		metaKeys = append(metaKeys, k)
	}
	sort.Strings(metaKeys)

	size := 4 + len(m.UUID) + 4 + 4*len(metaKeys)
	for _, k := range metaKeys {
		size += len(k) + len(m.Metadata[k])
	}
	size += 4 + len(m.Payload)

	buf := make([]byte, 0, size)
	buf = appendString(buf, m.UUID)
	buf = appendUint32(buf, uint32(len(metaKeys)))
	for _, k := range metaKeys {
		buf = appendString(buf, k)
		buf = appendString(buf, m.Metadata[k])
	}
	buf = appendBytes(buf, m.Payload)
	return buf
}

func decodeMessage(r *byteReader) (*message.Message, error) {
	uuid, err := r.readString()
	if err != nil {
		return nil, fmt.Errorf("decode message uuid: %w", err)
	}
	metaCount, err := r.readUint32()
	if err != nil {
		return nil, fmt.Errorf("decode message metadata count: %w", err)
	}
	meta := make(message.Metadata, metaCount)
	for i := uint32(0); i < metaCount; i++ {
		k, err := r.readString()
		if err != nil {
			return nil, fmt.Errorf("decode metadata key: %w", err)
		}
		v, err := r.readString()
		if err != nil {
			return nil, fmt.Errorf("decode metadata value: %w", err)
		}
		meta[k] = v
	}
	payload, err := r.readBytes()
	if err != nil {
		return nil, fmt.Errorf("decode message payload: %w", err)
	}
	msg := message.NewMessage(uuid, payload)
	msg.Metadata = meta
	return msg, nil
}

func appendString(buf []byte, s string) []byte {
	buf = appendUint32(buf, uint32(len(s)))
	return append(buf, s...)
}

func appendBytes(buf, b []byte) []byte {
	buf = appendUint32(buf, uint32(len(b)))
	return append(buf, b...)
}

func appendUint32(buf []byte, v uint32) []byte {
	var tmp [4]byte
	binary.LittleEndian.PutUint32(tmp[:], v)
	return append(buf, tmp[:]...)
}

func appendUint64(buf []byte, v uint64) []byte {
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], v)
	return append(buf, tmp[:]...)
}

// ---- prepare payload -------------------------------------------------------

type preparedPayload struct {
	BatchID  string
	Messages []*message.Message
}

func encodePrepared(batchID string, msgs []*message.Message) []byte {
	buf := make([]byte, 0, 64)
	buf = appendString(buf, batchID)
	buf = appendUint32(buf, uint32(len(msgs)))
	for _, m := range msgs {
		buf = append(buf, encodeMessage(m)...)
	}
	return buf
}

func decodePrepared(payload []byte) (preparedPayload, error) {
	r := &byteReader{buf: payload}
	batchID, err := r.readString()
	if err != nil {
		return preparedPayload{}, fmt.Errorf("decode prepare batch id: %w", err)
	}
	count, err := r.readUint32()
	if err != nil {
		return preparedPayload{}, fmt.Errorf("decode prepare count: %w", err)
	}
	msgs := make([]*message.Message, 0, count)
	for i := uint32(0); i < count; i++ {
		m, err := decodeMessage(r)
		if err != nil {
			return preparedPayload{}, fmt.Errorf("decode prepare message %d: %w", i, err)
		}
		msgs = append(msgs, m)
	}
	if r.pos != len(payload) {
		return preparedPayload{}, fmt.Errorf("prepare payload has %d trailing bytes", len(payload)-r.pos)
	}
	return preparedPayload{BatchID: batchID, Messages: msgs}, nil
}

// ---- commit payload --------------------------------------------------------

type commitPart struct {
	Topic    string
	SeqStart uint64
	SeqEnd   uint64
}

type commitRecord struct {
	Seq     uint64
	BatchID string
	Parts   []commitPart
}

func encodeCommit(rec commitRecord) []byte {
	buf := make([]byte, 0, 128)
	buf = appendUint64(buf, rec.Seq)
	buf = appendString(buf, rec.BatchID)
	buf = appendUint32(buf, uint32(len(rec.Parts)))
	for _, p := range rec.Parts {
		buf = appendString(buf, p.Topic)
		buf = appendUint64(buf, p.SeqStart)
		buf = appendUint64(buf, p.SeqEnd)
	}
	return buf
}

func decodeCommit(payload []byte) (commitRecord, error) {
	r := &byteReader{buf: payload}
	seq, err := r.readUint64()
	if err != nil {
		return commitRecord{}, fmt.Errorf("decode commit seq: %w", err)
	}
	batchID, err := r.readString()
	if err != nil {
		return commitRecord{}, fmt.Errorf("decode commit batch id: %w", err)
	}
	partCount, err := r.readUint32()
	if err != nil {
		return commitRecord{}, fmt.Errorf("decode commit part count: %w", err)
	}
	rec := commitRecord{Seq: seq, BatchID: batchID, Parts: make([]commitPart, 0, partCount)}
	for i := uint32(0); i < partCount; i++ {
		topic, err := r.readString()
		if err != nil {
			return commitRecord{}, fmt.Errorf("decode commit part topic %d: %w", i, err)
		}
		start, err := r.readUint64()
		if err != nil {
			return commitRecord{}, fmt.Errorf("decode commit part start %d: %w", i, err)
		}
		end, err := r.readUint64()
		if err != nil {
			return commitRecord{}, fmt.Errorf("decode commit part end %d: %w", i, err)
		}
		rec.Parts = append(rec.Parts, commitPart{Topic: topic, SeqStart: start, SeqEnd: end})
	}
	if r.pos != len(payload) {
		return commitRecord{}, fmt.Errorf("commit payload has %d trailing bytes", len(payload)-r.pos)
	}
	return rec, nil
}

// ---- canonical topic records (compaction output) --------------------------

type canonicalRecord struct {
	CommitSeq uint64
	TopicSeq  uint64
	BatchID   string
	Message   *message.Message
}

func encodeTopicRecords(records []canonicalRecord) []byte {
	buf := make([]byte, 0, 128)
	buf = appendUint32(buf, uint32(len(records)))
	for _, rec := range records {
		buf = appendUint64(buf, rec.CommitSeq)
		buf = appendUint64(buf, rec.TopicSeq)
		buf = appendString(buf, rec.BatchID)
		buf = append(buf, encodeMessage(rec.Message)...)
	}
	return buf
}

func decodeTopicRecords(payload []byte) ([]canonicalRecord, error) {
	r := &byteReader{buf: payload}
	count, err := r.readUint32()
	if err != nil {
		return nil, fmt.Errorf("decode topic record count: %w", err)
	}
	records := make([]canonicalRecord, 0, count)
	for i := uint32(0); i < count; i++ {
		commitSeq, err := r.readUint64()
		if err != nil {
			return nil, fmt.Errorf("decode record commit seq %d: %w", i, err)
		}
		topicSeq, err := r.readUint64()
		if err != nil {
			return nil, fmt.Errorf("decode record topic seq %d: %w", i, err)
		}
		batchID, err := r.readString()
		if err != nil {
			return nil, fmt.Errorf("decode record batch id %d: %w", i, err)
		}
		msg, err := decodeMessage(r)
		if err != nil {
			return nil, fmt.Errorf("decode record message %d: %w", i, err)
		}
		records = append(records, canonicalRecord{
			CommitSeq: commitSeq,
			TopicSeq:  topicSeq,
			BatchID:   batchID,
			Message:   msg,
		})
	}
	if r.pos != len(payload) {
		return nil, fmt.Errorf("topic records payload has %d trailing bytes", len(payload)-r.pos)
	}
	return records, nil
}

// cloneMessage returns a deep copy of m including an independent payload and
// metadata map.
func cloneMessage(m *message.Message) *message.Message {
	cp := message.NewMessage(m.UUID, append([]byte(nil), m.Payload...))
	if m.Metadata != nil {
		cp.Metadata = make(message.Metadata, len(m.Metadata))
		for k, v := range m.Metadata {
			cp.Metadata[k] = v
		}
	}
	return cp
}

// ---- consumer group event payloads ----------------------------------------
//
// Group metadata shares the topic's framed log (same magic/version/CRC framing)
// so a torn tail is detected and discarded exactly like message frames. Every
// event is one complete frame: a crash mid-write leaves only a torn tail, never
// a half-applied acknowledgement.

type groupEnablePayload struct {
	Group    string
	StartSeq uint64
}

func encodeGroupEnable(group string, startSeq uint64) []byte {
	buf := make([]byte, 0, 32)
	buf = appendString(buf, group)
	buf = appendUint64(buf, startSeq)
	return buf
}

func decodeGroupEnable(payload []byte) (groupEnablePayload, error) {
	r := &byteReader{buf: payload}
	group, err := r.readString()
	if err != nil {
		return groupEnablePayload{}, fmt.Errorf("decode group enable name: %w", err)
	}
	startSeq, err := r.readUint64()
	if err != nil {
		return groupEnablePayload{}, fmt.Errorf("decode group enable start: %w", err)
	}
	if r.pos != len(payload) {
		return groupEnablePayload{}, fmt.Errorf("group enable payload has %d trailing bytes", len(payload)-r.pos)
	}
	return groupEnablePayload{Group: group, StartSeq: startSeq}, nil
}

type groupAckPayload struct {
	Group string
	Seq   uint64
}

func encodeGroupAck(group string, seq uint64) []byte {
	buf := make([]byte, 0, 32)
	buf = appendString(buf, group)
	buf = appendUint64(buf, seq)
	return buf
}

func decodeGroupAck(payload []byte) (groupAckPayload, error) {
	r := &byteReader{buf: payload}
	group, err := r.readString()
	if err != nil {
		return groupAckPayload{}, fmt.Errorf("decode group ack name: %w", err)
	}
	ackSeq, err := r.readUint64()
	if err != nil {
		return groupAckPayload{}, fmt.Errorf("decode group ack seq: %w", err)
	}
	if r.pos != len(payload) {
		return groupAckPayload{}, fmt.Errorf("group ack payload has %d trailing bytes", len(payload)-r.pos)
	}
	return groupAckPayload{Group: group, Seq: ackSeq}, nil
}

// groupStatePayload is the compacted representation of one group's durable
// state. Pending sequences are sorted.
type groupStatePayload struct {
	Group     string
	StartSeq  uint64
	Watermark uint64
	Pending   []uint64
}

func encodeGroupState(g *groupState) []byte {
	pending := make([]uint64, 0, len(g.pending))
	for seq := range g.pending {
		pending = append(pending, seq)
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i] < pending[j] })

	buf := make([]byte, 0, 32+8*len(pending))
	buf = appendString(buf, g.name)
	buf = appendUint64(buf, g.startSeq)
	buf = appendUint64(buf, g.watermark)
	buf = appendUint32(buf, uint32(len(pending)))
	for _, seq := range pending {
		buf = appendUint64(buf, seq)
	}
	return buf
}

func decodeGroupState(payload []byte) (groupStatePayload, error) {
	r := &byteReader{buf: payload}
	group, err := r.readString()
	if err != nil {
		return groupStatePayload{}, fmt.Errorf("decode group state name: %w", err)
	}
	startSeq, err := r.readUint64()
	if err != nil {
		return groupStatePayload{}, fmt.Errorf("decode group state start: %w", err)
	}
	watermark, err := r.readUint64()
	if err != nil {
		return groupStatePayload{}, fmt.Errorf("decode group state watermark: %w", err)
	}
	count, err := r.readUint32()
	if err != nil {
		return groupStatePayload{}, fmt.Errorf("decode group state pending count: %w", err)
	}
	pending := make([]uint64, 0, count)
	for i := uint32(0); i < count; i++ {
		seq, err := r.readUint64()
		if err != nil {
			return groupStatePayload{}, fmt.Errorf("decode group state pending seq %d: %w", i, err)
		}
		pending = append(pending, seq)
	}
	if r.pos != len(payload) {
		return groupStatePayload{}, fmt.Errorf("group state payload has %d trailing bytes", len(payload)-r.pos)
	}
	return groupStatePayload{
		Group: group, StartSeq: startSeq, Watermark: watermark, Pending: pending,
	}, nil
}
