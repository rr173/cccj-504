package batchlog

import (
	"context"
	"fmt"
	"sort"

	"github.com/ThreeDotsLabs/watermill"
)

// CompactReport summarizes a topic compaction.
type CompactReport struct {
	Topic               string
	Boundary            uint64 // operator-configured retention boundary
	ReclaimFloor        uint64 // boundary clamped to the durable commit watermark
	FramesKept          int
	MessagesReclaimed   int
	OrphanFramesDropped int
}

// SetRetentionBoundary declares that all per-topic messages with sequence
// number <= throughSeq have been processed and may be reclaimed by Compact.
//
// The boundary is persisted atomically in the topic volume and survives
// restart. It is per-topic: each topic (and therefore each local volume) can
// have its own boundary.
func (s *Store) SetRetentionBoundary(ctx context.Context, topic string, throughSeq uint64) error {
	if s.closed.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	t, err := s.getTopic(topic)
	if err != nil {
		return err
	}
	if err := t.vol.StoreRetention(ctx, throughSeq); err != nil {
		return fmt.Errorf("persist retention boundary for %q: %w", topic, err)
	}
	t.indexMu.Lock()
	t.boundary = throughSeq
	t.indexMu.Unlock()

	s.logger.Info("Retention boundary set", watermill.LogFields{
		"topic": topic, "through_seq": throughSeq,
	})
	return nil
}

// RetentionBoundary returns the persisted retention boundary for topic.
func (s *Store) RetentionBoundary(topic string) uint64 {
	t, err := s.getTopic(topic)
	if err != nil {
		return 0
	}
	t.indexMu.RLock()
	defer t.indexMu.RUnlock()
	return t.boundary
}

// Compact physically rewrites the topic log, removing the committed prefix up
// to the reclaimable floor.
//
// The effective reclaim floor is the operator-configured retention boundary,
// clamped twice:
//
//   - to the topic's durable commit watermark: a batch whose commit record is
//     not yet durable is never reclaimed even if a concurrent boundary points
//     past its reserved sequences;
//   - to every enabled consumer group's acknowledged safe prefix: a message
//     still owed by any group (including an offline one) cannot be reclaimed.
//     Only the longest contiguous prefix acknowledged by all groups is
//     removable.
//
// Prepare frames of batches still in flight (not yet in the committed map)
// are carried verbatim into the rewritten log, so a concurrent multi-topic
// commit can still finish and recover its data. Consumer group events are
// compacted into one self-describing state frame per group.
//
// Already open snapshots are unaffected because they hold their own immutable
// copies. New snapshots opened after compaction do not read reclaimed
// sequences.
func (s *Store) Compact(ctx context.Context, topic string) (CompactReport, error) {
	if s.closed.Load() {
		return CompactReport{}, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return CompactReport{}, err
	}
	t, err := s.getTopic(topic)
	if err != nil {
		return CompactReport{}, err
	}

	// Serialize against EnableConsumerGroup and other rewrites. Group metadata
	// appends (acks) take groupMu then writeMu, so they wait here rather than
	// deadlocking.
	t.writeMu.Lock()
	defer t.writeMu.Unlock()

	t.indexMu.RLock()
	boundary := t.boundary
	t.indexMu.RUnlock()

	// Never reclaim sequences whose commit is not durably recorded.
	committedWM := s.committedTopicWatermark(topic)
	reclaim := boundary
	if reclaim > committedWM {
		reclaim = committedWM
	}

	// Snapshot every group's durable state and clamp the floor by their safe
	// prefixes. The snapshot taken under groupMu stays stable through the
	// rewrite because any ack that arrives meanwhile blocks on writeMu.
	t.groupMu.Lock()
	groupNames := make([]string, 0, len(t.groups))
	groupStates := make(map[string]*groupState, len(t.groups))
	for name, g := range t.groups {
		groupNames = append(groupNames, name)
		groupStates[name] = g
		if g.watermark < reclaim {
			reclaim = g.watermark
		}
	}
	sort.Strings(groupNames)
	groupFrames := make([][]byte, 0, len(groupNames))
	for _, name := range groupNames {
		groupFrames = append(groupFrames, encodeFrame(frameGroupState, encodeGroupState(groupStates[name])))
	}
	t.groupMu.Unlock()

	frames, _, err := t.vol.Scan(ctx)
	if err != nil {
		return CompactReport{Topic: topic, Boundary: boundary, ReclaimFloor: reclaim},
			fmt.Errorf("scan topic %q for compaction: %w", topic, err)
	}

	// The committed map is read while filtering frames; hold the read lock for
	// the whole (CPU-only) filter loop so concurrent commits cannot mutate
	// the map while it is being accessed.
	s.committedMu.RLock()
	committed := s.committedBatch

	rewrite := make([][]byte, 0, len(frames)+len(groupFrames))
	report := CompactReport{Topic: topic, Boundary: boundary, ReclaimFloor: reclaim}

	for _, fr := range frames {
		switch fr.Type {
		case frameGroupEnable, frameGroupAck, frameGroupState:
			// The group event stream is replaced below by one compact state
			// frame per group.
			continue
		default:
			keptFrames, reclaimed, orphan, err := s.filterTopicFrame(fr, topic, reclaim, committed, true)
			if err != nil {
				s.committedMu.RUnlock()
				return report, fmt.Errorf("filter frame at offset %d in topic %q: %w", fr.Offset, topic, err)
			}
			rewrite = append(rewrite, keptFrames...)
			report.MessagesReclaimed += reclaimed
			report.OrphanFramesDropped += orphan
		}
	}
	s.committedMu.RUnlock()

	// Append compact group state at the tail: group events and message frames
	// never interleave in the rewritten log, and recovery reads group state
	// before rebuilding the index anyway.
	rewrite = append(rewrite, groupFrames...)
	report.FramesKept = len(rewrite)

	if err := t.vol.Rewrite(ctx, rewrite); err != nil {
		return report, fmt.Errorf("rewrite topic log %q: %w", topic, err)
	}

	// Prune the live index to the same floor. Snapshot views are independent
	// copies and keep working.
	t.indexMu.Lock()
	for seq := range t.index {
		if seq <= reclaim {
			delete(t.index, seq)
		}
	}
	t.floor = reclaim
	t.indexMu.Unlock()

	// Durably record how far this rewrite actually reclaimed. On a later
	// reopen the floor, not the potentially larger operator boundary, defines
	// which prefix is physically absent from the log.
	if err := t.vol.StorePhysicalFloor(ctx, reclaim); err != nil {
		return report, fmt.Errorf("persist physical floor for %q: %w", topic, err)
	}

	s.logger.Info("Topic log compacted", watermill.LogFields{
		"topic":              topic,
		"boundary":           boundary,
		"reclaim_floor":      reclaim,
		"groups":             len(groupNames),
		"frames_kept":        report.FramesKept,
		"messages_reclaimed": report.MessagesReclaimed,
	})
	return report, nil
}

// CompactAll compacts every known topic independently. A failure on one topic
// does not prevent the others from being compacted; all errors are joined.
func (s *Store) CompactAll(ctx context.Context) ([]CompactReport, error) {
	names := s.TopicNames()
	reports := make([]CompactReport, 0, len(names))
	var errs []error
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return reports, err
		}
		rep, err := s.Compact(ctx, name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		reports = append(reports, rep)
	}
	return reports, joinErrors(errs)
}

// filterTopicFrame decides what survives a log rewrite for one source frame.
//
// When preserveUncommitted is true (live compaction), prepare frames whose
// batch has no commit record are copied verbatim: they belong to an in-flight
// batch. When false (startup recovery), such orphan frames are dropped.
//
// It returns the encoded frames to write (usually zero or one, possibly one
// canonical frame for a partially reclaimed prepare), the number of
// messages/records reclaimed and the number of orphan frames dropped.
func (s *Store) filterTopicFrame(fr Frame, topic string, reclaim uint64,
	committed map[string]commitRecord, preserveUncommitted bool) (out [][]byte, reclaimed int, orphanDropped int, err error) {

	switch fr.Type {
	case framePrepare:
		pp, err := decodePrepared(fr.Payload)
		if err != nil {
			return nil, 0, 0, err
		}
		rec, isCommitted := committed[pp.BatchID]
		part, hasPart := findCommitPart(rec, topic)

		if !isCommitted || !hasPart {
			if preserveUncommitted {
				return [][]byte{fr.Raw}, 0, 0, nil
			}
			return nil, 0, 1, nil
		}

		count := uint64(len(pp.Messages))
		if count != part.SeqEnd-part.SeqStart+1 {
			return nil, 0, 0, fmt.Errorf("batch %s message count mismatch", pp.BatchID)
		}

		kept := make([]canonicalRecord, 0, count)
		for j, m := range pp.Messages {
			seq := part.SeqStart + uint64(j)
			if seq <= reclaim {
				reclaimed++
				continue
			}
			kept = append(kept, canonicalRecord{
				CommitSeq: rec.Seq,
				TopicSeq:  seq,
				BatchID:   pp.BatchID,
				Message:   m,
			})
		}

		switch {
		case len(kept) == 0:
			return nil, reclaimed, 0, nil
		case len(kept) == len(pp.Messages):
			// Nothing reclaimed from this frame: keep it byte-for-byte.
			return [][]byte{fr.Raw}, reclaimed, 0, nil
		default:
			return [][]byte{encodeFrame(frameTopicRecords, encodeTopicRecords(kept))}, reclaimed, 0, nil
		}

	case frameTopicRecords:
		recs, err := decodeTopicRecords(fr.Payload)
		if err != nil {
			return nil, 0, 0, err
		}
		kept := make([]canonicalRecord, 0, len(recs))
		for _, r := range recs {
			if r.TopicSeq <= reclaim {
				reclaimed++
				continue
			}
			kept = append(kept, r)
		}
		if len(kept) == 0 {
			return nil, reclaimed, 0, nil
		}
		if len(kept) == len(recs) {
			return [][]byte{fr.Raw}, reclaimed, 0, nil
		}
		return [][]byte{encodeFrame(frameTopicRecords, encodeTopicRecords(kept))}, reclaimed, 0, nil

	default:
		return nil, 0, 0, fmt.Errorf("unknown frame type %d", fr.Type)
	}
}

func joinErrors(errs []error) error {
	if len(errs) == 0 {
		return nil
	}
	msg := ""
	for i, e := range errs {
		if i > 0 {
			msg += "; "
		}
		msg += e.Error()
	}
	return fmt.Errorf("batchlog: %d compaction error(s): %s", len(errs), msg)
}
