package batchlog

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/ThreeDotsLabs/watermill/message"
)

// ErrSnapshotClosed is returned by snapshot reads after Close.
var ErrSnapshotClosed = errors.New("batchlog: snapshot is closed")

// Snapshot is an immutable, read-only, cross-topic view of a Store fixed at
// one committed point.
//
// A snapshot deep-copies the messages it exposes at open time. Concurrent
// publishes, retention updates and compaction (including physical log
// rewrites) therefore never affect a snapshot: multiple snapshots can be open
// simultaneously at different commit points, and an old snapshot keeps reading
// data that newer compaction has removed from the live log.
type Snapshot struct {
	id        uint64
	point     uint64
	store     *Store
	views     map[string][]*message.Message
	createdAt uint64 // store snapshot counter value

	closeOnce sync.Once
	done      chan struct{}
	closed    atomic.Bool
}

// OpenSnapshot opens a cross-topic snapshot at the current committed point,
// covering every topic currently known to the store.
func (s *Store) OpenSnapshot(ctx context.Context) (*Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.openSnapshot(ctx, s.point.Load(), nil)
}

// OpenSnapshotTopics opens a cross-topic snapshot at the current committed
// point covering only the requested topics. Unknown topics are created as
// empty logs (their volumes are initialized) but contribute no messages.
func (s *Store) OpenSnapshotTopics(ctx context.Context, topics ...string) (*Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.openSnapshot(ctx, s.point.Load(), topics)
}

// OpenSnapshotAt opens a cross-topic snapshot fixed at the given committed
// sequence. point must be a sequence that has already been committed (at most
// CommitPoint). Like every newly opened snapshot, it does not expose ranges
// already removed by per-topic compaction; content of a compacted prefix is
// only available through snapshots that were opened before the compaction.
func (s *Store) OpenSnapshotAt(ctx context.Context, point uint64) (*Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	current := s.point.Load()
	if point > current {
		return nil, fmt.Errorf("batchlog: snapshot point %d is ahead of latest committed point %d", point, current)
	}
	return s.openSnapshot(ctx, point, nil)
}

// OpenSnapshotTopicsAt is OpenSnapshotAt restricted to the requested topics.
func (s *Store) OpenSnapshotTopicsAt(ctx context.Context, point uint64, topics ...string) (*Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	current := s.point.Load()
	if point > current {
		return nil, fmt.Errorf("batchlog: snapshot point %d is ahead of latest committed point %d", point, current)
	}
	return s.openSnapshot(ctx, point, topics)
}

func (s *Store) openSnapshot(ctx context.Context, point uint64, requested []string) (*Snapshot, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}

	snapID := s.snapshotSeq.Add(1)

	var names []string
	if len(requested) > 0 {
		names = append(names, requested...)
	} else {
		s.topicsMu.RLock()
		names = make([]string, 0, len(s.topics))
		for name := range s.topics {
			names = append(names, name)
		}
		s.topicsMu.RUnlock()
		sort.Strings(names)
	}

	snap := &Snapshot{
		id:    snapID,
		point: point,
		store: s,
		views: make(map[string][]*message.Message, len(names)),
		done:  make(chan struct{}),
	}

	for _, topic := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		t, err := s.getTopic(topic)
		if err != nil {
			return nil, fmt.Errorf("open snapshot topic %q: %w", topic, err)
		}

		t.indexMu.RLock()
		// Hide the physically reclaimed prefix (the floor), not the operator
		// boundary: with consumer groups the two may differ because a group can
		// block reclamation beyond its acknowledged prefix.
		floor := t.floor
		entries := make([]*indexedMessage, 0, len(t.index))
		for _, im := range t.index {
			// Fixed at point: only commits up to the snapshot's commit seq.
			if im.commitSeq > point {
				continue
			}
			// New snapshots never expose a prefix that was physically reclaimed.
			if im.topicSeq <= floor {
				continue
			}
			entries = append(entries, im)
		}
		t.indexMu.RUnlock()

		sort.Slice(entries, func(i, j int) bool {
			return entries[i].topicSeq < entries[j].topicSeq
		})

		msgs := make([]*message.Message, 0, len(entries))
		for _, im := range entries {
			msgs = append(msgs, cloneMessage(im.msg))
		}
		snap.views[topic] = msgs
	}

	return snap, nil
}

// ID returns the unique snapshot identifier.
func (sn *Snapshot) ID() uint64 { return sn.id }

// Point returns the global commit sequence this snapshot is fixed at.
func (sn *Snapshot) Point() uint64 { return sn.point }

// Topics returns the topics covered by the snapshot, sorted by name.
func (sn *Snapshot) Topics() []string {
	names := make([]string, 0, len(sn.views))
	for topic := range sn.views {
		names = append(names, topic)
	}
	sort.Strings(names)
	return names
}

// Len returns the number of messages visible for topic in this snapshot.
func (sn *Snapshot) Len(topic string) int {
	if sn.closed.Load() {
		return 0
	}
	return len(sn.views[topic])
}

// Read returns a fresh deep copy of the snapshot's messages for topic in
// per-topic commit order. The returned slice and messages may be modified by
// the caller without affecting the snapshot or the store.
func (sn *Snapshot) Read(topic string) ([]*message.Message, error) {
	if sn.closed.Load() {
		return nil, ErrSnapshotClosed
	}
	msgs, ok := sn.views[topic]
	if !ok {
		return nil, fmt.Errorf("batchlog: snapshot %d does not cover topic %q", sn.id, topic)
	}
	out := make([]*message.Message, len(msgs))
	for i, m := range msgs {
		out[i] = cloneMessage(m)
	}
	return out, nil
}

// ReadChannel streams deep copies of the snapshot's messages for topic in
// commit order. The channel is closed after all messages are sent, when ctx
// is canceled, or when the snapshot is closed.
func (sn *Snapshot) ReadChannel(ctx context.Context, topic string) (<-chan *message.Message, error) {
	if sn.closed.Load() {
		return nil, ErrSnapshotClosed
	}
	msgs, ok := sn.views[topic]
	if !ok {
		return nil, fmt.Errorf("batchlog: snapshot %d does not cover topic %q", sn.id, topic)
	}

	out := make(chan *message.Message, len(msgs))
	go func() {
		defer close(out)
		for _, m := range msgs {
			cp := cloneMessage(m)
			select {
			case out <- cp:
			case <-ctx.Done():
				return
			case <-sn.done:
				return
			}
		}
	}()
	return out, nil
}

// Close releases the snapshot. Its immutable views become garbage once the
// caller drops the Snapshot; the store and its log are unaffected. Idempotent.
func (sn *Snapshot) Close() error {
	sn.closeOnce.Do(func() {
		sn.closed.Store(true)
		close(sn.done)
		// The views map and its slices are never mutated after the snapshot
		// is opened, so concurrent Read/ReadChannel calls stay safe; the
		// whole snapshot (including its deep-copied messages) is reclaimed by
		// the GC once the caller releases it.
	})
	return nil
}
