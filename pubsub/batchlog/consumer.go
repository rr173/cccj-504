package batchlog

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
)

// Consumer group errors.
var (
	// ErrGroupNotFound is returned when a session is opened (or a delivery
	// acked/abandoned) for a consumer group that was never enabled on the
	// topic.
	ErrGroupNotFound = errors.New("batchlog: consumer group not found")

	// ErrGroupAlreadyEnabled is returned when enabling a consumer group that
	// already exists on the topic.
	ErrGroupAlreadyEnabled = errors.New("batchlog: consumer group already enabled")

	// ErrDeliveryInvalid is returned when a delivery is acknowledged or
	// abandoned more than once, or after it has been superseded by another
	// delivery of the same message (the original worker lost ownership).
	ErrDeliveryInvalid = errors.New("batchlog: delivery is no longer valid")

	// ErrSessionClosed is returned by Claim on a closed session.
	ErrSessionClosed = errors.New("batchlog: consumer session is closed")
)

// ConsumerGroupInfo is a point-in-time view of one consumer group's durable
// progress on a topic.
type ConsumerGroupInfo struct {
	Topic string
	Group string
	// StartSeq is the first per-topic sequence the group is responsible for.
	StartSeq uint64
	// Watermark is the highest sequence whose whole prefix from StartSeq has
	// been acknowledged durably.
	Watermark uint64
	// PendingAcks are acknowledged sequences above Watermark (out-of-order
	// acks), sorted.
	PendingAcks []uint64
	// InFlight is the number of messages currently delivered but not yet
	// acknowledged or abandoned within this process.
	InFlight int
}

// EnableConsumerGroup durably enables a persistent consumer group on a topic.
//
// The group starts at the first committed message still retained for the topic
// at the moment of the call (the current physical reclaim floor plus one); if
// no such message exists yet, it starts at the next sequence to be committed
// and therefore receives every later commit. All messages committed after
// enabling are delivered as well.
//
// Enabling is serialized with compaction on the same topic: whichever
// operation takes the topic lock first defines the ordering, and the group's
// start sequence always matches the reclaim boundary that was in effect when
// the enable frame was made durable.
//
// A group is per topic: the same group name on another topic is an
// independent group and processes that topic's messages separately. Different
// group names on one topic each receive the full topic independently.
func (s *Store) EnableConsumerGroup(ctx context.Context, topic, group string) error {
	if s.closed.Load() {
		return ErrClosed
	}
	if group == "" {
		return errors.New("batchlog: consumer group name is empty")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	t, err := s.getTopic(topic)
	if err != nil {
		return err
	}

	// Serialize against compaction and other enables: both the durable frame
	// and the observed reclaim floor must belong to one ordering.
	t.writeMu.Lock()
	defer t.writeMu.Unlock()

	t.groupMu.Lock()
	if _, exists := t.groups[group]; exists {
		t.groupMu.Unlock()
		return fmt.Errorf("%w: topic %q group %q", ErrGroupAlreadyEnabled, topic, group)
	}

	// The group starts immediately after the current physical reclaim floor:
	// every retained committed message has seq > floor, so floor+1 is the
	// first retained message. On a fresh topic the index is empty and the
	// group simply waits for future commits (whose sequences also begin above
	// the floor). Taking writeMu serialized this read against compaction.
	t.indexMu.RLock()
	startSeq := t.floor + 1
	t.indexMu.RUnlock()

	frame := encodeFrame(frameGroupEnable, encodeGroupEnable(group, startSeq))
	t.groupMu.Unlock()

	if _, err := t.vol.Append(ctx, frame); err != nil {
		return fmt.Errorf("persist consumer group %q on topic %q: %w", group, topic, err)
	}

	t.groupMu.Lock()
	// A concurrent enable with the same name cannot win the race without also
	// taking writeMu, which we hold; re-check defensively.
	if _, exists := t.groups[group]; !exists {
		g := t.getOrCreateGroupLocked(group)
		g.startSeq = startSeq
		g.watermark = startSeq - 1
	}
	t.wake.Broadcast()
	t.groupMu.Unlock()

	s.logger.Info("Consumer group enabled", watermill.LogFields{
		"topic": topic, "group": group, "start_seq": startSeq,
	})
	return nil
}

// ConsumerGroupInfos returns progress information for every group enabled on
// topic, sorted by group name.
func (s *Store) ConsumerGroupInfos(topic string) ([]ConsumerGroupInfo, error) {
	t, err := s.getTopic(topic)
	if err != nil {
		return nil, err
	}
	t.groupMu.Lock()
	defer t.groupMu.Unlock()

	names := make([]string, 0, len(t.groups))
	for name := range t.groups {
		names = append(names, name)
	}
	sortStrings(names)

	infos := make([]ConsumerGroupInfo, 0, len(names))
	for _, name := range names {
		g := t.groups[name]
		pending := make([]uint64, 0, len(g.pending))
		for seq := range g.pending {
			pending = append(pending, seq)
		}
		sortU64(pending)
		infos = append(infos, ConsumerGroupInfo{
			Topic:       topic,
			Group:       name,
			StartSeq:    g.startSeq,
			Watermark:   g.watermark,
			PendingAcks: pending,
			InFlight:    len(g.inFlight),
		})
	}
	return infos, nil
}

// ReclaimFloor returns the highest per-topic sequence that is currently
// eligible for physical reclamation: the operator retention boundary clamped
// to the durable commit watermark and every enabled group's acknowledged safe
// prefix.
func (s *Store) ReclaimFloor(topic string) (uint64, error) {
	t, err := s.getTopic(topic)
	if err != nil {
		return 0, err
	}
	t.indexMu.RLock()
	floor := t.boundary
	t.indexMu.RUnlock()

	t.groupMu.Lock()
	for _, g := range t.groups {
		if g.watermark < floor {
			floor = g.watermark
		}
	}
	t.groupMu.Unlock()

	if committedWM := s.committedTopicWatermark(topic); floor > committedWM {
		floor = committedWM
	}
	return floor, nil
}

// ConsumerSession is one worker's handle to a consumer group on a topic.
//
// Multiple sessions of the same group may be open at once (including across
// goroutines). Each message has at most one confirmable delivery within the
// group at any time. Sessions do not persist: closing a session (or the
// process) releases every unacknowledged delivery back to the group, where any
// remaining or future session can claim it.
type ConsumerSession struct {
	store *Store
	topic string
	group string

	topicState *topicState
	groupState *groupState

	// epochs records every delivery epoch this session still owns, mapping
	// epoch -> seq. It lets Close release exactly this session's leases.
	epochs map[uint64]uint64

	closed    atomic.Bool
	closeOnce sync.Once
}

// OpenConsumerSession opens a worker session for an enabled group on a topic.
func (s *Store) OpenConsumerSession(ctx context.Context, topic, group string) (*ConsumerSession, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t, err := s.getTopic(topic)
	if err != nil {
		return nil, err
	}

	t.groupMu.Lock()
	defer t.groupMu.Unlock()
	g, ok := t.groups[group]
	if !ok {
		return nil, fmt.Errorf("%w: topic %q group %q", ErrGroupNotFound, topic, group)
	}
	if g.closed {
		return nil, ErrClosed
	}
	sess := &ConsumerSession{
		store:      s,
		topic:      topic,
		group:      group,
		topicState: t,
		groupState: g,
		epochs:     make(map[uint64]uint64),
	}
	g.sessions[sess] = struct{}{}
	return sess, nil
}

// Topic returns the session's topic.
func (sess *ConsumerSession) Topic() string { return sess.topic }

// Group returns the session's group name.
func (sess *ConsumerSession) Group() string { return sess.group }

// Claim blocks until a message is available for the group and returns its
// exclusive delivery. Messages already delivered to another live session of
// the group, and messages already acknowledged, are skipped. Newly committed
// messages wake pending Claim calls.
//
// Claim returns ctx.Err when the context is canceled, ErrSessionClosed when
// the session (or store) is closed, and ErrClosed after the store shuts down.
func (sess *ConsumerSession) Claim(ctx context.Context) (*Delivery, error) {
	t := sess.topicState
	g := sess.groupState

	// Wake the cond when the context expires so a blocked Claim unblocks even
	// without store activity.
	stopWait := context.AfterFunc(ctx, func() {
		t.groupMu.Lock()
		t.wake.Broadcast()
		t.groupMu.Unlock()
	})
	defer stopWait()

	t.groupMu.Lock()
	defer t.groupMu.Unlock()

	for {
		if sess.closed.Load() {
			return nil, ErrSessionClosed
		}
		if g.closed || sess.store.closed.Load() {
			return nil, ErrClosed
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		if d, ok := sess.tryClaimLocked(); ok {
			return d, nil
		}
		t.wake.Wait()
	}
}

// tryClaimLocked finds the lowest deliverable sequence and reserves it.
// Caller holds groupMu.
func (sess *ConsumerSession) tryClaimLocked() (*Delivery, bool) {
	t := sess.topicState
	g := sess.groupState

	t.indexMu.RLock()
	defer t.indexMu.RUnlock()

	// Delivered (unacknowledged) sequences are reserved across all sessions of
	// the group: one confirmable delivery at a time.
	delivered := make(map[uint64]struct{}, len(g.inFlight))
	for _, seq := range g.inFlight {
		delivered[seq] = struct{}{}
	}

	candidates := make([]uint64, 0)
	for seq := range t.index {
		// The group's responsibility starts at its durable start sequence;
		// earlier retained messages were never delivered to this group.
		if seq < g.startSeq {
			continue
		}
		if seq <= g.watermark {
			continue
		}
		if _, acked := g.pending[seq]; acked {
			continue
		}
		if _, out := delivered[seq]; out {
			continue
		}
		// Defensive: never hand out a message below the physical floor.
		if seq <= t.floor {
			continue
		}
		candidates = append(candidates, seq)
	}
	if len(candidates) == 0 {
		return nil, false
	}
	sortU64(candidates)
	seq := candidates[0]

	g.nextEpoch++
	epoch := g.nextEpoch
	g.inFlight[epoch] = seq
	sess.epochs[epoch] = seq

	im := t.index[seq]
	d := &Delivery{
		session: sess,
		topic:   t.name,
		group:   g.name,
		seq:     seq,
		epoch:   epoch,
		msg:     cloneMessage(im.msg),
	}
	return d, true
}

// Close releases every delivery still held by this session back to the
// group. The deliveries become claimable by other sessions immediately.
// Idempotent.
func (sess *ConsumerSession) Close() error {
	sess.closeOnce.Do(func() {
		sess.closed.Store(true)
		t := sess.topicState
		g := sess.groupState

		t.groupMu.Lock()
		delete(g.sessions, sess)
		// Wait for any ack append this session started: it owns the lease
		// until its own frame either succeeds (removing the entry itself) or
		// fails (leaving it releasable here). Releasing early would let another
		// worker redeliver and confirm a message our ack may still persist.
		for g.acking > 0 {
			t.wake.Wait()
		}
		// Release exactly this session's remaining leases.
		for epoch := range sess.epochs {
			if _, ok := g.inFlight[epoch]; ok {
				delete(g.inFlight, epoch)
			}
		}
		sess.epochs = map[uint64]uint64{}
		t.wake.Broadcast()
		t.groupMu.Unlock()
	})
	return nil
}

// Delivery is one exclusive delivery of a message to a consumer session.
//
// A delivery is a lease: Ack makes the acknowledgement durable, Abandon (or
// session/process close) releases it for redelivery. A redelivered message
// gets a new delivery with a new epoch, and the stale delivery can no longer
// acknowledge it.
type Delivery struct {
	session *ConsumerSession
	topic   string
	group   string
	seq     uint64
	epoch   uint64
	msg     *message.Message

	done atomic.Bool
}

// Seq returns the per-topic sequence of the delivered message. Acknowledgement
// is keyed by this sequence, so two records sharing a Watermill UUID are
// distinct messages and are confirmed independently.
func (d *Delivery) Seq() uint64 { return d.seq }

// Topic returns the delivery's topic.
func (d *Delivery) Topic() string { return d.topic }

// Group returns the group the delivery belongs to.
func (d *Delivery) Group() string { return d.group }

// Message returns a deep copy of the delivered message, safe for the caller
// to retain and modify after the delivery is completed.
func (d *Delivery) Message() *message.Message { return cloneMessage(d.msg) }

// Ack durably acknowledges the delivered message.
//
// The acknowledgement is written as one complete framed record to the topic
// log and fsynced before Ack returns nil; after that the message is never
// redelivered to the group, including across process restarts. Acks are
// keyed by per-topic sequence, so out-of-order acks complete exactly their own
// messages and duplicate UUIDs do not collide.
//
// A stale delivery (its message was abandoned and redelivered to another
// worker) fails with ErrDeliveryInvalid and cannot confirm the newer
// delivery.
func (d *Delivery) Ack(ctx context.Context) error {
	if !d.done.CompareAndSwap(false, true) {
		return ErrDeliveryInvalid
	}
	sess := d.session
	t := sess.topicState
	g := sess.groupState

	if err := ctx.Err(); err != nil {
		d.done.Store(false)
		return err
	}

	// Phase 1 — validate ownership and pin the in-flight entry so an Abandon
	// racing the disk write cannot release (and let another worker confirm)
	// the same message while our frame is being appended.
	t.groupMu.Lock()
	seq, ok := g.inFlight[d.epoch]
	if !ok || seq != d.seq {
		t.groupMu.Unlock()
		d.done.Store(false)
		return fmt.Errorf("%w: topic %q group %q seq %d", ErrDeliveryInvalid, d.topic, d.group, d.seq)
	}
	g.acking++
	t.groupMu.Unlock()

	frame := encodeFrame(frameGroupAck, encodeGroupAck(g.name, d.seq))

	// Lock order groupMu -> writeMu is established by taking writeMu only
	// while groupMu is not held; a concurrent compaction holds writeMu and we
	// simply wait for it here.
	appendErr := func() error {
		t.writeMu.Lock()
		defer t.writeMu.Unlock()
		_, err := t.vol.Append(ctx, frame)
		return err
	}()

	t.groupMu.Lock()
	g.acking--
	if appendErr != nil {
		// Nothing durable was written (or the frame was torn and will be
		// discarded on recovery): the message stays in flight and keeps its
		// redelivery rights. Allow the caller to retry or abandon.
		if g.acking == 0 {
			t.wake.Broadcast()
		}
		t.groupMu.Unlock()
		d.done.Store(false)
		return fmt.Errorf("persist ack for topic %q group %q seq %d: %w", d.topic, d.group, d.seq, appendErr)
	}

	// Durable acknowledgement: advance group progress and release the lease.
	applyAckLocked(g, d.seq)
	delete(g.inFlight, d.epoch)
	delete(sess.epochs, d.epoch)
	t.wake.Broadcast()
	t.groupMu.Unlock()
	return nil
}

// Abandon releases the delivery without acknowledging it. The message becomes
// eligible for redelivery to any session of the group, including this one.
//
// If an Ack on this delivery is concurrently writing its durable frame,
// Abandon waits for that write to finish: an acknowledged message is not
// released, and a failed ack leaves the delivery releasable afterwards. A
// stale or already completed delivery returns ErrDeliveryInvalid.
func (d *Delivery) Abandon(ctx context.Context) error {
	if !d.done.CompareAndSwap(false, true) {
		return ErrDeliveryInvalid
	}
	t := d.session.topicState
	g := d.session.groupState

	t.groupMu.Lock()
	for g.acking > 0 {
		// Wait without holding any disk lock; the ack broadcasts when done.
		t.wake.Wait()
	}
	seq, ok := g.inFlight[d.epoch]
	if !ok || seq != d.seq {
		t.groupMu.Unlock()
		return fmt.Errorf("%w: topic %q group %q seq %d", ErrDeliveryInvalid, d.topic, d.group, d.seq)
	}
	delete(g.inFlight, d.epoch)
	delete(d.session.epochs, d.epoch)
	t.wake.Broadcast()
	t.groupMu.Unlock()
	return nil
}

func sortU64(s []uint64) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j-1] > s[j]; j-- {
			s[j-1], s[j] = s[j], s[j-1]
		}
	}
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j-1] > s[j]; j-- {
			s[j-1], s[j] = s[j], s[j-1]
		}
	}
}
