// Package brokerfake is an in-process stand-in for the two independent message
// queues (RabbitMQ and NATS JetStream) used in tests.
//
// It models the semantics the migration relies on:
//
//   - each FakeBus is fully independent: two instances stand in for the two
//     separate queues in the production environment;
//   - consumer groups: each group name gets its own durable view of the log,
//     like a RabbitMQ durable queue bound per consumer or a JetStream durable
//     consumer. Two groups each receive every message; members sharing a
//     group name compete (the tests use one member per group);
//   - at-least-once delivery: Nack (or subscriber disappearance before Ack)
//     makes the message deliverable again;
//   - in-order redelivery: a Nacked message is retried before any later
//     message in that group's view, so a gap blocks later items of the same
//     customer exactly as a backlog on the real broker would;
//   - durable retention: messages stay until every group has acked them and
//     across subscriber restarts, emulating durable queues / streams.
//
// It intentionally does NOT share any sequence numbering across buses: each
// bus numbers its own broker deliveries, proving the service must rely on the
// envelope's (customer, seq) identity rather than broker delivery tags.
package brokerfake

import (
	"context"
	"errors"
	"sync"

	"github.com/ThreeDotsLabs/watermill/message"

	"github.com/example/notification-service/internal/bus"
)

// ErrBusClosed is returned when publishing to or subscribing on a closed bus.
var ErrBusClosed = errors.New("fake bus is closed")

type errTopicMismatch struct{ want, got string }

func (e errTopicMismatch) Error() string {
	return "fake bus: topic mismatch, want " + e.want + " got " + e.got
}

// storedMsg is the durable broker copy. ackedGroups records which consumer
// groups have settled the message; the broker may only forget it once every
// existing group has acked, so independent durable views do not lose data.
type storedMsg struct {
	uuid        string
	payload     []byte
	metadata    map[string]string
	ackedGroups map[string]bool
}

// inFlight is one delivery handed out but not yet settled.
type inFlight struct {
	msg   *message.Message
	group string
}

// groupState is one durable consumer-group view.
type groupState struct {
	name   string
	ch     chan *message.Message
	ctx    context.Context
	cancel context.CancelFunc
	// cursor: index into the bus log of the next message to consider. Entries
	// already acked by this group are skipped; nacked entries are retried.
	cursor int
}

// FakeBus is one independent fake message queue.
type FakeBus struct {
	origin bus.Origin
	topic  string

	mu            sync.Mutex
	log           []*storedMsg          // durable append-only broker log
	index         map[string]*storedMsg // UUID -> log entry
	active        map[string]inFlight   // "group/uuid" -> in-flight delivery
	groups        map[string]*groupState
	archivedAcked map[string]bool // UUIDs garbage-collected after all groups acked
	closed        bool
	cond          *sync.Cond
	done          chan struct{}
	wg            sync.WaitGroup
}

// New creates an independent fake bus for the given origin and topic.
func New(origin bus.Origin, topic string) *FakeBus {
	f := &FakeBus{
		origin:        origin,
		topic:         topic,
		index:         map[string]*storedMsg{},
		active:        map[string]inFlight{},
		groups:        map[string]*groupState{},
		archivedAcked: map[string]bool{},
		done:          make(chan struct{}),
	}
	f.cond = sync.NewCond(&f.mu)
	return f
}

// Origin implements bus.Bus.
func (f *FakeBus) Origin() bus.Origin { return f.origin }

// Topic implements bus.Bus.
func (f *FakeBus) Topic() string { return f.topic }

// Publish appends a durable broker copy. Two buses publishing "the same"
// notification hold independent copies with independent lifecycle.
func (f *FakeBus) Publish(topic string, messages ...*message.Message) error {
	if topic != f.topic {
		return errTopicMismatch{want: f.topic, got: topic}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return ErrBusClosed
	}
	for _, m := range messages {
		meta := map[string]string{}
		for k, v := range m.Metadata {
			meta[k] = v
		}
		entry := &storedMsg{
			uuid:        m.UUID,
			payload:     append([]byte(nil), m.Payload...),
			metadata:    meta,
			ackedGroups: map[string]bool{},
		}
		f.log = append(f.log, entry)
		f.index[m.UUID] = entry
	}
	f.cond.Broadcast()
	return nil
}

// Subscribe joins (or reconnects as) a consumer group. A resubscription with
// the same group name after the previous subscription context ended behaves
// like a durable reconnect: the group's ack cursor is retained and unacked
// messages are redelivered from where the view stopped.
func (f *FakeBus) Subscribe(ctx context.Context, group string) (<-chan *message.Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil, ErrBusClosed
	}
	if existing, ok := f.groups[group]; ok && existing.ctx.Err() == nil {
		// Additional live member: the fake models one shared queue, so it
		// observes the same channel in competing-consumer fashion.
		return existing.ch, nil
	}
	subCtx, cancel := context.WithCancel(ctx)
	g := &groupState{
		name:   group,
		ch:     make(chan *message.Message),
		ctx:    subCtx,
		cancel: cancel,
	}
	if old, ok := f.groups[group]; ok {
		// Durable reconnect: keep the previous cursor.
		g.cursor = old.cursor
	}
	f.groups[group] = g
	f.wg.Add(1)
	go f.runGroup(g)
	f.cond.Broadcast()
	return g.ch, nil
}

// runGroup serialises delivery to one group, preserving head-of-line order:
// the next log entry is only considered after the current one is settled.
func (f *FakeBus) runGroup(g *groupState) {
	defer f.wg.Done()
	for {
		if g.ctx.Err() != nil {
			return
		}
		entry := f.takeNext(g)
		if entry == nil {
			if !f.sleep(g) {
				return
			}
			continue
		}

		del := message.NewMessage(entry.uuid, append([]byte(nil), entry.payload...))
		for k, v := range entry.metadata {
			del.Metadata[k] = v
		}
		del.Metadata[bus.MetadataOrigin] = string(f.origin)

		f.mu.Lock()
		if f.closed || entry.ackedGroups[g.name] {
			delete(f.active, f.inflightKey(g.name, entry.uuid))
			g.cursor++
			f.cond.Broadcast()
			f.mu.Unlock()
			if f.closed {
				return
			}
			continue
		}
		f.active[f.inflightKey(g.name, entry.uuid)] = inFlight{msg: del, group: g.name}
		f.mu.Unlock()

		select {
		case g.ch <- del:
		case <-g.ctx.Done():
			f.requeue(g.name, entry.uuid)
			return
		}

		// Ack/Nack are mutually exclusive on a Watermill message.
		select {
		case <-del.Acked():
			f.settleAck(g.name, entry.uuid)
		case <-del.Nacked():
			f.requeue(g.name, entry.uuid)
		case <-g.ctx.Done():
			f.requeue(g.name, entry.uuid)
			return
		}
	}
}

// takeNext returns the first log entry this group still needs to handle, or
// nil when it is caught up. Acked entries advance the cursor permanently.
func (f *FakeBus) takeNext(g *groupState) *storedMsg {
	f.mu.Lock()
	defer f.mu.Unlock()
	for g.cursor < len(f.log) {
		entry := f.log[g.cursor]
		if entry.ackedGroups[g.name] {
			g.cursor++
			continue
		}
		if _, busy := f.active[f.inflightKey(g.name, entry.uuid)]; busy {
			return nil
		}
		f.active[f.inflightKey(g.name, entry.uuid)] = inFlight{group: g.name}
		return entry
	}
	return nil
}

// sleep blocks until new work arrives or the group/bus terminates.
func (f *FakeBus) sleep(g *groupState) bool {
	stopWait := make(chan struct{})
	go func() {
		select {
		case <-g.ctx.Done():
			f.cond.Broadcast()
		case <-f.done:
			f.cond.Broadcast()
		case <-stopWait:
		}
	}()
	f.mu.Lock()
	for g.ctx.Err() == nil && g.cursor >= len(f.log) && !f.closed {
		f.cond.Wait()
	}
	f.mu.Unlock()
	close(stopWait)
	return g.ctx.Err() == nil && !f.isClosed()
}

func (f *FakeBus) inflightKey(group, uuid string) string { return group + "/" + uuid }

// settleAck marks the entry acked for this group, advances the cursor and
// drops the broker copy once every group has settled it.
func (f *FakeBus) settleAck(group, uuid string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.active, f.inflightKey(group, uuid))
	entry, ok := f.index[uuid]
	if !ok {
		return
	}
	entry.ackedGroups[group] = true
	if g, ok := f.groups[group]; ok && g.cursor < len(f.log) && f.log[g.cursor].uuid == uuid {
		g.cursor++
	}
	f.gcLogLocked()
	f.cond.Broadcast()
}

// requeue clears the in-flight marker but keeps the group cursor on the same
// entry, so it is redelivered ahead of every later message (head-of-line).
func (f *FakeBus) requeue(group, uuid string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.active, f.inflightKey(group, uuid))
	if g, ok := f.groups[group]; ok {
		for i, entry := range f.log {
			if entry.uuid == uuid {
				if g.cursor > i {
					g.cursor = i
				}
				break
			}
		}
	}
	f.cond.Broadcast()
}

// gcLogLocked truncates log entries every existing group has acked. Entries
// older than the minimum group cursor are reclaimable.
func (f *FakeBus) gcLogLocked() {
	if len(f.groups) == 0 {
		return
	}
	minCursor := -1
	for _, g := range f.groups {
		if minCursor == -1 || g.cursor < minCursor {
			minCursor = g.cursor
		}
	}
	if minCursor <= 0 {
		return
	}
	// Rebuild index entries that remain; acked history is no longer needed
	// for delivery, but Acked() assertions read f.index, so retain entries in
	// a separate acked archive instead of deleting them.
	for i := 0; i < minCursor; i++ {
		entry := f.log[i]
		f.archivedAcked[entry.uuid] = true
		delete(f.index, entry.uuid)
	}
	f.log = append([]*storedMsg(nil), f.log[minCursor:]...)
	for _, g := range f.groups {
		g.cursor -= minCursor
	}
}

// Close stops dispatch; ack records remain available for assertions.
func (f *FakeBus) Close() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	close(f.done)
	for _, g := range f.groups {
		g.cancel()
	}
	f.cond.Broadcast()
	f.mu.Unlock()
	f.wg.Wait()
	return nil
}

// Acked reports whether at least one group has acked uuid on this bus.
func (f *FakeBus) Acked(uuid string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.archivedAcked[uuid] {
		return true
	}
	entry, ok := f.index[uuid]
	if !ok {
		return false
	}
	return len(entry.ackedGroups) > 0
}

// PendingCount returns messages that at least one group still has to handle.
// In-flight deliveries are counted once via the log entry, not separately.
// PendingCount returns messages that at least one group still has to handle.
// With no consumer group attached yet, the whole durable log is pending
// backlog, which matches a queue holding pre-migration messages.
func (f *FakeBus) PendingCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, entry := range f.log {
		if len(f.groups) == 0 {
			n++
			continue
		}
		for group := range f.groups {
			if !entry.ackedGroups[group] {
				n++
				break
			}
		}
	}
	return n
}

// PendingUUIDs returns not-fully-acked message UUIDs in log order.
func (f *FakeBus) PendingUUIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, entry := range f.log {
		if len(f.groups) == 0 {
			out = append(out, entry.uuid)
			continue
		}
		for group := range f.groups {
			if !entry.ackedGroups[group] {
				out = append(out, entry.uuid)
				break
			}
		}
	}
	return out
}

func (f *FakeBus) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}
