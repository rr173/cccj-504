package batchlog

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
)

// ErrClosed is returned by operations on a closed Store.
var ErrClosed = errors.New("batchlog: store is closed")

// ErrEmptyBatch is returned when a Batch has no entries.
var ErrEmptyBatch = errors.New("batchlog: batch has no entries")

// Config configures a Store.
type Config struct {
	// RootDir is the local directory holding the global commit WAL
	// (commit.wal) and, for topics without an explicit TopicDir or Volume,
	// the per-topic logs under RootDir/topics/<encoded-topic>/.
	//
	// RootDir may live on its own volume; the commit WAL is small metadata.
	RootDir string

	// TopicDirs maps a topic name to the directory (potentially a different
	// local volume/mount) that stores that topic's message log.
	//
	// Topics not listed here use RootDir/topics/<encoded topic>.
	TopicDirs map[string]string

	// Volumes maps a topic name to a fully custom Volume. It takes precedence
	// over TopicDirs and the default directory. This is the extension/fault
	// injection seam used to simulate a stalled or slow topic volume.
	Volumes map[string]Volume

	// CommitVolume optionally replaces the volume used for the global commit
	// WAL. Defaults to an OSVolume on RootDir with log file "commit.wal".
	CommitVolume Volume

	// Logger used for diagnostics. Nil uses watermill.NopLogger.
	Logger watermill.LoggerAdapter
}

// Entry is one message in a Batch, addressed to a topic.
type Entry struct {
	Topic   string
	Message *message.Message
}

// Batch is an atomic multi-topic publish unit. All entries are committed at a
// single commit point: after PublishBatch returns nil, every entry is
// persistently readable through snapshots at the returned Commit point.
type Batch struct {
	// ID optionally sets the batch identifier (a Watermill UUID is generated
	// when empty). The ID is used as the correlation key between per-topic
	// prepare frames and the global commit record.
	ID string

	// Entries are the batch's messages. Multiple entries may target the same
	// topic; they receive a contiguous per-topic sequence range in commit
	// order. Entries are grouped by topic and the groups are committed in
	// sorted topic order.
	Entries []Entry
}

// TopicCommit describes the per-topic sequence range assigned to a committed
// batch part.
type TopicCommit struct {
	Topic        string
	SeqStart     uint64
	SeqEnd       uint64
	MessageCount int
}

// Commit is the durable commit point of a Batch.
type Commit struct {
	// Seq is the monotonic global commit sequence (the snapshot point).
	Seq uint64
	// BatchID is the batch identifier.
	BatchID string
	// Parts describes each topic's assigned per-topic sequence range.
	Parts []TopicCommit
}

type indexedMessage struct {
	commitSeq uint64
	topicSeq  uint64
	batchID   string
	msg       *message.Message
}

type topicState struct {
	name string
	vol  Volume

	// writeMu serializes log appends and log rewrites (compaction/recovery).
	// A stalled volume Append holds this lock for its topic only; other
	// topics have their own lock.
	writeMu sync.Mutex

	// indexMu guards cursor, boundary, floor and the in-memory committed
	// index. It is never held across disk I/O.
	indexMu  sync.RWMutex
	cursor   uint64 // highest per-topic sequence reserved/committed
	boundary uint64 // persisted operator retention boundary (seqs <= boundary reclaimable)
	floor    uint64 // highest seq physically reclaimable (boundary clamped by
	// the commit watermark and every enabled group's safe prefix)
	index map[uint64]*indexedMessage

	// groupMu guards the consumer group registry and, transitively, every
	// group's watermark/pending/delivery bookkeeping. Lock order is always
	// groupMu -> writeMu (never the reverse), so appending an acknowledgement
	// never deadlocks against a compaction that holds writeMu.
	groupMu sync.Mutex
	groups  map[string]*groupState

	// wake is broadcast whenever new committed messages, an acknowledgement
	// or an abandonment may unblock a Claim call. Sessions wait on it with
	// groupMu held.
	wake *sync.Cond
}

// groupState is the in-memory, per-(topic, group) consumer group state. The
// durable source of truth is the topic log's frameGroupEnable/frameGroupAck
// event stream (or a compacted frameGroupState after a rewrite).
type groupState struct {
	name     string
	startSeq uint64 // first seq the group is responsible for

	// watermark is the highest seq such that every seq in
	// [startSeq, watermark] has been acknowledged. Pending holds acknowledged
	// sequences above the watermark (out-of-order acks).
	watermark uint64
	pending   map[uint64]struct{}

	// inFlight maps an in-process delivery epoch to the delivered seq. A seq
	// present here has exactly one confirmable delivery in the group.
	inFlight  map[uint64]uint64
	nextEpoch uint64

	acking   int  // >0 while a durable ack append holds writeMu; Abandon waits
	closed   bool // set by Store.Close so waiting Claims wake up and fail
	sessions map[*ConsumerSession]struct{}
}

// Store is a locally persistent, multi-topic atomic batch log.
//
// A Store is safe for concurrent use. A zero Store is not usable; create one
// with Open.
type Store struct {
	cfg    Config
	logger watermill.LoggerAdapter

	commitVol Volume

	// commitMu serializes commit-point assignment and commit WAL appends.
	commitMu sync.Mutex

	// committedMu guards commits and committedBatch.
	committedMu    sync.RWMutex
	commits        []commitRecord
	committedBatch map[string]commitRecord
	nextCommitSeq  uint64

	// point is the latest durable commit sequence whose index publication is
	// complete. Snapshots are fixed at this point.
	point atomic.Uint64

	snapshotSeq atomic.Uint64

	topicsMu sync.RWMutex
	topics   map[string]*topicState

	closed atomic.Bool
}

// Open opens (or creates) the store at cfg.RootDir and recovers the WAL after
// a crash. A partially written final record is truncated/ignored; batches
// without a complete commit record never appear in any topic.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if cfg.RootDir == "" && cfg.CommitVolume == nil {
		return nil, errors.New("batchlog: Config.RootDir is required")
	}
	logger := cfg.Logger
	if logger == nil {
		logger = watermill.NopLogger{}
	}
	logger = logger.With(watermill.LogFields{"component": "batchlog"})

	s := &Store{
		cfg:            cfg,
		logger:         logger,
		committedBatch: make(map[string]commitRecord),
		topics:         make(map[string]*topicState),
	}

	if cfg.CommitVolume != nil {
		s.commitVol = cfg.CommitVolume
	} else {
		vol, err := NewOSVolume(cfg.RootDir, WithLogName("commit.wal"), WithRetentionFileName("commit.retention"))
		if err != nil {
			return nil, err
		}
		vol.logger = logger.With(watermill.LogFields{"log": "commit.wal"})
		s.commitVol = vol
	}

	if err := s.recoverCommitLog(ctx); err != nil {
		return nil, fmt.Errorf("recover commit WAL: %w", err)
	}

	// Discover topics that must be recovered: explicitly configured volumes,
	// every topic referenced by a committed batch, and every default-layout
	// topic directory left on disk (a topic may contain consumer group state
	// without any retained committed message).
	names := make(map[string]struct{})
	for topic := range cfg.TopicDirs {
		names[topic] = struct{}{}
	}
	for topic := range cfg.Volumes {
		names[topic] = struct{}{}
	}
	s.committedMu.RLock()
	for _, rec := range s.commits {
		for _, p := range rec.Parts {
			names[p.Topic] = struct{}{}
		}
	}
	s.committedMu.RUnlock()
	for _, topic := range s.discoverDefaultTopics() {
		names[topic] = struct{}{}
	}

	for topic := range names {
		t, err := s.getTopic(topic)
		if err != nil {
			return nil, fmt.Errorf("open topic %q: %w", topic, err)
		}
		if err := s.recoverTopic(ctx, t); err != nil {
			return nil, fmt.Errorf("recover topic %q: %w", topic, err)
		}
	}

	s.logger.Info("Batch log opened", watermill.LogFields{
		"root_dir":   cfg.RootDir,
		"commits":    len(s.commits),
		"commit_seq": s.point.Load(),
		"topics":     len(s.topics),
	})
	return s, nil
}

// recoverCommitLog replays the global commit WAL. A torn tail is dropped by
// rewriting the log with only intact frames.
func (s *Store) recoverCommitLog(ctx context.Context) error {
	frames, _, err := s.commitVol.Scan(ctx)
	if err != nil {
		return err
	}

	good := make([][]byte, 0, len(frames))
	for _, fr := range frames {
		if fr.Type != frameCommit {
			s.logger.Error("Unexpected frame type in commit WAL", nil, watermill.LogFields{
				"type": fr.Type, "offset": fr.Offset,
			})
			continue
		}
		rec, err := decodeCommit(fr.Payload)
		if err != nil {
			return fmt.Errorf("decode commit frame at %d: %w", fr.Offset, err)
		}
		if rec.Seq > s.nextCommitSeq {
			s.nextCommitSeq = rec.Seq
		}
		s.commits = append(s.commits, rec)
		s.committedBatch[rec.BatchID] = rec
		good = append(good, fr.Raw)
	}

	// Rewrite to remove any partial/corrupt tail and normalize the file.
	if err := s.commitVol.Rewrite(ctx, good); err != nil {
		return fmt.Errorf("normalize commit WAL: %w", err)
	}
	if s.nextCommitSeq > 0 {
		s.point.Store(s.nextCommitSeq)
	}
	return nil
}

// recoverTopic rebuilds the in-memory committed index and consumer group
// states for one topic and rewrites its log so that torn tails, orphaned
// (never committed) prepare frames and the reclaimed retention prefix are
// removed.
func (s *Store) recoverTopic(ctx context.Context, t *topicState) error {
	if seq, ok, err := t.vol.LoadRetention(ctx); err != nil {
		return fmt.Errorf("load retention: %w", err)
	} else if ok {
		t.indexMu.Lock()
		t.boundary = seq
		t.indexMu.Unlock()
	}

	// The physical floor records how far the last log rewrite actually
	// reclaimed. The operator boundary may be ahead of it (a boundary was
	// configured but Compact has not run yet), and recovery must never treat
	// such a merely configured prefix as gone: its bytes are still in the log.
	// Logs written before the floor sidecar existed fall back to the boundary,
	// matching their historical behavior (a reopen always normalized them).
	physicalFloor, floorKnown, err := t.vol.LoadPhysicalFloor(ctx)
	if err != nil {
		return fmt.Errorf("load physical floor: %w", err)
	}
	t.indexMu.Lock()
	if floorKnown {
		t.floor = physicalFloor
	} else {
		t.floor = t.boundary
	}
	t.indexMu.Unlock()

	frames, _, err := t.vol.Scan(ctx)
	if err != nil {
		return err
	}

	t.indexMu.Lock()
	defer t.indexMu.Unlock()

	t.groupMu.Lock()
	defer t.groupMu.Unlock()

	// Pass 1 — rebuild every consumer group's durable state. This must finish
	// before the reclaim floor can be computed, because the floor is clamped
	// by the weakest group's acknowledged prefix and group events interleave
	// with message frames in the log.
	for _, fr := range frames {
		switch fr.Type {
		case frameGroupEnable:
			ev, err := decodeGroupEnable(fr.Payload)
			if err != nil {
				return fmt.Errorf("decode group enable at %d: %w", fr.Offset, err)
			}
			g := t.getOrCreateGroupLocked(ev.Group)
			// A later enable frame for an existing group is the durable
			// truth; reset state rebuilt from earlier events.
			g.startSeq = ev.StartSeq
			g.watermark = ev.StartSeq - 1
			g.pending = map[uint64]struct{}{}

		case frameGroupAck:
			ev, err := decodeGroupAck(fr.Payload)
			if err != nil {
				return fmt.Errorf("decode group ack at %d: %w", fr.Offset, err)
			}
			if g, ok := t.groups[ev.Group]; ok {
				applyAckLocked(g, ev.Seq)
			} else {
				// Ack for a group whose enable frame was torn away (or never
				// reached disk): the group does not exist, so the event is
				// dropped.
				s.logger.Debug("Dropping ack for unknown group during recovery", watermill.LogFields{
					"topic": t.name, "group": ev.Group, "seq": ev.Seq, "offset": fr.Offset,
				})
			}

		case frameGroupState:
			ev, err := decodeGroupState(fr.Payload)
			if err != nil {
				return fmt.Errorf("decode group state at %d: %w", fr.Offset, err)
			}
			g := t.getOrCreateGroupLocked(ev.Group)
			g.startSeq = ev.StartSeq
			// Watermark was persisted directly; only derive the anchor when an
			// older log format stored zero for a mid-log group without acks.
			g.watermark = ev.Watermark
			if g.watermark == 0 && ev.StartSeq > 1 {
				g.watermark = ev.StartSeq - 1
			}
			g.pending = make(map[uint64]struct{}, len(ev.Pending))
			for _, seq := range ev.Pending {
				g.pending[seq] = struct{}{}
			}
		}
	}

	// During recovery the reclaim floor is the physical floor recorded by the
	// last log rewrite (or, for logs predating the floor sidecar, the boundary
	// — such logs were always normalized on reopen). The operator boundary can
	// be larger: a boundary configured after the last compaction describes
	// permission to reclaim, not an actual removal, and the bytes it covers
	// are still in the log and must be rebuilt into the index. Group events
	// have already been replayed above, so a group's safe prefix never exceeds
	// the floor a prior rewrite was allowed to reach.
	reclaim := t.floor
	groupClamped := t.reclaimFloorLocked()
	if groupClamped < reclaim {
		reclaim = groupClamped
	}

	// Pass 2 — rebuild the committed message index and the rewritten log.
	rewrite := make([][]byte, 0, len(frames))
	for _, fr := range frames {
		switch fr.Type {
		case framePrepare:
			pp, err := decodePrepared(fr.Payload)
			if err != nil {
				return fmt.Errorf("decode prepare frame at %d: %w", fr.Offset, err)
			}
			rec, committed := s.committedBatch[pp.BatchID]
			part, hasPart := findCommitPart(rec, t.name)
			if !committed || !hasPart {
				// The batch never reached the commit point (crash during
				// prepare or a failed publish): its data must not be visible
				// and is reclaimed by the rewrite.
				s.logger.Debug("Dropping uncommitted prepare frame during recovery", watermill.LogFields{
					"topic": t.name, "batch_id": pp.BatchID, "offset": fr.Offset,
				})
				continue
			}
			count := uint64(len(pp.Messages))
			if count != part.SeqEnd-part.SeqStart+1 {
				return fmt.Errorf("topic %q batch %s has %d messages but commit range [%d,%d]",
					t.name, pp.BatchID, count, part.SeqStart, part.SeqEnd)
			}

			kept := make([]canonicalRecord, 0, count)
			for j, m := range pp.Messages {
				seq := part.SeqStart + uint64(j)
				if seq <= reclaim {
					continue
				}
				t.index[seq] = &indexedMessage{
					commitSeq: rec.Seq,
					topicSeq:  seq,
					batchID:   pp.BatchID,
					msg:       cloneMessage(m),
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
				// Whole part is inside the reclaim floor.
			case len(kept) == len(pp.Messages):
				// Nothing reclaimed: keep the original frame byte-for-byte.
				rewrite = append(rewrite, fr.Raw)
			default:
				rewrite = append(rewrite, encodeFrame(frameTopicRecords, encodeTopicRecords(kept)))
			}

		case frameTopicRecords:
			recs, err := decodeTopicRecords(fr.Payload)
			if err != nil {
				return fmt.Errorf("decode canonical records at %d: %w", fr.Offset, err)
			}
			kept := make([]canonicalRecord, 0, len(recs))
			for _, r := range recs {
				if r.TopicSeq <= reclaim {
					continue
				}
				if _, ok := s.committedBatch[r.BatchID]; !ok {
					continue
				}
				if _, exists := t.index[r.TopicSeq]; !exists {
					t.index[r.TopicSeq] = &indexedMessage{
						commitSeq: r.CommitSeq,
						topicSeq:  r.TopicSeq,
						batchID:   r.BatchID,
						msg:       cloneMessage(r.Message),
					}
				}
				kept = append(kept, r)
			}
			if len(kept) > 0 {
				rewrite = append(rewrite, encodeFrame(frameTopicRecords, encodeTopicRecords(kept)))
			}

		case frameGroupEnable, frameGroupAck, frameGroupState:
			// Group events are re-emitted below as one compact state frame per
			// group, so the event stream itself is dropped here.
			continue

		default:
			return fmt.Errorf("unknown frame type %d at offset %d in topic %q", fr.Type, fr.Offset, t.name)
		}
	}

	// Emit one self-describing state frame per group, in sorted group order.
	groupNames := make([]string, 0, len(t.groups))
	for name := range t.groups {
		groupNames = append(groupNames, name)
	}
	sort.Strings(groupNames)
	for _, name := range groupNames {
		rewrite = append(rewrite, encodeFrame(frameGroupState, encodeGroupState(t.groups[name])))
	}

	// Rebuild the per-topic cursor from durable commit records so future
	// sequences stay dense in commit order.
	for _, rec := range s.commits {
		for _, p := range rec.Parts {
			if p.Topic == t.name && p.SeqEnd > t.cursor {
				t.cursor = p.SeqEnd
			}
		}
	}

	t.floor = reclaim

	if err := t.vol.Rewrite(ctx, rewrite); err != nil {
		return fmt.Errorf("normalize topic log: %w", err)
	}
	// The normalized log no longer contains anything <= reclaim: persist the
	// physical floor so a subsequent reopen cannot mistake the operator
	// boundary for the set of sequences actually missing.
	if err := t.vol.StorePhysicalFloor(ctx, reclaim); err != nil {
		return fmt.Errorf("persist physical floor: %w", err)
	}
	return nil
}

// getOrCreateGroupLocked returns the group state, creating an empty one.
// Caller holds groupMu (during recovery the index lock is held too).
func (t *topicState) getOrCreateGroupLocked(name string) *groupState {
	if g, ok := t.groups[name]; ok {
		return g
	}
	g := &groupState{
		name:     name,
		pending:  make(map[uint64]struct{}),
		inFlight: make(map[uint64]uint64),
		sessions: make(map[*ConsumerSession]struct{}),
	}
	t.groups[name] = g
	return g
}

// reclaimFloorLocked computes the highest sequence that may physically be
// reclaimed from the topic: the operator retention boundary, clamped to every
// enabled group's acknowledged safe prefix (a group still owes every seq above
// its watermark). The durable commit watermark clamp is applied by callers
// where it is known (compaction); recovery only replays committed data.
// Caller holds indexMu and groupMu.
func (t *topicState) reclaimFloorLocked() uint64 {
	floor := t.boundary
	for _, g := range t.groups {
		if g.watermark < floor {
			floor = g.watermark
		}
	}
	return floor
}

func findCommitPart(rec commitRecord, topic string) (commitPart, bool) {
	for _, p := range rec.Parts {
		if p.Topic == topic {
			return p, true
		}
	}
	return commitPart{}, false
}

// discoverDefaultTopics returns topic names whose default-layout directory
// exists under RootDir/topics. Custom TopicDirs/Volumes are handled by the
// explicit config-based discovery in Open.
func (s *Store) discoverDefaultTopics() []string {
	base := filepath.Join(s.cfg.RootDir, "topics")
	entries, err := os.ReadDir(base)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		s.logger.Debug("Could not scan default topics directory", watermill.LogFields{"dir": base})
		return nil
	}
	var topics []string
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		if topic, ok := decodeDefaultTopicDir(e.Name()); ok {
			topics = append(topics, topic)
		}
	}
	return topics
}

// decodeDefaultTopicDir reverses TopicDirName for the common url.PathEscape
// layout. Names hashed for safety/length cannot be reversed and such topics
// must be listed explicitly in Config to be recovered; their directory is
// simply ignored here.
func decodeDefaultTopicDir(name string) (string, bool) {
	if strings.HasPrefix(name, "t-") {
		return "", false
	}
	decoded, err := url.PathUnescape(name)
	if err != nil || decoded == "" || decoded == "." || decoded == ".." {
		return "", false
	}
	if TopicDirName(decoded) != name {
		return "", false
	}
	return decoded, true
}

// getTopic returns the topic state, creating its volume on first use.
func (s *Store) getTopic(name string) (*topicState, error) {
	s.topicsMu.RLock()
	t, ok := s.topics[name]
	s.topicsMu.RUnlock()
	if ok {
		return t, nil
	}

	s.topicsMu.Lock()
	defer s.topicsMu.Unlock()
	if t, ok := s.topics[name]; ok {
		return t, nil
	}

	vol, err := s.resolveVolume(name)
	if err != nil {
		return nil, err
	}
	t = &topicState{
		name:   name,
		vol:    vol,
		index:  make(map[uint64]*indexedMessage),
		groups: make(map[string]*groupState),
	}
	t.wake = sync.NewCond(&t.groupMu)
	s.topics[name] = t
	return t, nil
}

func (s *Store) resolveVolume(topic string) (Volume, error) {
	if v, ok := s.cfg.Volumes[topic]; ok {
		return v, nil
	}
	if dir, ok := s.cfg.TopicDirs[topic]; ok {
		v, err := NewOSVolume(dir)
		if err != nil {
			return nil, err
		}
		v.logger = s.logger.With(watermill.LogFields{"topic": topic})
		return v, nil
	}
	v, err := TopicVolume(s.cfg.RootDir, topic, s.logger)
	if err != nil {
		return nil, err
	}
	return v, nil
}

// PublishBatch atomically publishes batch across all of its topics.
//
// The call is synchronous: it returns nil only after every topic's data
// frame and the global commit record have been durably persisted and the
// in-memory committed index is published. On error the batch is not committed
// and leaves no visible message in any topic (orphaned prepare frames are
// reclaimed by recovery or compaction).
func (s *Store) PublishBatch(ctx context.Context, batch Batch) (*Commit, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}
	if len(batch.Entries) == 0 {
		return nil, ErrEmptyBatch
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	batchID := batch.ID
	if batchID == "" {
		batchID = watermill.NewUUID()
	}

	// Group entries by topic while preserving per-topic order; sort topics so
	// prepare order (and therefore lock acquisition order) is deterministic.
	groups := make(map[string][]*message.Message)
	topics := make([]string, 0)
	for i := range batch.Entries {
		e := batch.Entries[i]
		if e.Message == nil {
			return nil, fmt.Errorf("batch entry %d has nil message", i)
		}
		if _, ok := groups[e.Topic]; !ok {
			topics = append(topics, e.Topic)
		}
		groups[e.Topic] = append(groups[e.Topic], e.Message)
	}
	sort.Strings(topics)

	type preparedPart struct {
		t     *topicState
		topic string
		msgs  []*message.Message
	}
	preps := make([]preparedPart, 0, len(topics))

	// Phase 1 — prepare: append each topic's data frame to its own volume.
	// A stall on one topic's volume blocks only this batch's append for that
	// topic; every other topic uses an independent lock and volume.
	for _, topic := range topics {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		t, err := s.getTopic(topic)
		if err != nil {
			return nil, err
		}
		msgs := groups[topic]
		frame := encodeFrame(framePrepare, encodePrepared(batchID, msgs))

		t.writeMu.Lock()
		_, appendErr := t.vol.Append(ctx, frame)
		t.writeMu.Unlock()
		if appendErr != nil {
			return nil, fmt.Errorf("prepare batch %s on topic %q: %w", batchID, topic, appendErr)
		}
		preps = append(preps, preparedPart{t: t, topic: topic, msgs: msgs})
	}

	// Phase 2 — commit at the single global commit point.
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	commitSeq := s.nextCommitSeq + 1
	rec := commitRecord{
		Seq:     commitSeq,
		BatchID: batchID,
		Parts:   make([]commitPart, 0, len(preps)),
	}

	type publishedIndex struct {
		t         *topicState
		oldCursor uint64
		entries   []*indexedMessage
	}
	published := make([]publishedIndex, 0, len(preps))

	// Assign dense per-topic sequences in commit order and publish the index
	// entries. The snapshot point is advanced only after the commit WAL is
	// durable, so these entries remain invisible until commit.
	for _, p := range preps {
		p.t.indexMu.Lock()
		oldCursor := p.t.cursor
		start := oldCursor + 1
		end := start + uint64(len(p.msgs)) - 1
		p.t.cursor = end

		part := commitPart{Topic: p.topic, SeqStart: start, SeqEnd: end}
		rec.Parts = append(rec.Parts, part)

		entries := make([]*indexedMessage, 0, len(p.msgs))
		for j, m := range p.msgs {
			seq := start + uint64(j)
			im := &indexedMessage{
				commitSeq: commitSeq,
				topicSeq:  seq,
				batchID:   batchID,
				msg:       cloneMessage(m),
			}
			p.t.index[seq] = im
			entries = append(entries, im)
		}
		p.t.indexMu.Unlock()

		published = append(published, publishedIndex{
			t: p.t, oldCursor: oldCursor, entries: entries,
		})
	}

	commitFrame := encodeFrame(frameCommit, encodeCommit(rec))
	if _, err := s.commitVol.Append(ctx, commitFrame); err != nil {
		// Commit point not reached: roll back in-memory reservations so
		// sequence counters stay dense. The prepare frames are orphaned and
		// never become visible.
		for _, pi := range published {
			pi.t.indexMu.Lock()
			for _, im := range pi.entries {
				delete(pi.t.index, im.topicSeq)
			}
			pi.t.cursor = pi.oldCursor
			pi.t.indexMu.Unlock()
		}
		s.logger.Error("Commit WAL append failed; batch not committed", err, watermill.LogFields{
			"batch_id": batchID, "commit_seq": commitSeq,
		})
		return nil, fmt.Errorf("commit batch %s: %w", batchID, err)
	}

	// Durable commit point reached.
	s.nextCommitSeq = commitSeq
	s.committedMu.Lock()
	s.commits = append(s.commits, rec)
	s.committedBatch[batchID] = rec
	s.committedMu.Unlock()

	s.point.Store(commitSeq)

	// Wake every waiting consumer session: newly committed messages may now be
	// claimable by their groups.
	wakeTargets := make([]*topicState, 0, len(published))
	for _, p := range published {
		wakeTargets = append(wakeTargets, p.t)
	}
	s.broadcastWake(wakeTargets)

	commit := &Commit{Seq: commitSeq, BatchID: batchID, Parts: make([]TopicCommit, 0, len(rec.Parts))}
	for _, p := range rec.Parts {
		commit.Parts = append(commit.Parts, TopicCommit{
			Topic:        p.Topic,
			SeqStart:     p.SeqStart,
			SeqEnd:       p.SeqEnd,
			MessageCount: int(p.SeqEnd - p.SeqStart + 1),
		})
	}

	s.logger.Debug("Batch committed", watermill.LogFields{
		"batch_id":   batchID,
		"commit_seq": commitSeq,
		"topics":     len(rec.Parts),
	})
	return commit, nil
}

// Publish implements message.Publisher. All messages go to one topic and form
// a single atomic batch (one commit), preserving Watermill UUID, metadata and
// binary payload.
func (s *Store) Publish(topic string, msgs ...*message.Message) error {
	if s.closed.Load() {
		return ErrClosed
	}
	if len(msgs) == 0 {
		return nil
	}
	entries := make([]Entry, len(msgs))
	for i, m := range msgs {
		entries[i] = Entry{Topic: topic, Message: m}
	}
	_, err := s.PublishBatch(context.Background(), Batch{Entries: entries})
	return err
}

// Close closes the commit WAL and every topic volume.
//
// In-flight PublishBatch calls that are blocked inside a faulty volume are the
// caller's responsibility to unblock before Close (the fault-injection test
// releases the stall first).
func (s *Store) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}

	var firstErr error
	if err := s.commitVol.Close(); err != nil {
		firstErr = err
	}

	s.topicsMu.RLock()
	topics := make([]*topicState, 0, len(s.topics))
	for _, t := range s.topics {
		topics = append(topics, t)
	}
	s.topicsMu.RUnlock()

	for _, t := range topics {
		// Wake waiting Claims so they fail fast with ErrClosed instead of
		// blocking forever on a topic that is being shut down.
		t.groupMu.Lock()
		for _, g := range t.groups {
			g.closed = true
		}
		t.wake.Broadcast()
		t.groupMu.Unlock()

		if err := t.vol.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	s.logger.Info("Batch log closed", nil)
	return firstErr
}

// broadcastWake notifies waiting consumer sessions on the given topics.
func (s *Store) broadcastWake(topics []*topicState) {
	for _, t := range topics {
		t.groupMu.Lock()
		t.wake.Broadcast()
		t.groupMu.Unlock()
	}
}

// applyAckLocked records one acknowledged sequence in a group, advancing the
// contiguous acknowledged watermark across any pending out-of-order acks.
// The watermark is anchored just before the group's start sequence so groups
// created mid-log (startSeq > 1) advance correctly. Acknowledging a sequence
// below the watermark or one already pending is a no-op (acks are idempotent).
// Caller holds groupMu.
func applyAckLocked(g *groupState, seq uint64) {
	if g.watermark == 0 && g.startSeq > 1 {
		g.watermark = g.startSeq - 1
	}
	if seq <= g.watermark {
		return
	}
	if _, ok := g.pending[seq]; ok {
		return
	}
	g.pending[seq] = struct{}{}
	for {
		next := g.watermark + 1
		if _, ok := g.pending[next]; !ok {
			break
		}
		delete(g.pending, next)
		g.watermark = next
	}
}

// CommitPoint returns the latest durable committed sequence.
func (s *Store) CommitPoint() uint64 { return s.point.Load() }

// TopicCommitWatermark returns the highest per-topic sequence contained in a
// durable commit record for topic (0 when the topic has no commits).
func (s *Store) TopicCommitWatermark(topic string) uint64 {
	return s.committedTopicWatermark(topic)
}

// TopicNames returns the names of all topics known to the store.
func (s *Store) TopicNames() []string {
	s.topicsMu.RLock()
	defer s.topicsMu.RUnlock()
	names := make([]string, 0, len(s.topics))
	for name := range s.topics {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// committedTopicWatermark returns the highest per-topic sequence contained in
// a durable commit record for topic.
func (s *Store) committedTopicWatermark(topic string) uint64 {
	s.committedMu.RLock()
	defer s.committedMu.RUnlock()
	var wm uint64
	for _, rec := range s.commits {
		for _, p := range rec.Parts {
			if p.Topic == topic && p.SeqEnd > wm {
				wm = p.SeqEnd
			}
		}
	}
	return wm
}
