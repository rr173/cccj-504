package store

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/example/notification-service/internal/bus"
	"github.com/example/notification-service/internal/notify"
)

// arrivalRec is one unique logical notification and the buses that carried it.
type arrivalRec struct {
	env     notify.Envelope
	origins map[bus.Origin]struct{}
	at      int64
}

// MemoryStore is a Ledger implementation with the same invariants as the SQL
// one, used for deterministic tests without a database. A single mutex stands
// in for the SQL transaction: record-and-promote is atomic.
type MemoryStore struct {
	mu       sync.Mutex
	arrivals map[notify.Key]*arrivalRec
	// delivered maps customer -> set of delivered seqs; by construction it is
	// always the contiguous prefix 1..DeliveredUpTo.
	delivered map[string]map[int64]DeliveredRow
	bodies    map[notify.Key]string
	now       func() int64
}

// NewMemoryStore constructs an empty in-memory ledger.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		arrivals:  map[notify.Key]*arrivalRec{},
		delivered: map[string]map[int64]DeliveredRow{},
		bodies:    map[notify.Key]string{},
		now:       func() int64 { return time.Now().UnixNano() },
	}
}

// RecordArrival mirrors the SQL transaction:
// INSERT ... ON CONFLICT DO NOTHING, then a contiguity sweep for the
// affected customer, all atomically.
func (s *MemoryStore) RecordArrival(_ context.Context, env notify.Envelope, origin bus.Origin) (Arrival, error) {
	if err := env.Validate(); err != nil {
		return Arrival{}, err
	}
	key := env.Identity()

	s.mu.Lock()
	defer s.mu.Unlock()

	rec, exists := s.arrivals[key]
	inserted := false
	if !exists {
		rec = &arrivalRec{env: env, origins: map[bus.Origin]struct{}{}, at: s.now()}
		s.arrivals[key] = rec
		s.bodies[key] = env.Body
		inserted = true
	}
	rec.origins[origin] = struct{}{}

	s.promoteLocked(env.CustomerID)

	origins := make([]bus.Origin, 0, len(rec.origins))
	for o := range rec.origins {
		origins = append(origins, o)
	}
	sortOrigins(origins)
	return Arrival{Key: key, Inserted: inserted, Origins: origins}, nil
}

// promoteLocked appends every contiguous pending notification of customer to
// the delivery ledger. It stops at the first gap, so later seqs stay pending
// even though they are already recorded in arrivals.
func (s *MemoryStore) promoteLocked(customer string) {
	del, ok := s.delivered[customer]
	if !ok {
		del = map[int64]DeliveredRow{}
		s.delivered[customer] = del
	}
	for {
		next := int64(len(del)) + 1
		key := notify.Key{CustomerID: customer, Seq: next}
		rec, ok := s.arrivals[key]
		if !ok {
			return // gap: customer blocks here until seq `next` arrives
		}
		del[next] = DeliveredRow{
			CustomerID:      customer,
			Seq:             next,
			Body:            rec.env.Body,
			DeliveredAtUnix: s.now(),
		}
	}
}

// Delivered returns the contiguous prefix for the customer.
func (s *MemoryStore) Delivered(_ context.Context, customerID string, limit int) ([]DeliveredRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	del := s.delivered[customerID]
	seqs := make([]int64, 0, len(del))
	for seq := range del {
		seqs = append(seqs, seq)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	if limit > 0 && len(seqs) > limit {
		seqs = seqs[:limit]
	}
	out := make([]DeliveredRow, 0, len(seqs))
	for _, seq := range seqs {
		out = append(out, del[seq])
	}
	return out, nil
}

// Progress reports the contiguous high-water mark and any blocked seqs.
func (s *MemoryStore) Progress(_ context.Context, customerID string) (CustomerProgress, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.progressLocked(customerID), nil
}

func (s *MemoryStore) progressLocked(customer string) CustomerProgress {
	upTo := int64(len(s.delivered[customer]))
	var pending []int64
	for key := range s.arrivals {
		if key.CustomerID == customer && key.Seq > upTo {
			pending = append(pending, key.Seq)
		}
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i] < pending[j] })
	return CustomerProgress{
		CustomerID:      customer,
		DeliveredUpTo:   upTo,
		Pending:         pending,
		NextExpectedSeq: upTo + 1,
	}
}

// AllProgress returns progress for every customer with any arrival.
func (s *MemoryStore) AllProgress(_ context.Context) ([]CustomerProgress, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := map[string]struct{}{}
	for key := range s.arrivals {
		seen[key.CustomerID] = struct{}{}
	}
	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]CustomerProgress, 0, len(ids))
	for _, id := range ids {
		out = append(out, s.progressLocked(id))
	}
	return out, nil
}

// ArrivalOrigins reports the buses on which a notification was received.
func (s *MemoryStore) ArrivalOrigins(_ context.Context, key notify.Key) ([]bus.Origin, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.arrivals[key]
	if !ok {
		return nil, nil
	}
	out := make([]bus.Origin, 0, len(rec.origins))
	for o := range rec.origins {
		out = append(out, o)
	}
	sortOrigins(out)
	return out, nil
}

// Counts returns unique arrivals and delivered rows.
func (s *MemoryStore) Counts(_ context.Context) (int, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delivered := 0
	for _, set := range s.delivered {
		delivered += len(set)
	}
	return len(s.arrivals), delivered, nil
}

// Close is a no-op for the memory ledger.
func (s *MemoryStore) Close() error { return nil }

func sortOrigins(in []bus.Origin) {
	sort.Slice(in, func(i, j int) bool { return in[i] < in[j] })
}
