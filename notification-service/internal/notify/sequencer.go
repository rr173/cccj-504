// Package notify: per-customer monotonic sequence allocation.
//
// Every customer's notifications are numbered 1, 2, 3 ... independently. The
// sequence is part of the logical identity, so it must survive process
// restarts. In production the high-water mark lives in PostgreSQL; this file
// also provides an in-memory allocator with identical semantics for tests and
// for the producer demo.
package notify

import (
	"context"
	"fmt"
	"sync"
)

// Sequencer allocates the next seq for a customer.
type Sequencer interface {
	Next(ctx context.Context, customerID string) (int64, error)
}

// MemorySequencer is a process-local monotonic allocator starting at 1.
type MemorySequencer struct {
	mu   sync.Mutex
	next map[string]int64
}

// NewMemorySequencer constructs an empty allocator.
func NewMemorySequencer() *MemorySequencer {
	return &MemorySequencer{next: map[string]int64{}}
}

// Next returns 1 on the first call for a customer and increments thereafter.
func (m *MemorySequencer) Next(_ context.Context, customerID string) (int64, error) {
	if customerID == "" {
		return 0, fmt.Errorf("customerID required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	seq := m.next[customerID] + 1
	m.next[customerID] = seq
	return seq, nil
}
