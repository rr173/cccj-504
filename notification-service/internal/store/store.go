// Package store defines the delivery ledger.
//
// The ledger is the system of record exposed through the query API and the
// authority for exactly-once accounting. All guarantees below are backed by
// the database; the in-memory implementation mirrors the same SQL semantics
// for deterministic local tests.
//
// Two tables of facts:
//
//   - arrivals: every accepted bus delivery, keyed by the logical notification
//     identity (customer_id, seq). A UNIQUE constraint makes duplicate
//     deliveries (redelivery on one bus, or the same notification arriving on
//     both buses during dual delivery) idempotent: exactly one row survives.
//   - deliveries: notifications that have become "delivered", i.e. form a
//     contiguous per-customer run from seq 1 with no gaps. Rows are inserted
//     once and never duplicated.
//
// A notification whose predecessors are missing is held in arrivals and does
// not become visible as delivered until the gap is filled. Other customers
// are unaffected because the contiguity rule is per customer.
package store

import (
	"context"

	"github.com/example/notification-service/internal/bus"
	"github.com/example/notification-service/internal/notify"
)

// Arrival is the result of recording one bus delivery.
type Arrival struct {
	// Key is the logical notification identity.
	Key notify.Key
	// Inserted is false when this exact notification was already recorded
	// (redelivery or dual-bus duplicate). The caller still acks the bus copy.
	Inserted bool
	// Origins lists every bus on which the notification has been received.
	Origins []bus.Origin
}

// DeliveredRow is one contiguous, query-visible delivery record.
type DeliveredRow struct {
	CustomerID      string
	Seq             int64
	Body            string
	DeliveredAtUnix int64
}

// CustomerProgress is the operator-visible per-customer ledger state.
type CustomerProgress struct {
	CustomerID string
	// DeliveredUpTo is the highest contiguous delivered seq (0 if none).
	DeliveredUpTo int64
	// Pending holds received-but-blocked seqs behind a gap, sorted ascending.
	Pending []int64
	// NextExpectedSeq is DeliveredUpTo + 1: the seq that unblocks the head.
	NextExpectedSeq int64
}

// Ledger is the persistence contract implemented by PostgresStore and
// MemoryStore.
type Ledger interface {
	// RecordArrival durably stores one bus delivery inside a transaction and
	// then promotes every newly contiguous notification to the delivery
	// ledger. It is idempotent over (customer_id, seq): duplicate deliveries
	// return Inserted=false and never create a second row.
	//
	// The bus ack must only be sent after this call returns nil: the
	// transaction commit is the durability point that makes an
	// acknowledgement safe and keeps redelivery harmless.
	RecordArrival(ctx context.Context, env notify.Envelope, origin bus.Origin) (Arrival, error)

	// Delivered returns the contiguous delivered records for a customer in
	// seq order, capped at limit (<=0 means all).
	Delivered(ctx context.Context, customerID string, limit int) ([]DeliveredRow, error)

	// Progress returns the per-customer gap state for operator tooling.
	Progress(ctx context.Context, customerID string) (CustomerProgress, error)

	// AllProgress returns progress for every known customer, sorted by ID.
	AllProgress(ctx context.Context) ([]CustomerProgress, error)

	// ArrivalOrigins reports on which buses a notification has been seen.
	ArrivalOrigins(ctx context.Context, key notify.Key) ([]bus.Origin, error)

	// Counts returns total arrivals (unique logical notifications) and total
	// delivered rows, for migration status reporting.
	Counts(ctx context.Context) (arrivals int, delivered int, err error)

	// Close releases any underlying resources.
	Close() error
}
