package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/example/notification-service/internal/bus"
	"github.com/example/notification-service/internal/notify"
)

// SchemaDDL creates the delivery ledger. It is written for PostgreSQL and is
// idempotent so it can run at every boot.
//
// notification_arrivals: one row per logical notification, unique on
// (customer_id, seq). Broker delivery tags never appear here, so identical
// broker-side numbering on RabbitMQ and JetStream cannot merge notifications.
//
// notification_arrival_origins: one row per (notification, bus), giving
// operator-visible proof of which buses carried each notification, including
// dual-delivery proof.
//
// notification_deliveries: the contiguous, query-visible ledger. The UNIQUE
// constraint and the transactional sweep together guarantee exactly-once
// accounting: every confirmed notification is booked once and only once.
const SchemaDDL = `
CREATE TABLE IF NOT EXISTS notification_arrivals (
    customer_id   TEXT        NOT NULL,
    seq           BIGINT      NOT NULL CHECK (seq > 0),
    body          TEXT        NOT NULL,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_id, seq)
);

CREATE TABLE IF NOT EXISTS notification_arrival_origins (
    customer_id TEXT        NOT NULL,
    seq         BIGINT      NOT NULL,
    origin      TEXT        NOT NULL,
    seen_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_id, seq, origin),
    FOREIGN KEY (customer_id, seq)
        REFERENCES notification_arrivals (customer_id, seq)
        ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS notification_deliveries (
    customer_id  TEXT        NOT NULL,
    seq          BIGINT      NOT NULL,
    body         TEXT        NOT NULL,
    delivered_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_deliveries_customer_seq
    ON notification_deliveries (customer_id, seq);
`

// PostgresStore is the production Ledger backed by a pgx connection pool.
type PostgresStore struct {
	pool *pgxpool.Pool
}

// NewPostgresStore connects, verifies the database and ensures the schema.
func NewPostgresStore(ctx context.Context, url string) (*PostgresStore, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	if _, err := pool.Exec(ctx, SchemaDDL); err != nil {
		pool.Close()
		return nil, fmt.Errorf("apply ledger schema: %w", err)
	}
	return &PostgresStore{pool: pool}, nil
}

// RecordArrival runs the full idempotent record-and-promote flow in one
// serializable-safe transaction:
//
//  1. upsert the logical notification (ON CONFLICT DO NOTHING gives the
//     "inserted" signal and collapses redeliveries/dual-bus duplicates),
//  2. upsert the bus origin (dual-delivery visibility),
//  3. lock the customer's arrival rows and promote every contiguous prefix
//     entry that is not yet booked, stopping at the first gap.
//
// Committing the transaction is the durability point; the caller acks the
// bus message only after a successful commit.
func (p *PostgresStore) RecordArrival(ctx context.Context, env notify.Envelope, origin bus.Origin) (Arrival, error) {
	if err := env.Validate(); err != nil {
		return Arrival{}, err
	}
	key := env.Identity()

	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return Arrival{}, fmt.Errorf("begin arrival tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	inserted, err := p.insertArrival(ctx, tx, env)
	if err != nil {
		return Arrival{}, err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO notification_arrival_origins (customer_id, seq, origin)
		VALUES ($1, $2, $3)
		ON CONFLICT (customer_id, seq, origin) DO NOTHING`,
		env.CustomerID, env.Seq, string(origin),
	); err != nil {
		return Arrival{}, fmt.Errorf("record origin: %w", err)
	}

	if err := p.sweepCustomer(ctx, tx, env.CustomerID); err != nil {
		return Arrival{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Arrival{}, fmt.Errorf("commit arrival tx: %w", err)
	}

	origins, err := p.ArrivalOrigins(ctx, key)
	if err != nil {
		return Arrival{}, err
	}
	return Arrival{Key: key, Inserted: inserted, Origins: origins}, nil
}

func (p *PostgresStore) insertArrival(ctx context.Context, tx pgx.Tx, env notify.Envelope) (bool, error) {
	tag, err := tx.Exec(ctx, `
		INSERT INTO notification_arrivals (customer_id, seq, body)
		VALUES ($1, $2, $3)
		ON CONFLICT (customer_id, seq) DO NOTHING`,
		env.CustomerID, env.Seq, env.Body,
	)
	if err != nil {
		return false, fmt.Errorf("upsert arrival: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// sweepCustomer books the contiguous prefix 1..N for one customer.
//
// It takes a transaction-scoped advisory lock keyed by the customer so two
// concurrent arrivals for the same customer (e.g. the same seq redelivered on
// two buses during dual delivery) serialise rather than race on inserts.
// Deliveries already booked are skipped by the LEFT JOIN ... WHERE d.seq IS
// NULL filter, which makes the sweep idempotent and exactly-once.
//
// The recursive CTE walks the arrival table starting at seq 1 and stops at
// the first missing seq, so notifications behind a gap stay unbooked while
// other customers' sweeps proceed independently.
func (p *PostgresStore) sweepCustomer(ctx context.Context, tx pgx.Tx, customer string) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, customer); err != nil {
		return fmt.Errorf("lock customer %q: %w", customer, err)
	}
	_, err := tx.Exec(ctx, `
		WITH RECURSIVE contiguous(seq) AS (
			SELECT 1
			WHERE EXISTS (
				SELECT 1 FROM notification_arrivals a
				WHERE a.customer_id = $1 AND a.seq = 1
			)
			UNION ALL
			SELECT c.seq + 1
			FROM contiguous c
			WHERE EXISTS (
				SELECT 1 FROM notification_arrivals a
				WHERE a.customer_id = $1 AND a.seq = c.seq + 1
			)
		)
		INSERT INTO notification_deliveries (customer_id, seq, body)
		SELECT $1, c.seq, a.body
		FROM contiguous c
		JOIN notification_arrivals a
		  ON a.customer_id = $1 AND a.seq = c.seq
		LEFT JOIN notification_deliveries d
		  ON d.customer_id = $1 AND d.seq = c.seq
		WHERE d.seq IS NULL`,
		customer,
	)
	if err != nil {
		return fmt.Errorf("sweep deliveries for %q: %w", customer, err)
	}
	return nil
}

// Delivered returns the contiguous delivered records for one customer.
func (p *PostgresStore) Delivered(ctx context.Context, customerID string, limit int) ([]DeliveredRow, error) {
	q := `
		SELECT customer_id, seq, body, EXTRACT(EPOCH FROM delivered_at)::BIGINT
		FROM notification_deliveries
		WHERE customer_id = $1
		ORDER BY seq ASC`
	args := []any{customerID}
	if limit > 0 {
		q += ` LIMIT $2`
		args = append(args, limit)
	}
	rows, err := p.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("query deliveries: %w", err)
	}
	defer rows.Close()
	var out []DeliveredRow
	for rows.Next() {
		var r DeliveredRow
		if err := rows.Scan(&r.CustomerID, &r.Seq, &r.Body, &r.DeliveredAtUnix); err != nil {
			return nil, fmt.Errorf("scan delivery: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Progress returns the contiguous high-water mark and blocked seqs.
func (p *PostgresStore) Progress(ctx context.Context, customerID string) (CustomerProgress, error) {
	var upTo int64
	err := p.pool.QueryRow(ctx, `
		SELECT COALESCE(MAX(seq), 0) FROM notification_deliveries WHERE customer_id = $1`,
		customerID,
	).Scan(&upTo)
	if err != nil {
		return CustomerProgress{}, fmt.Errorf("load delivered high-water: %w", err)
	}
	rows, err := p.pool.Query(ctx, `
		SELECT seq FROM notification_arrivals
		WHERE customer_id = $1 AND seq > $2
		ORDER BY seq ASC`, customerID, upTo)
	if err != nil {
		return CustomerProgress{}, fmt.Errorf("load pending seqs: %w", err)
	}
	defer rows.Close()
	var pending []int64
	for rows.Next() {
		var seq int64
		if err := rows.Scan(&seq); err != nil {
			return CustomerProgress{}, err
		}
		pending = append(pending, seq)
	}
	return CustomerProgress{
		CustomerID:      customerID,
		DeliveredUpTo:   upTo,
		Pending:         pending,
		NextExpectedSeq: upTo + 1,
	}, rows.Err()
}

// AllProgress returns progress for every customer with an arrival.
func (p *PostgresStore) AllProgress(ctx context.Context) ([]CustomerProgress, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT a.customer_id,
		       COALESCE((SELECT MAX(seq) FROM notification_deliveries d
		                  WHERE d.customer_id = a.customer_id), 0) AS up_to
		FROM notification_arrivals a
		GROUP BY a.customer_id
		ORDER BY a.customer_id ASC`)
	if err != nil {
		return nil, fmt.Errorf("load customer progress: %w", err)
	}
	defer rows.Close()
	var out []CustomerProgress
	for rows.Next() {
		var c CustomerProgress
		if err := rows.Scan(&c.CustomerID, &c.DeliveredUpTo); err != nil {
			return nil, err
		}
		c.NextExpectedSeq = c.DeliveredUpTo + 1
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range out {
		pr, err := p.Progress(ctx, out[i].CustomerID)
		if err != nil {
			return nil, err
		}
		out[i].Pending = pr.Pending
	}
	return out, nil
}

// ArrivalOrigins reports every bus that carried a notification.
func (p *PostgresStore) ArrivalOrigins(ctx context.Context, key notify.Key) ([]bus.Origin, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT origin FROM notification_arrival_origins
		WHERE customer_id = $1 AND seq = $2
		ORDER BY origin ASC`, key.CustomerID, key.Seq)
	if err != nil {
		return nil, fmt.Errorf("load origins: %w", err)
	}
	defer rows.Close()
	var out []bus.Origin
	for rows.Next() {
		var o string
		if err := rows.Scan(&o); err != nil {
			return nil, err
		}
		out = append(out, bus.Origin(o))
	}
	return out, rows.Err()
}

// Counts returns unique arrival and delivery totals.
func (p *PostgresStore) Counts(ctx context.Context) (int, int, error) {
	var arrivals, delivered int
	if err := p.pool.QueryRow(ctx, `SELECT count(*) FROM notification_arrivals`).Scan(&arrivals); err != nil {
		return 0, 0, err
	}
	if err := p.pool.QueryRow(ctx, `SELECT count(*) FROM notification_deliveries`).Scan(&delivered); err != nil {
		return 0, 0, err
	}
	return arrivals, delivered, nil
}

// Close releases the pool.
func (p *PostgresStore) Close() error {
	if p.pool == nil {
		return nil
	}
	p.pool.Close()
	return nil
}

// ErrNotFound is returned by helpers looking up a missing entity.
var ErrNotFound = errors.New("not found")
