# notification-service

Customer notification ingestion with a live migration of the message bus from
**RabbitMQ to NATS JetStream**, built on [Watermill](https://watermill.io/).
The query side reads delivery records exclusively from **PostgreSQL**.

## Guarantees

1. **Per-customer sequential numbering.** Every customer's notifications are
   numbered from 1. The logical identity is the pair `(customer_id, seq)` —
   never the broker's delivery tag, so identical bus-local numbering on
   RabbitMQ and JetStream cannot merge notifications.
2. **Gap isolation.** If seq *n* for a customer is missing, later
   notifications of that customer are recorded but do not become
   `delivered` until the gap is filled. Other customers are unaffected.
3. **Contiguous, exactly-once delivery accounting.** The PostgreSQL ledger
   only exposes the contiguous prefix `1..N` per customer. Idempotent upserts
   plus a transactional contiguity sweep guarantee every confirmed
   notification is booked once and only once, including redeliveries and
   dual-bus duplicates.
4. **Three operator-visible migration phases.** `legacy` (old bus receiving),
   `dual` (both buses receiving and acking), `new` (JetStream independent).
   Exposed via `GET /migration/status` and driven by config reload (SIGHUP).
5. **Dual-delivery dual-ack.** In `dual` mode each notification is published
   as two independent broker messages; both copies are acked on their own bus
   only after the ledger commit, so a successfully processed notification is
   visibly settled on both buses.
6. **No unexpected failures during the window.** Ack follows durable commit;
   processing failures nack and retry; hot reload swaps config atomically and
   never interrupts in-flight handlers. At least two load containers share
   the consumer groups so in-flight requests overlap across reloads.
7. **Backlog safety.** With a legacy backlog and later items already on
   JetStream, the visible ledger stays contiguous and eventually books every
   seq once when the backlog drains.
8. **Post-cutover durability.** Notifications confirmed before the legacy bus
   is retired stay query-deliverable because delivery rows live in
   PostgreSQL, not on the bus.

## Architecture

```
                 producers
                    |
        +-----------+------------+
        |                        |
   RabbitMQ (legacy)      NATS JetStream (new)
        |                        |
        +-----------+------------+
                    |
          migration.Service (mode state machine,
          one consumer per bus; ack after commit)
                    |
            PostgreSQL ledger
       notification_arrivals             (one row per logical notification)
       notification_arrival_origins      (which buses carried it)
       notification_deliveries           (contiguous, exactly-once query view)
                    |
             query HTTP API (read-only)
```

### Layout

| Path                              | Responsibility                                        |
|-----------------------------------|-------------------------------------------------------|
| `internal/notify`                 | envelope, logical identity, per-customer sequencer    |
| `internal/bus`                    | transport interfaces and bus-origin metadata          |
| `internal/bus/busamqp`            | Watermill RabbitMQ adapter (build tag `amqp`)         |
| `internal/bus/busnats`            | Watermill JetStream adapter (build tag `jetstream`)   |
| `internal/brokerfake`             | independent in-memory queues with durable semantics   |
| `internal/store`                  | ledger interface, memory and PostgreSQL implementations |
| `internal/migrate`                | consumer lifecycle, mode state machine, producer      |
| `internal/query`                  | read-only HTTP API (deliveries, progress, status)     |
| `internal/config`                 | validated config + atomic hot-reload holder           |
| `cmd/notification-service`        | main process (SIGHUP reload, drain shutdown)          |
| `cmd/migratectl`                  | operator mode-switch / status tool                    |
| `cmd/producer`                    | load generator                                        |
| `test/integration`                | real Postgres / RabbitMQ / NATS tests (build tags)    |
| `deploy`                          | Dockerfile, compose, migration runbook, sample config |

## Build and test

```bash
# Default build uses in-memory buses (no external infra needed for unit tests)
make test-race

# Production build with the real Watermill adapters
make build-real

# Full integration suite against docker-compose infrastructure
docker compose -f deploy/docker-compose.yml up -d
make integration
```

The fake-bus test suite deterministically covers every migration guarantee
(gap blocking, dual ack on both independent buses, backlog contiguity,
hot-reload with overlapping in-flight traffic, redelivery idempotency,
post-cutover survival) without requiring Docker.

## HTTP API

| Route                                          | Purpose                                   |
|------------------------------------------------|-------------------------------------------|
| `GET /customers/{id}/deliveries?limit=`        | contiguous delivered notifications        |
| `GET /customers/{id}/progress`                 | high-water mark, blocked seqs, next seq   |
| `GET /migration/status`                        | phase, per-bus consumer state and counters|
| `GET /health`                                  | liveness                                  |

## Operating the migration

See [`deploy/MIGRATION-RUNBOOK.md`](deploy/MIGRATION-RUNBOOK.md) for the
step-by-step `legacy -> dual -> new` procedure, rollback and the exact
status checks that prove each requirement.
