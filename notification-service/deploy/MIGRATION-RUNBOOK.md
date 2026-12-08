# Migration runbook: RabbitMQ -> NATS JetStream

This runbook is the operator procedure matching the state machine implemented
in `internal/migrate`. Every step is reversible and safe with in-flight
traffic because mode changes are atomic config swaps; in-flight messages keep
running on the bus they arrived from and are acked/nacked there.

## Phases and operator-visible state

| Phase  | Legacy (RabbitMQ) consumer | New (JetStream) consumer | Producer writes      |
|--------|----------------------------|--------------------------|----------------------|
| legacy | receiving                  | stopped                  | RabbitMQ only        |
| dual   | receiving                  | receiving                | both buses           |
| new    | stopped (responsibility ended) | receiving             | JetStream only       |

Inspect live state at any time:

```bash
curl -s http://service:8080/migration/status | jq
```

The payload includes per-bus consumer state (`receiving` / `stopped` /
`draining` / `failed`), receive/ack/duplicate counters, in-flight counts and
per-customer ledger progress (`delivered_up_to`, blocked `pending` seqs,
`next_expected_seq`).

## Step 0 — Preconditions

1. Both queues, PostgreSQL and at least two service load containers are up
   (`docker compose -f deploy/docker-compose.yml up -d`).
2. JetStream stream `NOTIFICATIONS` exists with file storage and work-queue
   retention (the adapter auto-provisions it).
3. The service starts in `legacy` mode; `/migration/status` shows
   `legacy_bus.state = receiving`, `new_bus.state = stopped`.
4. Query path sanity: `GET /customers/<id>/deliveries` returns 200.

## Step 1 — Enable dual delivery

```bash
./migratectl -config /etc/notification/config.json -mode dual \
  -pid-file /run/notification.pid
# or, on each load container: kill -HUP <pid>
```

- The JetStream consumer starts first; RabbitMQ keeps receiving without a
  pause.
- Every notification is now published to both buses as **independent
  messages** (distinct UUID / broker delivery tag). Bus-local numbering is
  never used for identity — the logical key is `(customer_id, seq)`.
- Each bus copy is recorded and acked on its own bus only after the PostgreSQL
  ledger transaction commits. Verify dual visibility:

```bash
curl -s http://service:8080/migration/status | jq '.legacy_bus.state, .new_bus.state'
# both must be "receiving"; duplicate counters rise while both buses carry
# the same logical notifications; arrival_origins shows both buses per key.
```

Stay in dual mode long enough that every in-flight legacy message at the
moment of the switch has been settled (watch legacy `in_flight` reach zero and
the RabbitMQ queue drain).

## Step 2 — Drain the legacy backlog

Do not cut over while a customer has a gap on the legacy bus. For each
customer, check:

```bash
curl -s http://service:8080/customers/<id>/progress | jq
```

`pending` must be empty and `next_expected_seq == delivered_up_to + 1`.
Because the ledger only promotes contiguous seqs, even if JetStream already
holds later items, the visible delivery numbers stay contiguous; once the
missing legacy item arrives, the sweep books everything behind it in order,
each exactly once.

## Step 3 — Terminate legacy responsibility

```bash
./migratectl -config /etc/notification/config.json -mode new -pid-file /run/notification.pid
```

- The service drains the legacy consumer: it stops pulling new messages and
  waits for in-flight handlers to ack/nack before marking it stopped.
- JetStream is now the sole ingress. Notifications confirmed before this
  point remain deliverable through the query API because their committed
  delivery rows live in PostgreSQL, independent of RabbitMQ's lifecycle.
- RabbitMQ can be decommissioned after observing one full monitoring window
  with `legacy_bus.state = stopped` and zero legacy metrics movement.

## Rollback

Every transition is reversible: flip back to `dual` (or `legacy`) and SIGHUP.
Durable RabbitMQ queues and JetStream retention mean messages published but
not yet acked are redelivered on reconnect; the ledger deduplicates them, so
rollback never double-books a notification.

## Failure semantics

- A handler that cannot commit the ledger transaction nacks the message; the
  broker redelivers and the idempotent transaction makes the retry safe.
- Malformed payloads are acked (after logging) so they cannot jam a
  customer's head-of-line.
- A failed subscription surfaces as `state = failed` in the status endpoint
  and is retried by restarting/reloading; no message loss occurs because
  unacked messages stay on the broker.

## Load containers and config reload

Two containers (`service-a`, `service-b`) share the consumer groups. Reload
them one at a time: each SIGHUP atomically swaps the config snapshot while
the other container keeps consuming, so at least two customer streams always
have overlapping in-flight coverage throughout the window.
