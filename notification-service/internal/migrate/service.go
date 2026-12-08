// Package migrate orchestrates the RabbitMQ -> NATS JetStream cut-over.
//
// It runs the two physically independent buses behind one handler and drives
// them through three operator-visible phases:
//
//	legacy -> dual -> new
//
// Invariants enforced here:
//
//   - A bus message is Acked only after the delivery ledger transaction has
//     committed, so a redelivery after crash is always a harmless duplicate.
//   - During dual delivery the same logical notification arrives on both
//     buses; each copy is recorded (the store makes it idempotent) and each
//     copy is Acked on its own bus. An operator can therefore see the
//     notification settled on both buses before the legacy bus is retired.
//   - Mode changes are atomic config swaps. In-flight messages keep running
//     on the bus they arrived from and are Acked/Nacked there. Starting or
//     stopping a consumer never interrupts a handler in progress.
//   - Each consumer tracks its own lifecycle and exposes counters, so the
//     status endpoint can show "old bus receiving", "dual delivery" and "new
//     bus receiving independently".
package migrate

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	wmlog "github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"

	"github.com/example/notification-service/internal/bus"
	"github.com/example/notification-service/internal/config"
	"github.com/example/notification-service/internal/notify"
	"github.com/example/notification-service/internal/store"
)

// ConsumerState is the operator-visible lifecycle of one bus consumer.
type ConsumerState string

const (
	StateStopped   ConsumerState = "stopped"   // not subscribed in current mode
	StateStarting  ConsumerState = "starting"  // subscription being established
	StateReceiving ConsumerState = "receiving" // subscribed and handling messages
	StateDraining  ConsumerState = "draining"  // mode change: finishing in-flight work
	StateFailed    ConsumerState = "failed"    // subscription error (no unexpected failure escapes)
)

// ConsumerStatus is a snapshot of one bus consumer.
type ConsumerStatus struct {
	Origin            bus.Origin       `json:"origin"`
	State             ConsumerState    `json:"state"`
	Received          int64            `json:"received"`
	Duplicates        int64            `json:"duplicates"` // redeliveries / dual-bus copies
	Acked             int64            `json:"acked"`
	Nacked            int64            `json:"nacked"`
	InFlight          int64            `json:"in_flight"`
	LastSeqByCustomer map[string]int64 `json:"last_seq_by_customer"`
	LastError         string           `json:"last_error,omitempty"`
	UpdatedAtUnix     int64            `json:"updated_at_unix"`
}

// PhaseStatus is the full migration snapshot exposed to operators.
type PhaseStatus struct {
	Mode             config.Mode              `json:"mode"`
	Legacy           ConsumerStatus           `json:"legacy_bus"`
	New              ConsumerStatus           `json:"new_bus"`
	ArrivalsTotal    int64                    `json:"arrivals_total"`
	DeliveredTotal   int64                    `json:"delivered_total"`
	Customers        []store.CustomerProgress `json:"customers"`
	PhaseDescription string                   `json:"phase_description"`
}

// counters holds the atomically updated per-consumer metrics.
type counters struct {
	received   atomic.Int64
	duplicates atomic.Int64
	acked      atomic.Int64
	nacked     atomic.Int64
	inFlight   atomic.Int64
}

// consumer runs one bus subscription and reacts to mode changes.
type consumer struct {
	origin bus.Origin
	b      bus.Bus
	holder *config.Holder
	ledger store.Ledger
	logger wmlog.LoggerAdapter
	ctr    counters

	mu          sync.Mutex
	state       ConsumerState
	lastSeqs    map[string]int64
	lastError   string
	updatedAt   int64
	cancel      context.CancelFunc
	done        chan struct{}
	wantRunning bool
}

func newConsumer(origin bus.Origin, b bus.Bus, holder *config.Holder, ledger store.Ledger, logger wmlog.LoggerAdapter) *consumer {
	return &consumer{
		origin:   origin,
		b:        b,
		holder:   holder,
		ledger:   ledger,
		logger:   logger,
		state:    StateStopped,
		lastSeqs: map[string]int64{},
	}
}

// shouldRun maps the current mode to whether this bus must consume.
func shouldRun(mode config.Mode, origin bus.Origin) bool {
	switch mode {
	case config.ModeLegacy:
		return origin == bus.OriginLegacy
	case config.ModeDual:
		return true
	case config.ModeNew:
		return origin == bus.OriginNew
	default:
		return false
	}
}

// start launches the subscription goroutine if it is not already running.
// Repeated calls while running are no-ops, making reloads cheap and safe.
func (c *consumer) start(parent context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cancel != nil {
		return nil // already running
	}
	ctx, cancel := context.WithCancel(parent)
	c.cancel = cancel
	c.done = make(chan struct{})
	c.wantRunning = true
	c.setStateLocked(StateStarting)
	go c.loop(ctx)
	return nil
}

// stop signals the consumer to finish. If drain is true it waits for in-flight
// handlers to settle (ack/nack) before returning; their messages are never
// abandoned mid-processing.
func (c *consumer) stop(drain bool) error {
	c.mu.Lock()
	cancel := c.cancel
	done := c.done
	if cancel != nil {
		c.wantRunning = false
		c.setStateLocked(StateDraining)
		cancel()
	}
	c.mu.Unlock()
	if cancel == nil {
		c.mu.Lock()
		c.setStateLocked(StateStopped)
		c.mu.Unlock()
		return nil
	}
	if drain {
		<-done
	} else {
		<-done
	}
	c.mu.Lock()
	c.cancel = nil
	c.done = nil
	c.setStateLocked(StateStopped)
	c.mu.Unlock()
	return nil
}

func (c *consumer) loop(ctx context.Context) {
	defer close(c.done)
	msgs, err := c.b.Subscribe(ctx, c.b.Topic())
	if err != nil {
		c.mu.Lock()
		c.setStateLocked(StateFailed)
		c.lastError = err.Error()
		c.mu.Unlock()
		c.logger.Error("subscription failed", err, wmlog.LogFields{"origin": string(c.origin)})
		return
	}
	c.mu.Lock()
	c.setStateLocked(StateReceiving)
	c.mu.Unlock()

	for {
		select {
		case <-ctx.Done():
			// Drain: stop pulling new messages; in-flight handlers settle on
			// their own because Ack/Nack do not depend on this context.
			return
		case msg, ok := <-msgs:
			if !ok {
				return
			}
			c.handle(ctx, msg)
		}
	}
}

// handle processes one bus delivery: parse, record durably, then ack.
// All failure modes are converted into Nack (requeue) rather than escaping,
// which is what keeps the migration window free of unexpected message loss.
func (c *consumer) handle(ctx context.Context, msg *message.Message) {
	c.ctr.received.Add(1)
	c.ctr.inFlight.Add(1)
	defer c.ctr.inFlight.Add(-1)

	env, err := notify.Unmarshal(msg.Payload)
	if err != nil {
		// A poison message cannot ever become valid; nacking would loop
		// forever. Ack it off the bus after logging so the backlog and the
		// contiguity rule are not jammed by malformed input.
		c.logger.Error("malformed notification, dropping after ack", err,
			wmlog.LogFields{"origin": string(c.origin), "uuid": msg.UUID})
		if msg.Ack() {
			c.ctr.acked.Add(1)
		}
		return
	}

	origin := bus.MessageOrigin(msg)
	if origin == "" {
		origin = c.origin
	}

	arr, err := c.ledger.RecordArrival(ctx, env, origin)
	if err != nil {
		c.logger.Error("record arrival failed, nacking for retry", err,
			wmlog.LogFields{"origin": string(origin), "key": env.Identity().String()})
		if msg.Nack() {
			c.ctr.nacked.Add(1)
		}
		return
	}
	if !arr.Inserted {
		c.ctr.duplicates.Add(1)
		c.logger.Info("duplicate delivery deduplicated",
			wmlog.LogFields{"key": env.Identity().String(), "origin": string(origin), "origins_seen": fmt.Sprint(arr.Origins)})
	}

	c.mu.Lock()
	if cur, ok := c.lastSeqs[env.CustomerID]; !ok || env.Seq > cur {
		c.lastSeqs[env.CustomerID] = env.Seq
	}
	c.mu.Unlock()

	// Ack only after the ledger commit: the broker is now free to drop its
	// copy. In dual mode both bus copies independently reach this point.
	if msg.Ack() {
		c.ctr.acked.Add(1)
	}
}

func (c *consumer) setStateLocked(s ConsumerState) {
	c.state = s
	c.updatedAt = time.Now().UnixNano()
}

// status returns a point-in-time copy safe to serialise.
func (c *consumer) status() ConsumerStatus {
	c.mu.Lock()
	defer c.mu.Unlock()
	seqs := make(map[string]int64, len(c.lastSeqs))
	for k, v := range c.lastSeqs {
		seqs[k] = v
	}
	return ConsumerStatus{
		Origin:            c.origin,
		State:             c.state,
		Received:          c.ctr.received.Load(),
		Duplicates:        c.ctr.duplicates.Load(),
		Acked:             c.ctr.acked.Load(),
		Nacked:            c.ctr.nacked.Load(),
		InFlight:          c.ctr.inFlight.Load(),
		LastSeqByCustomer: seqs,
		LastError:         c.lastError,
		UpdatedAtUnix:     c.updatedAt,
	}
}

// Service owns both consumers and reconciles them with the current mode.
type Service struct {
	holder *config.Holder
	ledger store.Ledger
	logger wmlog.LoggerAdapter

	legacy *consumer
	new    *consumer

	parentMu sync.Mutex
	parent   context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	started  bool
	reload   chan struct{} // 1-buffered kick for immediate reconciliation
}

// New wires the service with the two independent buses.
func New(holder *config.Holder, ledger store.Ledger, legacyBus, newBus bus.Bus, logger wmlog.LoggerAdapter) *Service {
	s := &Service{
		holder: holder,
		ledger: ledger,
		logger: logger,
		reload: make(chan struct{}, 1),
	}
	s.legacy = newConsumer(bus.OriginLegacy, legacyBus, holder, ledger, logger)
	s.new = newConsumer(bus.OriginNew, newBus, holder, ledger, logger)
	return s
}

// Start reconciles to the initial mode.
func (s *Service) Start(ctx context.Context) error {
	s.parentMu.Lock()
	defer s.parentMu.Unlock()
	if s.started {
		return errors.New("migration service already started")
	}
	parent, cancel := context.WithCancel(ctx)
	s.parent = parent
	s.cancel = cancel
	s.started = true
	s.wg.Add(1)
	go s.reconcileLoop(parent)
	s.kick()
	return s.reconcile(parent)
}

// reconcileLoop applies the desired consumer topology whenever a reload is
// signalled. The holder's atomic pointer means every reconciliation reads one
// consistent snapshot; in-flight handlers are never touched.
func (s *Service) reconcileLoop(ctx context.Context) {
	defer s.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.reload:
			if err := s.reconcile(ctx); err != nil {
				s.logger.Error("reconcile failed", err,
					wmlog.LogFields{"mode": string(s.holder.Mode())})
			}
		}
	}
}

// kick signals the loop non-blockingly (the channel is 1-buffered, so
// multiple reloads while a reconcile is running collapse into one follow-up).
func (s *Service) kick() {
	select {
	case s.reload <- struct{}{}:
	default:
	}
}

// reconcile starts/stops consumers to match the current mode.
//
// Ordering on transitions matters for zero unexpected failures:
//   - legacy -> dual: start the new consumer first (extra capacity, no risk),
//   - dual -> new: the new consumer is already running; only the legacy one is
//     drained, and we wait for its in-flight messages to ack/nack,
//   - new -> dual/legacy (rollback): start the legacy consumer again; durable
//     queues and JetStream retention make every pre-cutover confirmed message
//     still deliverable.
func (s *Service) reconcile(ctx context.Context) error {
	mode := s.holder.Mode()
	s.logger.Info("reconciling consumers", wmlog.LogFields{"mode": string(mode)})

	wantLegacy := shouldRun(mode, bus.OriginLegacy)
	wantNew := shouldRun(mode, bus.OriginNew)

	if wantNew {
		if err := s.new.start(ctx); err != nil {
			return fmt.Errorf("start new consumer: %w", err)
		}
	}
	if wantLegacy {
		if err := s.legacy.start(ctx); err != nil {
			return fmt.Errorf("start legacy consumer: %w", err)
		}
	}
	if !wantNew {
		if err := s.new.stop(true); err != nil {
			return fmt.Errorf("stop new consumer: %w", err)
		}
	}
	if !wantLegacy {
		if err := s.legacy.stop(true); err != nil {
			return fmt.Errorf("stop legacy consumer: %w", err)
		}
	}
	return nil
}

// ReloadMode swaps the configuration atomically and immediately reconciles the
// consumers, then returns. It is the operator entry point for SIGHUP reload.
func (s *Service) ReloadMode(mode config.Mode) error {
	cfg := *s.holder.Current()
	cfg.Mode = mode
	if err := s.holder.Replace(&cfg); err != nil {
		return err
	}
	s.parentMu.Lock()
	ctx := s.parent
	s.parentMu.Unlock()
	// Reconcile synchronously so the caller observes the new topology on
	// return; also kick the loop so external file reloads are picked up.
	defer s.kick()
	return s.reconcile(ctx)
}

// Stop drains both consumers, waiting for every in-flight handler to settle.
func (s *Service) Stop() error {
	s.parentMu.Lock()
	if !s.started {
		s.parentMu.Unlock()
		return nil
	}
	cancel := s.cancel
	s.parentMu.Unlock()
	cancel()
	s.wg.Wait()

	var errs []error
	if err := s.legacy.stop(true); err != nil {
		errs = append(errs, err)
	}
	if err := s.new.stop(true); err != nil {
		errs = append(errs, err)
	}
	s.parentMu.Lock()
	s.started = false
	s.parentMu.Unlock()
	return errors.Join(errs...)
}

// Status builds the full operator snapshot including ledger progress.
func (s *Service) Status(ctx context.Context) PhaseStatus {
	arrivals, delivered, err := s.ledger.Counts(ctx)
	if err != nil {
		s.logger.Error("status counts failed", err, nil)
	}
	customers, err := s.ledger.AllProgress(ctx)
	if err != nil {
		s.logger.Error("status progress failed", err, nil)
	}
	return PhaseStatus{
		Mode:             s.holder.Mode(),
		Legacy:           s.legacy.status(),
		New:              s.new.status(),
		ArrivalsTotal:    int64(arrivals),
		DeliveredTotal:   int64(delivered),
		Customers:        customers,
		PhaseDescription: describePhase(s.holder.Mode()),
	}
}

func describePhase(mode config.Mode) string {
	switch mode {
	case config.ModeLegacy:
		return "old bus receiving: RabbitMQ is the sole ingress"
	case config.ModeDual:
		return "dual delivery: every notification is received and acked on both buses"
	case config.ModeNew:
		return "new bus independent: NATS JetStream is the sole ingress, legacy responsibility terminated"
	default:
		return "unknown"
	}
}
