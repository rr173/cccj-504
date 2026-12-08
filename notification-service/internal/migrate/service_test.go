package migrate_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/example/notification-service/internal/brokerfake"
	"github.com/example/notification-service/internal/bus"
	"github.com/example/notification-service/internal/config"
	"github.com/example/notification-service/internal/migrate"
	"github.com/example/notification-service/internal/notify"
	"github.com/example/notification-service/internal/query"
	"github.com/example/notification-service/internal/store"
)

const (
	topic = "notifications"
	group = "notification-workers"
)

type harness struct {
	t       *testing.T
	legacy  *brokerfake.FakeBus
	newBus  *brokerfake.FakeBus
	legacyG *brokerfake.GroupedBus
	newG    *brokerfake.GroupedBus
	ledger  *store.MemoryStore
	holder  *config.Holder
	svc     *migrate.Service
	prod    *migrate.Producer
	seqer   *notify.MemorySequencer
	server  *httptest.Server
}

func newHarness(t *testing.T, mode config.Mode) *harness {
	t.Helper()
	cfg := testConfig(mode)
	holder := config.NewHolder(cfg)
	ledger := store.NewMemoryStore()
	logger := watermill.NopLogger{}

	legacy := brokerfake.New(bus.OriginLegacy, topic)
	newBus := brokerfake.New(bus.OriginNew, topic)
	legacyG := brokerfake.NewGrouped(legacy, group)
	newG := brokerfake.NewGrouped(newBus, group)

	svc := migrate.New(holder, ledger, legacyG, newG, logger)
	require.NoError(t, svc.Start(context.Background()))
	t.Cleanup(func() {
		_ = svc.Stop()
		_ = legacy.Close()
		_ = newBus.Close()
	})

	prod := migrate.NewProducer(holder, legacyG, newG, logger)
	api := httptest.NewServer(query.NewAPI(ledger, svc))
	t.Cleanup(api.Close)

	return &harness{
		t: t, legacy: legacy, newBus: newBus, legacyG: legacyG, newG: newG,
		ledger: ledger, holder: holder, svc: svc, prod: prod,
		seqer: notify.NewMemorySequencer(), server: api,
	}
}

func testConfig(mode config.Mode) *config.Config {
	return &config.Config{
		Mode: mode,
		AMQP: config.AMQPConfig{
			URL: "amqp://rabbitmq:5672/", Topic: topic, ConsumerGroup: group, Prefetch: 32,
		},
		NATS: config.NATSConfig{
			URL: "nats://nats:4222", Stream: "NOTIFICATIONS", Topic: topic,
			ConsumerGroup: group, Durable: "notification-workers",
		},
		Postgres: config.PostgresConfig{URL: "postgres://postgres:5432/notifications"},
	}
}

func (h *harness) publish(ctx context.Context, customer string, body string) notify.Envelope {
	h.t.Helper()
	seq, err := h.seqer.Next(ctx, customer)
	require.NoError(h.t, err)
	env := notify.Envelope{CustomerID: customer, Seq: seq, Body: body}
	require.NoError(h.t, h.prod.Publish(ctx, env))
	return env
}

// publishRaw injects an arbitrary seq to simulate out-of-order arrival / gaps.
func (h *harness) publishRaw(ctx context.Context, customer string, seq int64, origin bus.Origin) {
	h.t.Helper()
	env := notify.Envelope{CustomerID: customer, Seq: seq, Body: fmt.Sprintf("n-%d", seq)}
	payload, err := env.Marshal()
	require.NoError(h.t, err)
	msg := messageWithOrigin(origin, payload)
	switch origin {
	case bus.OriginLegacy:
		require.NoError(h.t, h.legacy.Publish(topic, msg))
	case bus.OriginNew:
		require.NoError(h.t, h.newBus.Publish(topic, msg))
	default:
		h.t.Fatalf("unknown origin %q", origin)
	}
}

func messageWithOrigin(origin bus.Origin, payload []byte) *message.Message {
	m := message.NewMessage(watermill.NewUUID(), payload)
	m.Metadata[bus.MetadataOrigin] = string(origin)
	return m
}

func newMsg(payload []byte) *message.Message {
	return message.NewMessage(watermill.NewUUID(), payload)
}

func (h *harness) waitDelivered(customer string, want int64) []store.DeliveredRow {
	h.t.Helper()
	var rows []store.DeliveredRow
	require.Eventually(h.t, func() bool {
		var err error
		rows, err = h.ledger.Delivered(context.Background(), customer, 0)
		require.NoError(h.t, err)
		return int64(len(rows)) == want
	}, 5*time.Second, 20*time.Millisecond, "customer %s did not reach %d delivered", customer, want)
	return rows
}

func (h *harness) waitAckedOnBoth(env notify.Envelope) {
	h.t.Helper()
	// The producer creates one UUID per bus; we don't know them here, so use
	// origin arrival records in the ledger as the dual-visibility proof, plus
	// bus empty-queue assertions at test scope.
	require.Eventually(h.t, func() bool {
		origins, err := h.ledger.ArrivalOrigins(context.Background(), env.Identity())
		require.NoError(h.t, err)
		return len(origins) == 2
	}, 5*time.Second, 20*time.Millisecond)
}

func (h *harness) status() migrate.PhaseStatus {
	h.t.Helper()
	return h.svc.Status(context.Background())
}

func (h *harness) getJSON(path string, v any) {
	h.t.Helper()
	resp, err := http.Get(h.server.URL + path)
	require.NoError(h.t, err)
	defer resp.Body.Close()
	require.Equal(h.t, http.StatusOK, resp.StatusCode)
	require.NoError(h.t, json.NewDecoder(resp.Body).Decode(v))
}

// TestPhase_LegacyReceiving: only the old bus consumes and acks.
func TestPhaseLegacyReceiving(t *testing.T) {
	h := newHarness(t, config.ModeLegacy)
	ctx := context.Background()

	env := h.publish(ctx, "acme", "welcome")
	rows := h.waitDelivered("acme", 1)
	assert.Equal(t, int64(1), rows[0].Seq)

	st := h.status()
	assert.Equal(t, config.ModeLegacy, st.Mode)
	assert.Equal(t, migrate.StateReceiving, st.Legacy.State)
	assert.Equal(t, migrate.StateStopped, st.New.State)
	require.Eventually(t, func() bool { return h.legacy.PendingCount() == 0 }, time.Second, 10*time.Millisecond)
	assert.Equal(t, 0, h.newBus.PendingCount(), "new bus never received anything in legacy mode")

	// Query API reads from the ledger only.
	var delivered struct {
		Deliveries []store.DeliveredRow `json:"deliveries"`
	}
	h.getJSON("/customers/acme/deliveries", &delivered)
	require.Len(t, delivered.Deliveries, 1)
	assert.Equal(t, env.Body, delivered.Deliveries[0].Body)
}

// TestPhase_DualDeliveryAckedOnBothBuses: a notification successfully
// processed during dual delivery is visible and settled on both buses.
func TestPhaseDualDeliveryAckedOnBothBuses(t *testing.T) {
	h := newHarness(t, config.ModeDual)
	ctx := context.Background()

	env := h.publish(ctx, "globex", "dual")
	h.waitDelivered("globex", 1)
	h.waitAckedOnBoth(env)

	st := h.status()
	assert.Equal(t, migrate.StateReceiving, st.Legacy.State)
	assert.Equal(t, migrate.StateReceiving, st.New.State)

	origins, err := h.ledger.ArrivalOrigins(ctx, env.Identity())
	require.NoError(t, err)
	assert.ElementsMatch(t, []bus.Origin{bus.OriginLegacy, bus.OriginNew}, origins)

	// Both independent buses must have accepted an ack.
	require.Eventually(t, func() bool {
		return h.legacy.PendingCount() == 0 && h.newBus.PendingCount() == 0
	}, 2*time.Second, 10*time.Millisecond)

	arrivals, delivered, err := h.ledger.Counts(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, arrivals, "one logical notification despite two bus copies")
	assert.Equal(t, 1, delivered, "booked exactly once")
}

// TestPhase_NewBusIndependent: after cut-over only JetStream ingests; the
// legacy consumer is stopped and its responsibility is terminated.
func TestPhaseNewBusIndependent(t *testing.T) {
	h := newHarness(t, config.ModeNew)
	ctx := context.Background()

	env := h.publish(ctx, "initech", "new world")
	h.waitDelivered("initech", 1)

	st := h.status()
	assert.Equal(t, config.ModeNew, st.Mode)
	assert.Equal(t, migrate.StateStopped, st.Legacy.State)
	assert.Equal(t, migrate.StateReceiving, st.New.State)
	assert.Equal(t, 0, h.legacy.PendingCount())
	origins, err := h.ledger.ArrivalOrigins(ctx, env.Identity())
	require.NoError(t, err)
	assert.Equal(t, []bus.Origin{bus.OriginNew}, origins)
}

// TestGap_BlocksCustomerOnly: a missing seq freezes that customer's later
// notifications while another customer continues to be delivered.
func TestGapBlocksCustomerOnly(t *testing.T) {
	h := newHarness(t, config.ModeDual)
	ctx := context.Background()

	// Customer gap-co: 1 and 3 arrive, 2 missing.
	h.publishRaw(ctx, "gap-co", 1, bus.OriginLegacy)
	h.publishRaw(ctx, "gap-co", 3, bus.OriginNew)
	// Customer flow-co: full 1..3.
	for seq := int64(1); seq <= 3; seq++ {
		h.publishRaw(ctx, "flow-co", seq, bus.OriginLegacy)
	}

	gapRows := h.waitDelivered("gap-co", 1)
	_ = gapRows
	flowRows := h.waitDelivered("flow-co", 3)
	assert.Len(t, flowRows, 3)

	// Give the gap customer time to prove seq 3 never becomes visible.
	time.Sleep(200 * time.Millisecond)
	blocked, err := h.ledger.Delivered(ctx, "gap-co", 0)
	require.NoError(t, err)
	require.Len(t, blocked, 1)
	assert.Equal(t, int64(1), blocked[0].Seq)

	progress, err := h.ledger.Progress(ctx, "gap-co")
	require.NoError(t, err)
	assert.Equal(t, []int64{3}, progress.Pending)
	assert.Equal(t, int64(2), progress.NextExpectedSeq)

	// Fill the gap: 2 and 3 become visible contiguously, exactly once each.
	h.publishRaw(ctx, "gap-co", 2, bus.OriginNew)
	rows := h.waitDelivered("gap-co", 3)
	for i, r := range rows {
		assert.Equal(t, int64(i+1), r.Seq)
	}
	_, delivered, err := h.ledger.Counts(ctx)
	require.NoError(t, err)
	assert.Equal(t, 6, delivered, "3 gap-co + 3 flow-co, no duplicates")
}

// TestBacklogOnLegacy_ContiguousAccounting: the legacy bus is backlogged and
// JetStream already holds later items, but the visible ledger for the
// customer must stay contiguous and eventually book every seq once.
func TestBacklogOnLegacyContiguousAccounting(t *testing.T) {
	// Start in legacy mode with a stalled consumer by pre-loading the legacy
	// durable queue BEFORE starting the service.
	cfg := testConfig(config.ModeLegacy)
	holder := config.NewHolder(cfg)
	ledger := store.NewMemoryStore()
	logger := watermill.NopLogger{}
	legacy := brokerfake.New(bus.OriginLegacy, topic)
	newBus := brokerfake.New(bus.OriginNew, topic)
	legacyG := brokerfake.NewGrouped(legacy, group)
	newG := brokerfake.NewGrouped(newBus, group)

	// Backlog: seq 1..4 sitting unconsumed on the old bus.
	ctx := context.Background()
	for seq := int64(1); seq <= 4; seq++ {
		env := notify.Envelope{CustomerID: "backlog-co", Seq: seq, Body: fmt.Sprintf("old-%d", seq)}
		payload, err := env.Marshal()
		require.NoError(t, err)
		require.NoError(t, legacy.Publish(topic, messageWithOrigin(bus.OriginLegacy, payload)))
	}
	// New bus already received later items (seq 3..5) via dual publishing
	// from another producer wave.
	for seq := int64(3); seq <= 5; seq++ {
		env := notify.Envelope{CustomerID: "backlog-co", Seq: seq, Body: fmt.Sprintf("new-%d", seq)}
		payload, err := env.Marshal()
		require.NoError(t, err)
		require.NoError(t, newBus.Publish(topic, messageWithOrigin(bus.OriginNew, payload)))
	}

	svc := migrate.New(holder, ledger, legacyG, newG, logger)
	require.NoError(t, svc.Start(ctx))
	t.Cleanup(func() { _ = svc.Stop(); _ = legacy.Close(); _ = newBus.Close() })

	// Move straight to dual so both buses drain concurrently.
	require.NoError(t, svc.ReloadMode(config.ModeDual))

	// At every intermediate step the visible prefix must be contiguous:
	// poll and assert seqs are exactly 1..N.
	deadline := time.Now().Add(5 * time.Second)
	var lastLen int
	for time.Now().Before(deadline) {
		rows, err := ledger.Delivered(ctx, "backlog-co", 0)
		require.NoError(t, err)
		for i, r := range rows {
			assert.Equal(t, int64(i+1), r.Seq, "visible ledger must never contain a hole")
		}
		lastLen = len(rows)
		if len(rows) == 5 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	assert.Equal(t, 5, lastLen, "all five seqs eventually booked")

	arrivals, delivered, err := ledger.Counts(ctx)
	require.NoError(t, err)
	assert.Equal(t, 5, arrivals)
	assert.Equal(t, 5, delivered, "each confirmed notification booked once")
}

// TestHotReload_OverlappingInFlightNoUnexpectedFailures: at least two
// customers have in-flight requests while the mode is reloaded through all
// phases; every message is eventually accounted, no message is lost.
func TestHotReloadOverlappingInFlight(t *testing.T) {
	h := newHarness(t, config.ModeLegacy)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const customers = 3
	const perCustomer = 40
	var wg sync.WaitGroup
	for c := 0; c < customers; c++ {
		customerID := fmt.Sprintf("hot-%d", c)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perCustomer; i++ {
				select {
				case <-ctx.Done():
					return
				default:
				}
				h.publish(ctx, customerID, "x")
				time.Sleep(5 * time.Millisecond)
			}
		}()
	}

	// Reload through the whole migration while producers keep sending.
	phases := []config.Mode{config.ModeDual, config.ModeNew, config.ModeDual, config.ModeLegacy, config.ModeDual, config.ModeNew}
	for _, mode := range phases {
		time.Sleep(60 * time.Millisecond)
		require.NoError(t, h.svc.ReloadMode(mode), "reload to %s must not fail", mode)
		st := h.status()
		assert.Equal(t, mode, st.Mode)
	}

	wg.Wait()
	for c := 0; c < customers; c++ {
		customerID := fmt.Sprintf("hot-%d", c)
		rows := h.waitDelivered(customerID, int64(perCustomer))
		for i, r := range rows {
			assert.Equal(t, int64(i+1), r.Seq)
		}
	}
	arrivals, delivered, err := h.ledger.Counts(ctx)
	require.NoError(t, err)
	assert.Equal(t, customers*perCustomer, arrivals)
	assert.Equal(t, customers*perCustomer, delivered, "exactly-once across reloads")

	// No consumer should be in failed state.
	st := h.status()
	assert.NotEqual(t, migrate.StateFailed, st.Legacy.State)
	assert.NotEqual(t, migrate.StateFailed, st.New.State)
}

// TestRedeliveryIsIdempotent: nacking before the ledger commit, then
// redelivering, books the notification exactly once.
func TestRedeliveryIsIdempotent(t *testing.T) {
	h := newHarness(t, config.ModeLegacy)
	ctx := context.Background()
	env := notify.Envelope{CustomerID: "redel", Seq: 1, Body: "once"}
	payload, err := env.Marshal()
	require.NoError(t, err)

	require.NoError(t, h.legacy.Publish(topic, messageWithOrigin(bus.OriginLegacy, payload)))
	// The service acks the first delivery normally. Then simulate a broker
	// redelivery of the same message (at-least-once): publish again with the
	// same logical content but a fresh broker UUID, as a real broker would.
	h.waitDelivered("redel", 1)
	redel := newMsg(payload)
	redel.Metadata[bus.MetadataOrigin] = string(bus.OriginLegacy)
	require.NoError(t, h.legacy.Publish(topic, redel))

	require.Eventually(t, func() bool {
		arrivals, delivered, err := h.ledger.Counts(ctx)
		return err == nil && arrivals == 1 && delivered == 1 && h.legacy.PendingCount() == 0
	}, 2*time.Second, 10*time.Millisecond)

	st := h.status()
	assert.GreaterOrEqual(t, st.Legacy.Duplicates, int64(1))
}

// TestStatusEndpointExposesPhases: the operator endpoint shows the three
// documented phases with consumer lifecycle and per-customer progress.
func TestStatusEndpointExposesPhases(t *testing.T) {
	h := newHarness(t, config.ModeLegacy)
	ctx := context.Background()
	h.publish(ctx, "status-co", "a")
	h.waitDelivered("status-co", 1)

	var st migrate.PhaseStatus
	h.getJSON("/migration/status", &st)
	assert.Equal(t, config.ModeLegacy, st.Mode)
	assert.Equal(t, "receiving", string(st.Legacy.State))
	assert.Contains(t, st.PhaseDescription, "old bus receiving")
	require.NotEmpty(t, st.Customers)

	require.NoError(t, h.svc.ReloadMode(config.ModeDual))
	h.getJSON("/migration/status", &st)
	assert.Equal(t, config.ModeDual, st.Mode)
	assert.Equal(t, "receiving", string(st.New.State))
	assert.Contains(t, st.PhaseDescription, "dual delivery")

	require.NoError(t, h.svc.ReloadMode(config.ModeNew))
	h.getJSON("/migration/status", &st)
	assert.Equal(t, config.ModeNew, st.Mode)
	assert.Equal(t, "stopped", string(st.Legacy.State))
	assert.Contains(t, st.PhaseDescription, "new bus independent")
}

// TestConfirmedNotificationsSurviveLegacyRetirement: notifications acked
// before the cut-over stay query-deliverable after the legacy bus stops.
func TestConfirmedNotificationsSurviveLegacyRetirement(t *testing.T) {
	h := newHarness(t, config.ModeDual)
	ctx := context.Background()

	for seq := int64(1); seq <= 4; seq++ {
		env := notify.Envelope{CustomerID: "survivor", Seq: seq, Body: fmt.Sprintf("m%d", seq)}
		payload, err := env.Marshal()
		require.NoError(t, err)
		// Only on the legacy bus, like notifications confirmed pre-migration.
		require.NoError(t, h.legacy.Publish(topic, messageWithOrigin(bus.OriginLegacy, payload)))
	}
	h.waitDelivered("survivor", 4)

	// Terminate legacy responsibility.
	require.NoError(t, h.svc.ReloadMode(config.ModeNew))
	time.Sleep(150 * time.Millisecond)

	// The query side (Postgres in prod, memory here) still serves all four.
	var delivered struct {
		Deliveries []store.DeliveredRow `json:"deliveries"`
	}
	h.getJSON("/customers/survivor/deliveries", &delivered)
	require.Len(t, delivered.Deliveries, 4)
	for i, r := range delivered.Deliveries {
		assert.Equal(t, int64(i+1), r.Seq)
	}

	// And new notifications keep flowing solely over JetStream.
	h.publishRaw(ctx, "survivor", 5, bus.OriginNew)
	rows := h.waitDelivered("survivor", 5)
	assert.Equal(t, int64(5), rows[4].Seq)
}
