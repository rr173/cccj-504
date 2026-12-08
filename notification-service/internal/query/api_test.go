package query_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ThreeDotsLabs/watermill"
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

func TestQueryAPIReadsLedgerOnly(t *testing.T) {
	cfg := &config.Config{
		Mode:     config.ModeDual,
		AMQP:     config.AMQPConfig{Topic: "t", ConsumerGroup: "g"},
		NATS:     config.NATSConfig{Stream: "s", Topic: "t", ConsumerGroup: "g", Durable: "d"},
		Postgres: config.PostgresConfig{URL: "postgres://x"},
	}
	holder := config.NewHolder(cfg)
	ledger := store.NewMemoryStore()
	logger := watermill.NopLogger{}
	legacy := brokerfake.NewGrouped(brokerfake.New(bus.OriginLegacy, "t"), "g")
	newBus := brokerfake.NewGrouped(brokerfake.New(bus.OriginNew, "t"), "g")
	svc := migrate.New(holder, ledger, legacy, newBus, logger)
	require.NoError(t, svc.Start(context.Background()))
	t.Cleanup(func() { _ = svc.Stop() })

	handler := query.NewAPI(ledger, svc)
	server := httptest.NewServer(handler)
	defer server.Close()

	// Book two contiguous notifications directly through the ledger.
	ctx := context.Background()
	for seq := int64(1); seq <= 2; seq++ {
		_, err := ledger.RecordArrival(ctx,
			notify.Envelope{CustomerID: "reader", Seq: seq, Body: "b"}, bus.OriginNew)
		require.NoError(t, err)
	}

	resp, err := http.Get(server.URL + "/customers/reader/deliveries")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var body struct {
		CustomerID string               `json:"customer_id"`
		Deliveries []store.DeliveredRow `json:"deliveries"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	assert.Equal(t, "reader", body.CustomerID)
	require.Len(t, body.Deliveries, 2)
	assert.Equal(t, int64(1), body.Deliveries[0].Seq)
	assert.Equal(t, int64(2), body.Deliveries[1].Seq)

	// Progress endpoint.
	progResp, err := http.Get(server.URL + "/customers/reader/progress")
	require.NoError(t, err)
	defer progResp.Body.Close()
	var progress store.CustomerProgress
	require.NoError(t, json.NewDecoder(progResp.Body).Decode(&progress))
	assert.Equal(t, int64(2), progress.DeliveredUpTo)
	assert.Equal(t, int64(3), progress.NextExpectedSeq)

	// Health and migration status.
	healthResp, err := http.Get(server.URL + "/health")
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, healthResp.StatusCode)
	healthResp.Body.Close()

	statusResp, err := http.Get(server.URL + "/migration/status")
	require.NoError(t, err)
	defer statusResp.Body.Close()
	var st migrate.PhaseStatus
	require.NoError(t, json.NewDecoder(statusResp.Body).Decode(&st))
	assert.Equal(t, config.ModeDual, st.Mode)
	assert.Equal(t, int64(2), st.DeliveredTotal)

	// Bad input is a clean 400, not an unexpected failure.
	badResp, err := http.Get(server.URL + "/customers/reader/deliveries?limit=bogus")
	require.NoError(t, err)
	assert.Equal(t, http.StatusBadRequest, badResp.StatusCode)
	badResp.Body.Close()
}
