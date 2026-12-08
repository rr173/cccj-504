package notify_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/example/notification-service/internal/notify"
)

func TestSequencerStartsAtOneAndIsPerCustomer(t *testing.T) {
	s := notify.NewMemorySequencer()
	ctx := context.Background()

	for customer, want := range map[string][]int64{
		"a": {1, 2, 3},
		"b": {1, 2},
	} {
		for _, seq := range want {
			got, err := s.Next(ctx, customer)
			require.NoError(t, err)
			assert.Equal(t, seq, got)
		}
	}

	_, err := s.Next(ctx, "")
	assert.Error(t, err)
}

func TestEnvelopeIdentityIndependentOfBus(t *testing.T) {
	e1 := notify.Envelope{CustomerID: "c", Seq: 7, Body: "x"}
	e2 := notify.Envelope{CustomerID: "c", Seq: 7, Body: "x"}
	assert.Equal(t, e1.Identity(), e2.Identity())

	raw, err := e1.Marshal()
	require.NoError(t, err)
	back, err := notify.Unmarshal(raw)
	require.NoError(t, err)
	assert.Equal(t, e1, back)

	_, err = notify.Unmarshal([]byte(`{"customer_id":"c","seq":0,"body":""}`))
	assert.Error(t, err)
	_, err = notify.Unmarshal([]byte(`{not json`))
	assert.Error(t, err)
}
