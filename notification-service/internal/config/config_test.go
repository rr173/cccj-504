package config_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/example/notification-service/internal/config"
)

func sampleConfig(mode config.Mode) *config.Config {
	return &config.Config{
		Mode: mode,
		AMQP: config.AMQPConfig{
			URL: "amqp://localhost/", Topic: "notifications", ConsumerGroup: "g", Prefetch: 10,
		},
		NATS: config.NATSConfig{
			URL: "nats://localhost", Stream: "S", Topic: "notifications",
			ConsumerGroup: "g", Durable: "d",
		},
		Postgres: config.PostgresConfig{URL: "postgres://localhost/db"},
	}
}

func TestModeValidation(t *testing.T) {
	assert.True(t, config.ModeLegacy.Valid())
	assert.True(t, config.ModeDual.Valid())
	assert.True(t, config.ModeNew.Valid())
	assert.False(t, config.Mode(" sideways").Valid())
}

func TestHolderAtomicSwap(t *testing.T) {
	h := config.NewHolder(sampleConfig(config.ModeLegacy))
	assert.Equal(t, config.ModeLegacy, h.Mode())

	require.NoError(t, h.Replace(sampleConfig(config.ModeDual)))
	assert.Equal(t, config.ModeDual, h.Mode())

	// Invalid replacement is rejected and the previous snapshot survives.
	bad := sampleConfig(config.ModeNew)
	bad.Postgres.URL = ""
	require.Error(t, h.Replace(bad))
	assert.Equal(t, config.ModeDual, h.Mode())
}

func TestReloadFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	cfg := sampleConfig(config.ModeLegacy)
	raw, err := json.Marshal(cfg)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0o644))

	h := config.NewHolder(cfg)
	mode, err := h.ReloadFile(path)
	require.NoError(t, err)
	assert.Equal(t, config.ModeLegacy, mode)

	cfg2 := sampleConfig(config.ModeNew)
	raw2, err := json.Marshal(cfg2)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw2, 0o644))
	mode, err = h.ReloadFile(path)
	require.NoError(t, err)
	assert.Equal(t, config.ModeNew, mode)
	assert.Equal(t, config.ModeNew, h.Current().Mode)
}

// TestHolderConcurrentReadersDuringSwap mirrors in-flight requests reading the
// mode while a reload happens: no torn reads, no data races under -race.
func TestHolderConcurrentReadersDuringSwap(t *testing.T) {
	h := config.NewHolder(sampleConfig(config.ModeLegacy))
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					mode := h.Mode()
					assert.True(t, mode.Valid())
				}
			}
		}()
	}
	for _, mode := range []config.Mode{config.ModeDual, config.ModeNew, config.ModeLegacy} {
		require.NoError(t, h.Replace(sampleConfig(mode)))
	}
	close(stop)
	wg.Wait()
}
