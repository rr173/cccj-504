// Package config defines the runtime configuration of the notification
// service and its hot-reloading mechanism.
//
// The migration is driven by a single Mode value:
//
//   - ModeLegacy: only the legacy bus (RabbitMQ) is consumed.
//   - ModeDual:   both buses are consumed; producers publish to both.
//   - ModeNew:    only the new bus (NATS JetStream) is consumed.
//
// Reloading the file while the service is running only swaps the mode and
// connection parameters. In-flux requests keep running against the buses
// they were received from; no handler is restarted mid-message.
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"sync/atomic"
)

// Mode names the migration phase. The string values are part of the
// operator-facing API (config file and status endpoint).
type Mode string

const (
	ModeLegacy Mode = "legacy" // old bus only (RabbitMQ)
	ModeDual   Mode = "dual"   // dual delivery, both buses live
	ModeNew    Mode = "new"    // new bus only (NATS JetStream)
)

// Valid reports whether m is a recognised migration mode.
func (m Mode) Valid() bool {
	switch m {
	case ModeLegacy, ModeDual, ModeNew:
		return true
	default:
		return false
	}
}

// AMQPConfig holds RabbitMQ connection settings.
type AMQPConfig struct {
	URL           string `json:"url"`
	Topic         string `json:"topic"`
	ConsumerGroup string `json:"consumer_group"`
	Prefetch      int    `json:"prefetch"`
}

// NATSConfig holds NATS JetStream connection settings.
type NATSConfig struct {
	URL           string `json:"url"`
	Stream        string `json:"stream"`
	Topic         string `json:"topic"`
	ConsumerGroup string `json:"consumer_group"`
	Durable       string `json:"durable"`
}

// PostgresConfig holds the delivery-record database settings.
type PostgresConfig struct {
	URL             string `json:"url"`
	MaxOpenConns    int    `json:"max_open_conns"`
	NotifyQueueName string `json:"notify_queue_name"`
}

// Config is the full on-disk configuration document.
type Config struct {
	Mode     Mode           `json:"mode"`
	AMQP     AMQPConfig     `json:"amqp"`
	NATS     NATSConfig     `json:"nats"`
	Postgres PostgresConfig `json:"postgres"`
}

// Validate checks internal consistency of the configuration.
func (c *Config) Validate() error {
	if !c.Mode.Valid() {
		return fmt.Errorf("unknown migration mode %q", c.Mode)
	}
	if c.AMQP.Topic == "" {
		return fmt.Errorf("amqp.topic is required")
	}
	if c.NATS.Stream == "" || c.NATS.Topic == "" {
		return fmt.Errorf("nats.stream and nats.topic are required")
	}
	if c.Postgres.URL == "" {
		return fmt.Errorf("postgres.url is required")
	}
	return nil
}

// LoadFile reads and validates a JSON configuration file.
func LoadFile(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}
	cfg := &Config{}
	if err := json.Unmarshal(raw, cfg); err != nil {
		return nil, fmt.Errorf("parse config %q: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Holder is an atomically-swappable, concurrency-safe pointer to the current
// configuration. Hot reload replaces the pointer in one atomic operation, so
// every request observes a fully consistent snapshot.
type Holder struct {
	v atomic.Pointer[Config]
}

// NewHolder stores the initial configuration.
func NewHolder(cfg *Config) *Holder {
	h := &Holder{}
	h.v.Store(cfg)
	return h
}

// Current returns the active configuration snapshot.
func (h *Holder) Current() *Config {
	return h.v.Load()
}

// Mode returns the active migration mode; it is a single-word read on the hot
// path of every message.
func (h *Holder) Mode() Mode {
	return h.v.Load().Mode
}

// Replace atomically installs a new configuration after validation.
func (h *Holder) Replace(cfg *Config) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	h.v.Store(cfg)
	return nil
}

// ReloadFile loads the file and swaps it in without disturbing running
// handlers. It returns the newly active mode.
func (h *Holder) ReloadFile(path string) (Mode, error) {
	cfg, err := LoadFile(path)
	if err != nil {
		return "", err
	}
	if err := h.Replace(cfg); err != nil {
		return "", err
	}
	return cfg.Mode, nil
}
