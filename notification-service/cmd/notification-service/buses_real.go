//go:build amqp && jetstream

// Production wiring: real RabbitMQ and NATS JetStream via Watermill adapters.

package main

import (
	"github.com/ThreeDotsLabs/watermill"

	"github.com/example/notification-service/internal/bus"
	"github.com/example/notification-service/internal/bus/busamqp"
	"github.com/example/notification-service/internal/bus/busnats"
	"github.com/example/notification-service/internal/config"
)

func buildBuses(cfg *config.Config, logger watermill.LoggerAdapter) (bus.Bus, bus.Bus, error) {
	legacy, err := busamqp.New(cfg.AMQP.URL, cfg.AMQP.Topic, cfg.AMQP.ConsumerGroup, logger)
	if err != nil {
		return nil, nil, err
	}
	newBus, err := busnats.New(
		cfg.NATS.URL, cfg.NATS.Stream, cfg.NATS.Topic,
		cfg.NATS.Durable, cfg.NATS.ConsumerGroup, logger,
	)
	if err != nil {
		_ = legacy.Close()
		return nil, nil, err
	}
	return legacy, newBus, nil
}
