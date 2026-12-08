//go:build !amqp || !jetstream

// Default build: independent in-memory buses. This keeps the binary runnable
// in environments without RabbitMQ/NATS (local trial, CI unit jobs); the
// production deployment uses the `amqp,jetstream` build tags.

package main

import (
	"github.com/ThreeDotsLabs/watermill"

	"github.com/example/notification-service/internal/brokerfake"
	"github.com/example/notification-service/internal/bus"
	"github.com/example/notification-service/internal/config"
)

func buildBuses(cfg *config.Config, _ watermill.LoggerAdapter) (bus.Bus, bus.Bus, error) {
	legacy := brokerfake.NewGrouped(
		brokerfake.New(bus.OriginLegacy, cfg.AMQP.Topic),
		cfg.AMQP.ConsumerGroup,
	)
	newBus := brokerfake.NewGrouped(
		brokerfake.New(bus.OriginNew, cfg.NATS.Topic),
		cfg.NATS.ConsumerGroup,
	)
	return legacy, newBus, nil
}
