// Package migrate: producer side of the migration.
//
// A Producer emits notification envelopes according to the current mode:
//
//   - legacy: publish to RabbitMQ only,
//   - dual:   publish to both buses, each getting its own Watermill message
//     (independent UUID and independent broker delivery tag), so bus-local
//     numbering can never be mistaken for the logical (customer, seq)
//     identity,
//   - new:    publish to NATS JetStream only.
//
// Dual publish is ordered and fails loudly if either broker rejects the write;
// callers retry as a unit and the consumer-side dedup makes retries safe.
package migrate

import (
	"context"
	"fmt"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"

	"github.com/example/notification-service/internal/bus"
	"github.com/example/notification-service/internal/config"
	"github.com/example/notification-service/internal/notify"
)

// Producer writes notifications to the bus topology of the current mode.
type Producer struct {
	holder *config.Holder
	legacy bus.Publisher
	new    bus.Publisher
	logger watermill.LoggerAdapter
}

// NewProducer wires the two independent publishers.
func NewProducer(holder *config.Holder, legacy, new bus.Publisher, logger watermill.LoggerAdapter) *Producer {
	return &Producer{holder: holder, legacy: legacy, new: new, logger: logger}
}

// Publish sends one envelope. In dual mode two independent Watermill messages
// are constructed (different UUIDs), one per bus, and both must be accepted
// before the call returns success.
func (p *Producer) Publish(_ context.Context, env notify.Envelope) error {
	payload, err := env.Marshal()
	if err != nil {
		return err
	}
	mode := p.holder.Mode()
	switch mode {
	case config.ModeLegacy:
		msg := newBusMessage(bus.OriginLegacy, payload)
		if err := p.legacy.Publish(p.holder.Current().AMQP.Topic, msg); err != nil {
			return fmt.Errorf("publish to legacy bus: %w", err)
		}
	case config.ModeDual:
		// Separate messages per bus: broker identity (UUID, delivery tag,
		// JetStream sequence) must never be shared or compared across buses.
		legacyMsg := newBusMessage(bus.OriginLegacy, payload)
		newMsg := newBusMessage(bus.OriginNew, payload)
		if err := p.legacy.Publish(p.holder.Current().AMQP.Topic, legacyMsg); err != nil {
			return fmt.Errorf("dual publish to legacy bus: %w", err)
		}
		if err := p.new.Publish(p.holder.Current().NATS.Topic, newMsg); err != nil {
			return fmt.Errorf("dual publish to new bus: %w", err)
		}
	case config.ModeNew:
		msg := newBusMessage(bus.OriginNew, payload)
		if err := p.new.Publish(p.holder.Current().NATS.Topic, msg); err != nil {
			return fmt.Errorf("publish to new bus: %w", err)
		}
	default:
		return fmt.Errorf("unknown migration mode %q", mode)
	}
	p.logger.Info("notification published", watermill.LogFields{
		"key":  env.Identity().String(),
		"mode": string(mode),
	})
	return nil
}

func newBusMessage(origin bus.Origin, payload []byte) *message.Message {
	msg := message.NewMessage(watermill.NewUUID(), payload)
	msg.Metadata[bus.MetadataOrigin] = string(origin)
	return msg
}
