// Package bus defines the transport abstraction used by the service.
//
// Both RabbitMQ and NATS JetStream are presented through the same small
// interfaces so the migration orchestration code is identical for the real
// Watermill adapters (see the amqp and jetstream sub-packages) and the
// in-memory fake used in tests (internal/brokerfake).
//
// A bus is expected to provide at-least-once delivery with explicit
// acknowledgement: a message is only Acked after the delivery ledger has
// durably recorded it, and any redelivery is deduplicated by the store layer
// using the logical identity (customer, seq).
package bus

import (
	"context"

	"github.com/ThreeDotsLabs/watermill/message"
)

// Origin identifies which physical bus a message came from. It is recorded in
// the ledger for operator visibility and used to gate migration phases.
type Origin string

const (
	OriginLegacy Origin = "rabbitmq"
	OriginNew    Origin = "nats-jetstream"
)

// Publisher publishes one topic on one physical bus.
type Publisher interface {
	// Publish sends the messages in order. The implementation must guarantee
	// that a successful return means the broker accepted them durably enough
	// to survive a consumer restart (publisher confirm / stream ack).
	Publish(topic string, messages ...*message.Message) error
	Close() error
}

// Subscriber receives one topic on one physical bus as a Watermill message
// channel. The service controls acknowledgement through message.Ack/Nack.
type Subscriber interface {
	Subscribe(ctx context.Context, topic string) (<-chan *message.Message, error)
	Close() error
}

// Bus bundles the two ends of one physical message queue.
type Bus interface {
	Origin() Origin
	Topic() string
	Publisher
	Subscriber
}

// MessageOrigin extracts the origin stamped at subscribe time. It is stored in
// Watermill metadata rather than the payload so the wire envelope stays
// identical on both buses.
func MessageOrigin(m *message.Message) Origin {
	if v, ok := m.Metadata[MetadataOrigin]; ok {
		return Origin(v)
	}
	return ""
}

// MetadataOrigin is the Watermill metadata key carrying the bus origin.
const MetadataOrigin = "migration_origin"
