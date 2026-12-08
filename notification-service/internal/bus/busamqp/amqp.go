//go:build amqp

// Package busamqp adapts github.com/ThreeDotsLabs/watermill-amqp to the
// service's bus.Bus interface.
//
// Build with `-tags amqp` to include RabbitMQ support. The tag keeps the
// heavy dependency out of builds that only exercise the in-memory fakes.
package busamqp

import (
	"context"

	"github.com/ThreeDotsLabs/watermill"
	amqp "github.com/ThreeDotsLabs/watermill-amqp/v3/pkg/amqp"
	"github.com/ThreeDotsLabs/watermill/message"

	"github.com/example/notification-service/internal/bus"
)

// AMQPBus wraps a Watermill AMQP publisher/subscriber pair sharing one
// durable, persistent queue so messages survive broker and consumer restarts
// until acked.
type AMQPBus struct {
	origin     bus.Origin
	topic      string
	publisher  message.Publisher
	subscriber message.Subscriber
}

// New builds the bus with:
//   - persistent delivery mode (set by NewDurablePubSubConfig),
//   - a durable queue whose name is the consumer group, independent of the
//     topic argument Watermill passes at subscribe time,
//   - manual ack with a bounded prefetch (in-flight cap, preserves ordering).
func New(uri, topic, consumerGroup string, logger watermill.LoggerAdapter) (*AMQPBus, error) {
	// QueueNameGenerator is func(topic string) string in watermill-amqp v3;
	// ignore the topic and always return the fixed group queue name.
	amqpConfig := amqp.NewDurablePubSubConfig(uri, func(string) string {
		return consumerGroup
	})
	amqpConfig.Queue.GenerateName = func(string) string { return consumerGroup }
	amqpConfig.Consume.Qos.PrefetchCount = 32

	publisher, err := amqp.NewPublisher(amqpConfig, logger)
	if err != nil {
		return nil, err
	}
	subscriber, err := amqp.NewSubscriber(amqpConfig, logger)
	if err != nil {
		_ = publisher.Close()
		return nil, err
	}
	return &AMQPBus{
		origin:     bus.OriginLegacy,
		topic:      topic,
		publisher:  publisher,
		subscriber: subscriber,
	}, nil
}

var _ bus.Bus = (*AMQPBus)(nil)

// Origin implements bus.Bus.
func (b *AMQPBus) Origin() bus.Origin { return b.origin }

// Topic implements bus.Bus.
func (b *AMQPBus) Topic() string { return b.topic }

// Publish delegates to the Watermill publisher; publisher confirms make a
// successful return durable on the broker.
func (b *AMQPBus) Publish(topic string, messages ...*message.Message) error {
	return b.publisher.Publish(topic, messages...)
}

// Subscribe joins the shared durable queue. Watermill maps message.Ack/Nack
// onto AMQP ack/reject(requeue=true).
func (b *AMQPBus) Subscribe(ctx context.Context, topic string) (<-chan *message.Message, error) {
	return b.subscriber.Subscribe(ctx, topic)
}

// Close releases both ends.
func (b *AMQPBus) Close() error {
	errSub := b.subscriber.Close()
	errPub := b.publisher.Close()
	if errSub != nil {
		return errSub
	}
	return errPub
}
