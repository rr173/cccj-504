//go:build jetstream

// Package busnats adapts github.com/ThreeDotsLabs/watermill-nats to the
// service's bus.Bus interface.
//
// Build with `-tags jetstream` to include NATS JetStream support.
package busnats

import (
	"context"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	watermillnats "github.com/ThreeDotsLabs/watermill-nats/v2/pkg/nats"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/example/notification-service/internal/bus"
)

// JetStreamBus wraps a Watermill JetStream publisher/subscriber pair.
type JetStreamBus struct {
	origin     bus.Origin
	topic      string
	conn       *nats.Conn
	publisher  message.Publisher
	subscriber message.Subscriber
}

// New ensures the work-queue stream exists (durable file retention, one
// consumer group) and builds both ends. The stream retains every message
// until the durable consumer acks it, which keeps pre-cutover confirmed
// notifications deliverable after the legacy bus responsibility ends.
func New(url, stream, topic, durable, consumerGroup string, logger watermill.LoggerAdapter) (*JetStreamBus, error) {
	conn, err := nats.Connect(url)
	if err != nil {
		return nil, err
	}

	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return nil, err
	}
	if _, err := js.CreateOrUpdateStream(context.Background(), jetstream.StreamConfig{
		Name:      stream,
		Subjects:  []string{topic},
		Retention: jetstream.WorkQueuePolicy,
		Storage:   jetstream.FileStorage,
	}); err != nil {
		conn.Close()
		return nil, err
	}

	// watermill-nats v2 derives the durable queue group from QueueGroupPrefix.
	subscriberConfig := watermillnats.SubscriberConfig{
		URL:              url,
		QueueGroupPrefix: consumerGroup,
		SubscribersCount: 1,
		CloseTimeout:     30 * time.Second,
		AckWaitTimeout:   30 * time.Second,
		JetStream: watermillnats.JetStreamConfig{
			Disabled:      false,
			AutoProvision: true,
			// TrackMsgID makes JetStream de-duplicate at the broker too, using
			// the Watermill message UUID — which is per-bus distinct by design.
			TrackMsgID: true,
		},
	}
	publisherConfig := watermillnats.PublisherConfig{
		URL:       url,
		Marshaler: watermillnats.JSONMarshaler{},
		JetStream: watermillnats.JetStreamConfig{
			Disabled:      false,
			AutoProvision: true,
			TrackMsgID:    true,
		},
	}

	pub, err := watermillnats.NewPublisher(publisherConfig, logger)
	if err != nil {
		conn.Close()
		return nil, err
	}
	sub, err := watermillnats.NewSubscriber(subscriberConfig, logger)
	if err != nil {
		_ = pub.Close()
		conn.Close()
		return nil, err
	}
	_ = durable // durable name is derived from QueueGroupPrefix by the adapter
	return &JetStreamBus{
		origin:     bus.OriginNew,
		topic:      topic,
		conn:       conn,
		publisher:  pub,
		subscriber: sub,
	}, nil
}

var _ bus.Bus = (*JetStreamBus)(nil)

// Origin implements bus.Bus.
func (b *JetStreamBus) Origin() bus.Origin { return b.origin }

// Topic implements bus.Bus.
func (b *JetStreamBus) Topic() string { return b.topic }

// Publish waits for the JetStream publish ack before returning.
func (b *JetStreamBus) Publish(topic string, messages ...*message.Message) error {
	return b.publisher.Publish(topic, messages...)
}

// Subscribe attaches the durable consumer; redelivery on reconnect is handled
// by JetStream and deduplicated by the ledger.
func (b *JetStreamBus) Subscribe(ctx context.Context, topic string) (<-chan *message.Message, error) {
	return b.subscriber.Subscribe(ctx, topic)
}

// Close releases publisher, subscriber and the NATS connection.
func (b *JetStreamBus) Close() error {
	errSub := b.subscriber.Close()
	errPub := b.publisher.Close()
	b.conn.Close()
	if errSub != nil {
		return errSub
	}
	return errPub
}
