package batchlog_test

import (
	"context"
	"fmt"
	"os"

	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/pubsub/batchlog"
)

// ExampleStore_PublishBatch shows an atomic inventory transfer published to
// two topics in one batch, followed by a cross-topic snapshot read.
func ExampleStore_PublishBatch() {
	dir, err := os.MkdirTemp("", "batchlog-example-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	store, err := batchlog.Open(context.Background(), batchlog.Config{RootDir: dir})
	if err != nil {
		panic(err)
	}
	defer store.Close()

	outbound := message.NewMessage("out-uuid-1", []byte("shipment-outbound"))
	inbound := message.NewMessage("in-uuid-1", []byte("shipment-inbound"))

	if _, err := store.PublishBatch(context.Background(), batchlog.Batch{
		ID: "transfer-PO-1",
		Entries: []batchlog.Entry{
			{Topic: "inventory.outbound", Message: outbound},
			{Topic: "inventory.inbound", Message: inbound},
		},
	}); err != nil {
		panic(err)
	}

	snap, err := store.OpenSnapshot(context.Background())
	if err != nil {
		panic(err)
	}
	defer snap.Close()

	for _, topic := range []string{"inventory.outbound", "inventory.inbound"} {
		msgs, err := snap.Read(topic)
		if err != nil {
			panic(err)
		}
		fmt.Printf("%s: %s\n", topic, msgs[0].Payload)
	}

	// Output:
	// inventory.outbound: shipment-outbound
	// inventory.inbound: shipment-inbound
}

// ExampleStore_EnableConsumerGroup shows a durable consumer group processing
// a topic with explicit, restart-safe acknowledgements.
func ExampleStore_EnableConsumerGroup() {
	dir, err := os.MkdirTemp("", "batchlog-group-example-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	ctx := context.Background()
	store, err := batchlog.Open(ctx, batchlog.Config{RootDir: dir})
	if err != nil {
		panic(err)
	}
	defer store.Close()

	if err := store.Publish("restock", message.NewMessage("m-1", []byte("apples"))); err != nil {
		panic(err)
	}

	// The group starts at the first retained committed message and survives
	// restarts via durable ack frames in the topic log.
	if err := store.EnableConsumerGroup(ctx, "restock", "warehouse-1"); err != nil {
		panic(err)
	}
	session, err := store.OpenConsumerSession(ctx, "restock", "warehouse-1")
	if err != nil {
		panic(err)
	}
	defer session.Close()

	delivery, err := session.Claim(ctx)
	if err != nil {
		panic(err)
	}
	fmt.Printf("claimed seq %d: %s\n", delivery.Seq(), delivery.Message().Payload)
	if err := delivery.Ack(ctx); err != nil {
		panic(err)
	}
	fmt.Println("acked durably")

	// Output:
	// claimed seq 1: apples
	// acked durably
}
