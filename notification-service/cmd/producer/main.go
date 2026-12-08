// Command producer emits a stream of numbered notifications for one or more
// customers through the current bus topology. It is a load generator used by
// the migration tests to keep overlapping in-flight requests while the mode
// is reloaded.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/ThreeDotsLabs/watermill"

	"github.com/example/notification-service/internal/brokerfake"
	"github.com/example/notification-service/internal/bus"
	"github.com/example/notification-service/internal/config"
	"github.com/example/notification-service/internal/migrate"
	"github.com/example/notification-service/internal/notify"
)

func main() {
	configPath := flag.String("config", "config.json", "config file")
	customers := flag.Int("customers", 2, "number of customer streams")
	count := flag.Int("count", 20, "notifications per customer")
	interval := flag.Duration("interval", 20*time.Millisecond, "spacing between notifications per customer")
	flag.Parse()

	cfg, err := config.LoadFile(*configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	holder := config.NewHolder(cfg)
	logger := watermill.NopLogger{}

	// The demo producer uses the same fake buses as the default service build.
	// In a tagged production build this command is wired to the real adapters
	// by the deployment; message envelopes are identical either way.
	legacy := brokerfake.NewGrouped(brokerfake.New(bus.OriginLegacy, cfg.AMQP.Topic), cfg.AMQP.ConsumerGroup)
	newBus := brokerfake.NewGrouped(brokerfake.New(bus.OriginNew, cfg.NATS.Topic), cfg.NATS.ConsumerGroup)
	producer := migrate.NewProducer(holder, legacy, newBus, logger)
	seqer := notify.NewMemorySequencer()

	ctx := context.Background()
	var wg sync.WaitGroup
	for c := 0; c < *customers; c++ {
		customerID := fmt.Sprintf("customer-%d", c+1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < *count; i++ {
				seq, err := seqer.Next(ctx, customerID)
				if err != nil {
					fmt.Fprintln(os.Stderr, err)
					return
				}
				env := notify.Envelope{
					CustomerID: customerID,
					Seq:        seq,
					Body:       fmt.Sprintf("notification %d for %s", seq, customerID),
				}
				if err := producer.Publish(ctx, env); err != nil {
					fmt.Fprintln(os.Stderr, "publish:", err)
					return
				}
				time.Sleep(*interval)
			}
		}()
	}
	wg.Wait()
	fmt.Printf("published %d notifications per customer across %d customers\n", *count, *customers)
}
