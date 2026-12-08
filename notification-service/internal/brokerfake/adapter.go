package brokerfake

import (
	"context"

	"github.com/ThreeDotsLabs/watermill/message"

	"github.com/example/notification-service/internal/bus"
)

// GroupedBus adapts a FakeBus to the bus.Bus interface by binding each
// subscription to a fixed consumer group name. Real Watermill adapters carry
// the group in their subscriber config; the fake receives it per Subscribe
// call, hence this thin binding.
type GroupedBus struct {
	*FakeBus
	group string
}

// NewGrouped wraps fake with a consumer group name.
func NewGrouped(fake *FakeBus, group string) *GroupedBus {
	return &GroupedBus{FakeBus: fake, group: group}
}

var _ bus.Bus = (*GroupedBus)(nil)

// Subscribe joins the bound consumer group.
func (g *GroupedBus) Subscribe(ctx context.Context, _ string) (<-chan *message.Message, error) {
	return g.FakeBus.Subscribe(ctx, g.group)
}
