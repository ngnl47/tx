package actorrpc

import (
	"context"
	"errors"

	"github.com/nats-io/nats.go"
	"github.com/ngnl47/tx/internal/actorhost"
	actorpb "github.com/ngnl47/tx/modules/actor/pb"
	"github.com/ngnl47/tx/modules/discovery"
)

// Caller 是两种传输共有的完成结果契约；TellAccepted 的分路径接纳语义不推广到 Agent 直连。
type Caller interface {
	Call(context.Context, actorhost.Target, *actorpb.Delivery) (*actorpb.Result, error)
}

// Teller 是单向投递契约，不等待远端接纳或业务结果。
type Teller interface {
	Tell(context.Context, actorhost.Target, *actorpb.Delivery) error
}

// RoutedCaller 为同一实体路由绑定指定传输；上行装配直连，实体间 RPC 装配 NATS。
// 不因业务调用失败再次寻址或重投。
type RoutedCaller struct {
	Router    *EntityRouter
	Transport Caller
}

func (c *RoutedCaller) Call(ctx context.Context, id actorhost.Identity, delivery *actorpb.Delivery) (*actorpb.Result, error) {
	target, err := c.Router.Resolve(ctx, id)
	if err != nil {
		return nil, err
	}
	return c.Transport.Call(ctx, target, delivery)
}

func (c *RoutedCaller) Tell(ctx context.Context, id actorhost.Identity, delivery *actorpb.Delivery) error {
	target, err := c.Router.Resolve(ctx, id)
	if err := ctx.Err(); err != nil {
		return err
	}
	if err != nil {
		// 新槽位先向候选实例预检容量；没有控制端时，普通上行尚未投递。
		if errors.Is(err, nats.ErrNoResponders) {
			return errors.Join(discovery.ErrSlotRuntimeUnavailable, err)
		}
		return err
	}
	teller, ok := c.Transport.(Teller)
	if !ok {
		return errors.New("actor: direct transport does not support Tell")
	}
	return teller.Tell(ctx, target, delivery)
}
