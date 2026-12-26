// Package lifecycle 为已选定的宿主核验冷路径权限。实例、绑定、邮箱和退出均归本实例的 ActorRuntime。
package lifecycle

import (
	"context"
	"errors"

	"github.com/ngnl47/tx/internal/actorruntime"
	"github.com/ngnl47/tx/metrics"
	"github.com/ngnl47/tx/modules/actor"
)

// Entities 只持有一种实体的本地入口和宿主核验能力，不缓存实例或归属。
type Entities struct {
	kind      *actor.Kind
	authorize func(context.Context, int64) error
}

// New 在服务初始化时登记 Kind。authorize 必须向权威目录核验本实例，
// 不能重新选址或修改绑定。并发冷请求可各自核验，调用时不持有实例表锁。
func New(p *actor.Runtime, name string, capacity int, authorize func(context.Context, int64) error) (*Entities, error) {
	if authorize == nil {
		return nil, errors.New("actor lifecycle: host authorization is required")
	}
	k, err := p.RegisterActorKind(name, capacity, metrics.BindActorLifecycle(p.Name(), name))
	if err != nil {
		return nil, err
	}
	return &Entities{kind: k, authorize: func(ctx context.Context, id int64) error {
		return authorize(actorruntime.BindContext(p, ctx), id)
	}}, nil
}

// Kind 供装配静态方法、公开路由及本地绑定使用。接收跨节点请求须经 Lookup 或 Activate。
func (e *Entities) Kind() *actor.Kind { return e.kind }

// local 优先复用本地实例。仅本地确实缺失时核验宿主，不能把正在停止解释为冷访问。
func (e *Entities) local(ctx context.Context, id int64) (*actor.Actor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a, err := e.kind.Lookup(id)
	if err != actor.ErrNotFoundActor {
		return a, err
	}
	return nil, e.authorize(ctx, id)
}

// Activate 仅供具有创建权限的入口使用。是否本次新建由执行内核在发布实例时判定。
func (e *Entities) Activate(ctx context.Context, id int64) (*actor.Actor, bool, error) {
	if a, err := e.local(ctx, id); a != nil || err != nil {
		return a, false, err
	}
	return e.kind.Activate(ctx, id)
}

// Lookup 只查已有实例。仅宿主核验通过且复查仍为空时返回 (nil, nil)。
// 此结果只描述查询当时的状态，不能撤销在途操作。静态入口和手写 Next 都只查本地实例，不做此处的 I/O。
func (e *Entities) Lookup(ctx context.Context, id int64) (*actor.Actor, error) {
	if a, err := e.local(ctx, id); a != nil || err != nil {
		return a, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a, err := e.kind.Lookup(id)
	if err == actor.ErrNotFoundActor {
		return nil, nil
	}
	return a, err
}
