// Package lifecycle 为已选定的宿主核验冷路径权限。实例、绑定、邮箱和退出均归 Due。
package lifecycle

import (
	"context"
	"errors"

	"github.com/dobyte/due/v2/cluster/node"
	dueerrors "github.com/dobyte/due/v2/errors"
	"github.com/ngnl47/tx/metrics"
)

// Entities 只持有一种实体的本地入口和宿主核验能力，不缓存实例或归属。
type Entities struct {
	kind      *node.ActorKind
	authorize func(context.Context, int64) error
}

// New 在 Node 启动前登记 Kind。authorize 必须向权威目录核验本节点，
// 不能重新选址或修改绑定。并发冷请求可各自核验，调用时不持有实例表锁。
func New(p *node.Proxy, name string, capacity int, authorize func(context.Context, int64) error) (*Entities, error) {
	if authorize == nil {
		return nil, errors.New("actor lifecycle: host authorization is required")
	}
	k, err := p.RegisterActorKind(name, capacity, metrics.BindActorLifecycle(p.GetName(), name))
	if err != nil {
		return nil, err
	}
	return &Entities{kind: k, authorize: authorize}, nil
}

// Kind 供装配静态方法、公开路由及本地绑定使用。接收跨节点请求须经 Lookup 或 Activate。
func (e *Entities) Kind() *node.ActorKind { return e.kind }

// local 优先复用本地实例。仅本地确实缺失时核验宿主，不能把正在停止解释为冷访问。
func (e *Entities) local(ctx context.Context, id int64) (*node.Actor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a, err := e.kind.Lookup(id)
	if err != dueerrors.ErrNotFoundActor {
		return a, err
	}
	return nil, e.authorize(ctx, id)
}

// Activate 仅供具有创建权限的入口使用。是否本次新建由 Due 在发布实例时判定。
func (e *Entities) Activate(ctx context.Context, id int64) (*node.Actor, bool, error) {
	if a, err := e.local(ctx, id); a != nil || err != nil {
		return a, false, err
	}
	return e.kind.Activate(ctx, id)
}

// Lookup 只查已有实例。仅宿主核验通过且复查仍为空时返回 (nil, nil)。
// 此结果只描述查询当时的状态，不能撤销在途操作。共享 Router 使用本地 Next，不做此处的 I/O。
func (e *Entities) Lookup(ctx context.Context, id int64) (*node.Actor, error) {
	if a, err := e.local(ctx, id); a != nil || err != nil {
		return a, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a, err := e.kind.Lookup(id)
	if err == dueerrors.ErrNotFoundActor {
		return nil, nil
	}
	return a, err
}
