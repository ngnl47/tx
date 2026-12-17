// Package lifecycle 按需创建并显式销毁 Due 原生 Actor；不持有业务实例或远端归属。
package lifecycle

import (
	"context"
	"fmt"
	"strconv"
	"sync"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/cluster/node"
	dueerrors "github.com/dobyte/due/v2/errors"
	"github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/metrics"
)

// Actor 提供生成 Handler 的登记和本次激活的本地投递；原生 Actor 也满足此接口。
type Actor interface {
	Deliver(int64, *cluster.Message) error
	AddRouteHandler(int32, node.RouteHandler)
}

// Entities 管理一种通信 Actor 的本地激活。消息始终使用 Due 的原生邮箱。
// 客户端经 BindActor/Context.Next 分派；Actor 默认驻留至 Node 关闭，业务可明确结束并销毁。
type Entities struct {
	proxy     *node.Proxy
	kind      string
	authorize func(context.Context, int64) error
	bind      func(Actor, int64)
	metrics   *metrics.ActorLifecycle

	mu      sync.Mutex // 仅保护激活与准入决定，不持锁执行 Handler 或等待邮箱。
	actors  map[int64]*activation
	closing bool
}

type activation struct {
	node.BaseProcessor
	owner *Entities
	actor *node.Actor
	uid   int64
}

// New 登记一种原生 Actor；authorize 仅在冷准备前检查宿主。
func New(p *node.Proxy, kind string, authorize func(context.Context, int64) error, bind func(Actor, int64)) *Entities {
	e := &Entities{proxy: p, kind: kind, authorize: authorize, bind: bind, actors: make(map[int64]*activation)}
	e.metrics = metrics.BindActorLifecycle(p.GetName(), kind)
	p.AddHookListener(cluster.Close, func(*node.Proxy) { e.close() })
	return e
}

// prepare 取得唯一的本地激活，不统计消息或调用使用期。
func (e *Entities) prepare(ctx context.Context, uid int64) (*activation, error) {
	if uid <= 0 {
		return nil, fmt.Errorf("%s: positive UID required", e.kind)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	e.mu.Lock()
	if e.closing || (e.proxy.GetState() != cluster.Work && e.proxy.GetState() != cluster.Busy) {
		e.mu.Unlock()
		return nil, dueerrors.ErrNodeShutdown
	}
	if a := e.actors[uid]; a != nil {
		e.mu.Unlock()
		return a, nil
	}
	e.mu.Unlock()
	if err := e.authorize(ctx, uid); err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if e.closing || e.proxy.GetState() != cluster.Work {
		return nil, dueerrors.ErrNodeShutdown
	}
	if a := e.actors[uid]; a != nil {
		return a, nil
	}
	a := &activation{owner: e, uid: uid}
	actor, err := e.proxy.Spawn(func(actor *node.Actor, _ ...any) node.Processor { a.actor = actor; return a }, node.WithActorKind(e.kind), node.WithActorID(strconv.FormatInt(uid, 10)))
	if err != nil {
		return nil, err
	}
	if err = e.proxy.BindActor(uid, e.kind, actor.ID()); err != nil {
		actor.Destroy()
		return nil, err
	}
	e.actors[uid] = a
	e.metrics.Activated()
	log.Debug(fmt.Sprintf("actor activation kind=%s uid=%d state=ready", e.kind, uid))
	return a, nil
}

// Dispatch 只供内部 Tell 准备实体；客户端 Route 直接 Context.Next。
func (e *Entities) Dispatch(c node.Context) error {
	return e.send(c.Context(), c.UID(), func(a *activation) error { return a.actor.Next(c) })
}

// Prepare 按需创建并复用激活，返回不附带释放职责。
func (e *Entities) Prepare(ctx context.Context, uid int64) (Actor, error) {
	return e.prepare(ctx, uid)
}

// Deliver 是内部普通 Tell 的一次投递；发送返回不代表 Handler 已执行。
func (e *Entities) Deliver(ctx context.Context, uid int64, m *cluster.Message) error {
	return e.send(ctx, uid, func(a *activation) error { return a.actor.Deliver(uid, m) })
}
func (e *Entities) send(ctx context.Context, uid int64, send func(*activation) error) error {
	a, err := e.prepare(ctx, uid)
	if err != nil {
		return err
	}
	return send(a)
}

func (a *activation) Init()  { a.owner.bind(a, a.uid) }
func (a *activation) Start() { _ = a.actor.Invoke(func() {}, true) }
func (a *activation) AddRouteHandler(route int32, handler node.RouteHandler) {
	a.actor.AddRouteHandler(route, handler)
}

// Destroy 请求业务结束后的显式销毁，不隐式创建实体。
// 在原生串行域执行并等待结束，不中断已开始的 Handler；同 Actor 内调用沿用 Due 的直接执行规则。
func (e *Entities) Destroy(uid int64) error {
	e.mu.Lock()
	a := e.actors[uid]
	e.mu.Unlock()
	if a == nil {
		return nil
	}
	return a.actor.Invoke(func() { e.mu.Lock(); defer e.mu.Unlock(); e.destroy(a) }, true)
}

// destroy 仅由 Actor 串行任务持锁调用；Processor 不执行任何业务销毁回调。
func (e *Entities) destroy(a *activation) {
	if e.actors[a.uid] != a {
		return
	}
	a.actor.Destroy()
	delete(e.actors, a.uid)
	e.metrics.Removed()
	log.Debug(fmt.Sprintf("actor activation kind=%s uid=%d state=unloaded", e.kind, a.uid))
}
func (e *Entities) close() {
	e.mu.Lock()
	e.closing = true
	actors := make([]*activation, 0, len(e.actors))
	for _, a := range e.actors {
		actors = append(actors, a)
	}
	e.mu.Unlock()
	var wg sync.WaitGroup
	for _, a := range actors {
		wg.Go(func() {
			// 停服沿用原契约：等正在执行的 Handler，允许丢弃尚未执行的普通消息。
			_ = a.actor.Invoke(func() { e.mu.Lock(); defer e.mu.Unlock(); e.destroy(a) }, true)
		})
	}
	wg.Wait()
}

// Deliver 只向当前激活投递；旧句柄不自动创建下一代。
func (a *activation) Deliver(uid int64, m *cluster.Message) error {
	return a.actor.Deliver(uid, m)
}
