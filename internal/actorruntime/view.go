package actorruntime

import (
	"context"

	"github.com/ngnl47/tx/internal/transport"
)

// Runtime 是同一服务实例的执行视图，不授予启动、排水或关闭权。
type Runtime struct{ engine *Engine }

func (n *Engine) View() *Runtime { return &Runtime{n} }
func (v *Runtime) ID() string    { return v.engine.opts.ID }
func (v *Runtime) Name() string  { return v.engine.opts.Name }

// RegisterActorKind 在 Init 中登记共享方法表。开放后禁止继续装配。
func (v *Runtime) RegisterActorKind(name string, capacity int, counters ActorCounters) (*ActorKind, error) {
	return v.engine.RegisterActorKind(name, capacity, counters)
}

// OnClose 在 Init 登记执行关闭钩子。钩子可追加 Task，不能等待本运行时退出。
func (v *Runtime) OnClose(fn func()) error { return v.engine.OnClose(fn) }

// Task 为已接纳工作登记独立收尾。最后一项工作退出后拒绝追加。
func (v *Runtime) Task(fn func()) error { return v.engine.Task(fn) }

// BindContext 只供框架在冷激活核验前切换到目标实例。
func BindContext(v *Runtime, ctx context.Context) context.Context { return v.engine.bindContext(ctx) }

// AddRouteHandler 在 Init 登记手工路由，和静态方法共用本实例的有序入口。
func (v *Runtime) AddRouteHandler(id int32, fn RouteHandler, opts RouteOptions) error {
	if v.engine.router == nil {
		return ErrIllegalOperation
	}
	return v.engine.router.AddRouteHandler(id, fn, opts)
}

// AddEventHandler 仅在已装配单向接收的实例登记连接事件。
func (v *Runtime) AddEventHandler(event transport.Event, fn RouteHandler) error {
	if v.engine.router == nil {
		return ErrIllegalOperation
	}
	return v.engine.router.AddEventHandler(event, fn)
}
