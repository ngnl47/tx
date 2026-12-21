package node

import (
	"context"

	"github.com/ngnl47/tx/internal/cluster"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/transport/drpc"
	"google.golang.org/grpc"
)

// View 是服务借用的节点能力。只有宿主能启动、排水和销毁实例。
type View struct{ n *Node }

func (n *Node) View() *View             { return &View{n} }
func (v *View) ID() string              { return v.n.opts.ID }
func (v *View) Name() string            { return v.n.opts.Name }
func (v *View) State() drpc.State       { return v.n.State() }
func (v *View) OnClose(fn func()) error { return v.n.OnClose(fn) }
func (v *View) Task(fn func()) error    { return v.n.Task(fn) }
func (v *View) RegisterActorKind(name string, capacity int, counters ActorCounters) (*ActorKind, error) {
	return v.n.RegisterActorKind(name, capacity, counters)
}
func (v *View) RegisterService(desc *grpc.ServiceDesc, impl any) error {
	return v.n.RegisterService(desc, impl)
}
func (v *View) AddRouteHandler(id int32, fn RouteHandler, opts RouteOptions) error {
	return v.n.AddRouteHandler(id, fn, opts)
}
func (v *View) AddEventHandler(event drpc.Event, fn RouteHandler) error {
	return v.n.AddEventHandler(event, fn)
}
func (v *View) MeshClient(target string) (cluster.Client, error) {
	return cluster.BorrowClient(v.n.MeshClient(target))
}
func (v *View) Deliver(ctx context.Context, nid string, uid int64, msg link.Message) error {
	return v.n.Deliver(ctx, nid, uid, msg)
}
func (v *View) HasNode(id string) bool { return v.n.nodes != nil && v.n.nodes.HasNode(id) }
func (v *View) HasGate(id string) bool { return v.n.gates != nil && v.n.gates.HasGate(id) }
func (v *View) LocateNode(ctx context.Context, uid int64, service string) (string, error) {
	return v.n.nodes.LocateNode(ctx, uid, service)
}
func (v *View) BindNode(ctx context.Context, uid int64, service, id string) error {
	// 服务可在 Start 中激活本地 Actor，持久绑定本实例必须等正式公布。
	if id == v.ID() && !v.n.published.Load() {
		return ErrIllegalOperation
	}
	return v.n.nodes.BindNode(ctx, uid, service, id)
}
func (v *View) UnbindNode(ctx context.Context, uid int64, service, id string) error {
	return v.n.nodes.UnbindNode(ctx, uid, service, id)
}
func (v *View) BindLocal(ctx context.Context, uid int64) error {
	return v.BindNode(ctx, uid, v.Name(), v.ID())
}
func (v *View) UnbindLocal(ctx context.Context, uid int64) error {
	return v.UnbindNode(ctx, uid, v.Name(), v.ID())
}
func (v *View) BindGate(ctx context.Context, gid string, cid, uid int64) error {
	return v.n.gates.BindGate(ctx, gid, cid, uid)
}

// GateSender 沿用 Gate 投递及确认语义，连接和监听由 Node 持有。
type GateSender interface {
	Push(context.Context, link.Target, link.Message, bool, bool) error
	Multicast(context.Context, drpc.Session, string, []int64, link.Message, bool, bool) (int64, error)
	Broadcast(context.Context, drpc.Session, link.Message, bool, bool) (int64, error)
	Publish(context.Context, string, link.Message, bool, bool) (int64, error)
	Subscription(context.Context, drpc.Session, string, []int64, string, bool) error
	IsOnline(context.Context, link.Target) (bool, error)
}

func (v *View) Gates() GateSender { return struct{ GateSender }{v.n.gates} }
